use std::{
    collections::HashMap,
    fmt::Display,
    fs::Metadata,
    io::{Error, ErrorKind},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime},
};

use async_stream::stream;
use aws_lc_rs::digest;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use const_hex::decode_to_array;
use filesize::{file_real_size, file_real_size_fast};
use filetime::{FileTime, set_file_mtime};
use futures::{StreamExt, TryFutureExt, TryStreamExt, stream};
use log::{debug, error, info, warn};
use mime::Mime;
use parking_lot::Mutex;
use reqwest::{
    StatusCode,
    header::{CONTENT_LENGTH, CONTENT_RANGE, RANGE},
};
use serde::{Deserialize, Serialize};
use tempfile::TempPath;
use tokio::{
    fs::{DirEntry, File, copy, create_dir_all, metadata, read_dir, remove_dir_all, remove_file, rename},
    io::{AsyncReadExt, AsyncWriteExt},
    runtime::{Builder, Handle, Runtime},
    spawn,
    sync::{
        Semaphore,
        mpsc::{UnboundedSender, channel},
    },
    task::{block_in_place, spawn_blocking},
    time::{MissedTickBehavior, interval},
};
use tokio_stream::wrappers::ReadDirStream;

use crate::{
    file_reader::FileReader,
    metrics::Metrics,
    rclone_manager::RcloneManager,
    rpc::{InitSettings, Settings},
    util::create_http_client,
};

const SIZE_100MB: u64 = 100 * 1024 * 1024;
const RCLONE_REMOTE_GET_TIMEOUT: Duration = Duration::from_secs(30);
const RCLONE_COPYTO_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const RCLONE_FORGET_TIMEOUT: Duration = Duration::from_secs(5);
const RCLONE_IMPORT_CONCURRENCY: usize = 2;

pub struct CacheManager {
    backend: CacheBackend,
}

enum CacheBackend {
    Local(Arc<LocalCacheManager>),
    Rclone(Arc<RcloneCacheManager>),
}

struct LocalCacheManager {
    cache_dir: PathBuf,
    cache_state: Mutex<HashMap<String, CacheState>>,
    cache_state_path: PathBuf,
    temp_dir: PathBuf,
    size_limit: AtomicU64,
    io_pool: Option<Runtime>,
    metrics: Arc<Metrics>,
}

struct RcloneCacheManager {
    manager: Arc<RcloneManager>,
    temp_dir: PathBuf,
    http: reqwest::Client,
    metrics: Arc<Metrics>,
    import_semaphore: Arc<Semaphore>,
}

pub struct CacheConfig {
    data_dir: PathBuf,
    cache_dir: PathBuf,
    temp_dir: PathBuf,
}

/// Result of a cache file read operation
pub enum CacheFileResult<S> {
    /// Full file content from the beginning
    Full(S),
    /// Partial content from offset
    Partial(S),
    /// File not found or error
    NotFound,
    /// Backend failure that should not be treated as a cache miss
    Fatal(Error),
}

pub type CacheStream = futures::stream::BoxStream<'static, Result<Bytes, Error>>;

#[derive(Serialize, Deserialize)]
struct CacheState {
    file_count: u64,
    size: u64,
    oldest: i64,
}

impl CacheConfig {
    pub fn new<P: AsRef<Path>>(data_dir: P, cache_dir: P, temp_dir: P) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
            cache_dir: cache_dir.as_ref().to_path_buf(),
            temp_dir: temp_dir.as_ref().to_path_buf(),
        }
    }
}

impl CacheState {
    fn add_file(&mut self, size: u64) {
        self.file_count += 1;
        self.size += size;
    }

    fn remove_file(&mut self, size: u64) {
        self.file_count -= 1;
        self.size -= size;
    }
}

impl Default for CacheState {
    fn default() -> Self {
        Self {
            file_count: 0,
            size: 0,
            oldest: FileTime::now().unix_seconds(),
        }
    }
}

impl Drop for LocalCacheManager {
    fn drop(&mut self) {
        // IO Pool need shutdown in blocking context
        if let Some(io_pool) = self.io_pool.take() {
            block_in_place(|| io_pool.shutdown_background());
        }
    }
}

impl CacheManager {
    pub async fn new(
        config: CacheConfig,
        settings: Arc<Settings>,
        init_settings: &InitSettings,
        force_background_scan: bool,
        shutdown: UnboundedSender<()>,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>, Error> {
        let local = LocalCacheManager::new(config, settings, init_settings, force_background_scan, shutdown, metrics).await?;
        Ok(Arc::new(Self {
            backend: CacheBackend::Local(local),
        }))
    }

    pub async fn new_rclone(config: CacheConfig, manager: Arc<RcloneManager>, metrics: Arc<Metrics>) -> Result<Arc<Self>, Error> {
        let rclone = RcloneCacheManager::new(config, manager, metrics).await?;
        Ok(Arc::new(Self {
            backend: CacheBackend::Rclone(rclone),
        }))
    }

    pub async fn create_temp_file(&self) -> TempPath {
        match &self.backend {
            CacheBackend::Local(local) => local.create_temp_file().await,
            CacheBackend::Rclone(rclone) => rclone.create_temp_file().await,
        }
    }

    pub async fn get_file(self: &Arc<Self>, info: &CacheFileInfo, offset: Option<u64>) -> CacheFileResult<CacheStream> {
        match &self.backend {
            CacheBackend::Local(local) => local.get_file(info, offset).await,
            CacheBackend::Rclone(rclone) => rclone.get_file(info, offset).await,
        }
    }

    pub async fn import_cache(&self, info: &CacheFileInfo, file_path: &TempPath) -> Result<(), Error> {
        match &self.backend {
            CacheBackend::Local(local) => local.import_cache(info, file_path).await,
            CacheBackend::Rclone(rclone) => rclone.import_cache(info, file_path).await,
        }
    }

    pub async fn remove_cache(&self, info: &CacheFileInfo) -> Option<()> {
        match &self.backend {
            CacheBackend::Local(local) => local.remove_cache(info).await,
            CacheBackend::Rclone(rclone) => rclone.remove_cache(info).await,
        }
    }

    pub fn update_settings(&self, settings: Arc<Settings>) {
        match &self.backend {
            CacheBackend::Local(local) => local.update_settings(settings),
            CacheBackend::Rclone(rclone) => rclone.update_settings(settings),
        }
    }

    pub async fn save_state(&self) {
        match &self.backend {
            CacheBackend::Local(local) => local.save_state().await,
            CacheBackend::Rclone(rclone) => rclone.save_state().await,
        }
    }

    pub fn is_remote(&self) -> bool {
        matches!(self.backend, CacheBackend::Rclone(_))
    }
}

impl RcloneCacheManager {
    async fn new(config: CacheConfig, manager: Arc<RcloneManager>, metrics: Arc<Metrics>) -> Result<Arc<Self>, Error> {
        clean_temp_dir(&config.temp_dir).await;
        let http = create_http_client(RCLONE_REMOTE_GET_TIMEOUT, None);

        info!("Using managed rclone remote cache backend; local cache scan/LRU is disabled in this mode");
        Ok(Arc::new(Self {
            manager,
            temp_dir: config.temp_dir,
            http,
            metrics,
            import_semaphore: Arc::new(Semaphore::new(RCLONE_IMPORT_CONCURRENCY)),
        }))
    }

    async fn create_temp_file(&self) -> TempPath {
        let temp_dir = self.temp_dir.clone();
        spawn_blocking(|| {
            tempfile::Builder::new()
                .prefix("proxyfile_")
                .tempfile_in(temp_dir)
                .unwrap()
                .into_temp_path()
        })
        .await
        .unwrap()
    }

    async fn get_file(&self, info: &CacheFileInfo, offset: Option<u64>) -> CacheFileResult<CacheStream> {
        if let Err(err) = self.manager.ensure_running() {
            self.metrics.remote_cache_failure.inc();
            return CacheFileResult::Fatal(err);
        }
        let relative_path = match slash_path(&info.cache_relative_path()) {
            Ok(path) => path,
            Err(err) => return CacheFileResult::Fatal(err),
        };
        let url = format!("{}/{}", self.manager.base_url(), url_path(&relative_path));
        let mut request = self.http.get(url);
        if let Some(offset) = offset {
            request = request.header(RANGE, format!("bytes={offset}-"));
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(err) => {
                self.metrics.remote_cache_failure.inc();
                return CacheFileResult::Fatal(Error::other(format!("rclone remote GET failed: {err}")));
            }
        };

        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            self.metrics.remote_cache_miss.inc();
            return CacheFileResult::NotFound;
        }

        let file_size = info.size() as u64;
        if let Some(offset) = offset {
            if status != StatusCode::PARTIAL_CONTENT {
                self.metrics.remote_cache_failure.inc();
                return CacheFileResult::Fatal(Error::other(format!("rclone range GET returned unexpected status {status}; expected 206")));
            }
            if let Err(err) = validate_partial_response(response.headers(), offset, file_size) {
                self.metrics.remote_cache_failure.inc();
                return CacheFileResult::Fatal(err);
            }
            self.metrics.remote_cache_hit.inc();
            CacheFileResult::Partial(response.bytes_stream().map_err(Error::other).boxed())
        } else {
            if status != StatusCode::OK {
                self.metrics.remote_cache_failure.inc();
                return CacheFileResult::Fatal(Error::other(format!("rclone full GET returned unexpected status {status}; expected 200")));
            }
            if let Err(err) = validate_full_response(response.headers(), file_size) {
                self.metrics.remote_cache_failure.inc();
                return CacheFileResult::Fatal(err);
            }
            self.metrics.remote_cache_hit.inc();
            CacheFileResult::Full(response.bytes_stream().map_err(Error::other).boxed())
        }
    }

    async fn import_cache(&self, info: &CacheFileInfo, file_path: &TempPath) -> Result<(), Error> {
        let _permit = self.import_semaphore.clone().acquire_owned().await.map_err(Error::other)?;
        let import_start = Instant::now();
        let relative_path = slash_path(&info.cache_relative_path())?;
        let remote_path = self.remote_object_path(&relative_path);
        if let Err(err) = self.manager.copyto(file_path, &remote_path, RCLONE_COPYTO_TIMEOUT).await {
            self.metrics.remote_cache_import_failure.inc();
            return Err(err);
        }
        if let Err(err) = self.manager.vfs_forget_all(RCLONE_FORGET_TIMEOUT).await {
            self.metrics.remote_cache_import_failure.inc();
            return Err(err);
        }
        if let Err(err) = self.validate_remote_visible(&relative_path, info.size() as u64).await {
            self.metrics.remote_cache_import_failure.inc();
            return Err(err);
        }
        self.metrics.remote_cache_import.inc();
        self.metrics
            .remote_cache_import_duration
            .observe(import_start.elapsed().as_secs_f64());
        Ok(())
    }

    async fn remove_cache(&self, _info: &CacheFileInfo) -> Option<()> {
        // Remote quota/LRU/delete semantics are intentionally out of scope for v1.
        None
    }

    fn update_settings(&self, _settings: Arc<Settings>) {
        // Remote quota/LRU is intentionally out of scope; do not map local size limits to remote state.
    }

    async fn save_state(&self) {
        // Remote mode has no local cache_state.dat to persist.
    }

    fn remote_object_path(&self, relative_path: &str) -> String {
        format!("{}/{}", self.manager.config().remote.trim_end_matches('/'), relative_path)
    }

    async fn validate_remote_visible(&self, relative_path: &str, file_size: u64) -> Result<(), Error> {
        let url = format!("{}/{}", self.manager.base_url(), url_path(relative_path));
        let response = if file_size == 0 {
            self.http.get(url).send().await.map_err(Error::other)?
        } else {
            self.http.get(url).header(RANGE, "bytes=0-0").send().await.map_err(Error::other)?
        };

        if file_size == 0 {
            if response.status() != StatusCode::OK {
                return Err(Error::other(format!("post-import visibility check returned status {}; expected 200", response.status())));
            }
            return validate_full_response(response.headers(), 0);
        }

        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(Error::other(format!("post-import visibility check returned status {}; expected 206", response.status())));
        }
        let content_length = parse_content_length(response.headers())?;
        if content_length != 1 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("post-import visibility Content-Length mismatch: expected 1, got {content_length}"),
            ));
        }
        let content_range = response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|header| header.to_str().ok())
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "post-import visibility check missing Content-Range"))?;
        let (start, end, total) = parse_content_range(content_range)?;
        if start == 0 && end == 0 && total == file_size {
            Ok(())
        } else {
            Err(Error::new(
                ErrorKind::InvalidData,
                format!("post-import visibility Content-Range mismatch: expected bytes 0-0/{file_size}, got {content_range}"),
            ))
        }
    }
}

impl LocalCacheManager {
    pub async fn new(
        config: CacheConfig,
        settings: Arc<Settings>,
        init_settings: &InitSettings,
        force_background_scan: bool,
        shutdown: UnboundedSender<()>,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>, Error> {
        let io_pool = Builder::new_multi_thread().thread_name("IO-Worker").worker_threads(20).build()?;
        let new = Arc::new(Self {
            cache_dir: config.cache_dir.clone(),
            cache_state: Default::default(),
            cache_state_path: config.data_dir.join("cache_state.dat"),
            temp_dir: config.temp_dir.clone(),
            size_limit: AtomicU64::new(u64::MAX),
            io_pool: Some(io_pool),
            metrics,
        });
        new.update_settings(settings);

        delete_java_cache_data(&config.data_dir).await; // Force official version rescan cache
        clean_temp_dir(&config.temp_dir).await;

        let manager = new.clone();
        let verify_cache = init_settings.verify_cache();
        let static_range = init_settings.static_range();
        let free = get_available_space(&config.cache_dir);
        let low_disk = free.is_some_and(|x| x < SIZE_100MB);

        // Load cache state
        if !verify_cache {
            let old_state = match read_state(&new.cache_state_path).await {
                Ok(state) => state,
                Err(err) => {
                    error!("Load cache state error: err={}", err);
                    HashMap::new()
                }
            };
            for (sr, state) in old_state {
                if static_range.contains(&sr) {
                    new.metrics.static_range.inc();
                    new.metrics.cache_count.inc_by(state.file_count);
                    new.metrics.cache_size.inc_by(state.size);

                    new.cache_state.lock().insert(sr, state);
                }
            }
        }

        if low_disk || (verify_cache && !force_background_scan) {
            // Low space or force cache check
            if low_disk {
                warn!("Disk space is low than 100MiB: available={}MiB", free.unwrap() / 1024 / 1024);
            }

            if verify_cache {
                info!("Start force cache check");
            } else {
                info!("Start foreground cache scan due to low disk space");
            }
            new.scan_cache(static_range, 16, verify_cache).await?;
            LocalCacheManager::start_background_task(manager);
        } else {
            // Background cache scan
            if verify_cache {
                info!("Start background force cache check");
            } else {
                info!("Start background cache scan");
            }
            spawn(async move {
                if let Err(err) = manager.scan_cache(static_range, 4, verify_cache).await {
                    error!("Cache scan error: {}", err);
                    let _ = shutdown.send(());
                }
                LocalCacheManager::start_background_task(manager);
            });
        }

        Ok(new)
    }

    pub async fn create_temp_file(&self) -> TempPath {
        let temp_dir = self.temp_dir.clone();
        spawn_blocking(|| {
            tempfile::Builder::new()
                .prefix("proxyfile_")
                .tempfile_in(temp_dir)
                .unwrap()
                .into_temp_path()
        })
        .await
        .unwrap()
    }

    pub async fn get_file(self: &Arc<Self>, info: &CacheFileInfo, offset: Option<u64>) -> CacheFileResult<CacheStream> {
        let path = info.to_path(&self.cache_dir);

        // Check exists and open file
        let io_pool = self.get_io_pool();
        let path2 = path.clone();
        let Ok(Ok(metadata)) = io_pool.spawn(async move { std::fs::metadata(&path2) }).await else {
            return CacheFileResult::NotFound;
        };
        if !metadata.is_file() || metadata.len() != info.size() as u64 {
            warn!("Unexpected cache file metadata: path={:?} type={:?}, size={}", path, metadata.file_type(), metadata.len());
            return CacheFileResult::NotFound;
        }
        let path2 = path.clone();
        let mut file_reader = match io_pool.spawn(async move { std::fs::File::open(&path2) }).await {
            Ok(Ok(file)) => FileReader::new(io_pool.clone(), file, 64 * 1024), // 64KiB buffer
            Ok(Err(err)) => {
                error!("Open cache file error: path={:?}, err={}", &path, err);
                return CacheFileResult::NotFound;
            }
            Err(err) => {
                error!("Open cache file error: path={:?}, err={}", &path, err);
                return CacheFileResult::NotFound;
            }
        };

        // Skip hash check if file is recently accessed
        let one_week_ago = SystemTime::now() - Duration::from_secs(60 * 60 * 24 * 7);
        if FileTime::from_last_modification_time(&metadata) >= one_week_ago.into() {
            // Handle offset for range request
            if let Some(offset) = offset
                && offset != 0
                && file_reader.seek(offset).await.is_ok()
            {
                return CacheFileResult::Partial(file_reader.boxed());
            }
            return CacheFileResult::Full(file_reader.boxed());
        }

        self.mark_recently_accessed(info).await;
        let cache_manager = self.clone();
        let info = info.clone();
        let (tx, mut rx) = channel::<Result<Bytes, Error>>(1);
        tokio::spawn(async move {
            let file_size = metadata.len();
            let mut read_off = 0;
            let mut hasher = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);

            while read_off < file_size {
                let buffer = match file_reader.read().await {
                    Ok(buf) => buf,
                    Err(err) => {
                        error!("Read cache file error: path={:?}, err={}", &path, err);
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                };
                read_off += buffer.len() as u64;
                hasher.update(&buffer);
                if let Some(offset) = offset {
                    // Skip buffer out of request range
                    if offset < read_off {
                        let mut buffer = buffer;
                        // Cut buffer to offset
                        if offset > read_off - buffer.len() as u64 {
                            let cut = buffer.len() - (read_off - offset) as usize;
                            buffer = buffer.split_off(cut)
                        }

                        let _ = tx.send(Ok(buffer)).await;
                    }
                } else {
                    let _ = tx.send(Ok(buffer)).await;
                }
            }

            let hash = hasher.finish();
            if hash.as_ref() != info.hash() {
                warn!("Detected corrupt cache file: path={:?}, hash={:x?}, actual={:x?}", &path, info.hash(), hash);
                cache_manager.remove_cache(&info).await;
            }
        });

        let stream = stream! {
            while let Some(item) = rx.recv().await {
                yield item;
            }
        }
        .boxed();
        if offset.is_some() {
            CacheFileResult::Partial(stream)
        } else {
            CacheFileResult::Full(stream)
        }
    }

    pub async fn import_cache(&self, info: &CacheFileInfo, file_path: &TempPath) -> Result<(), Error> {
        let path = info.to_path(&self.cache_dir);
        let dir = path.parent().unwrap();

        if metadata(dir).await.is_err()
            && let Err(err) = create_dir_all(dir).await
        {
            error!("Create cache directory fail: {}", err);
            return Err(err);
        }

        // Try remove existing file
        self.remove_cache(info).await;

        // Importing
        if rename(&file_path, &path).await.is_err() {
            // Can't cross fs move file, try copy.
            if let Err(err) = copy(file_path, &path).await {
                error!("Import cache failed: {}", err);
                return Err(err);
            }
        }

        // Fix permission
        fix_permission(&path).await;

        let Some(size) = async_filesize(&path).await else {
            let err = Error::other("imported cache file size unavailable");
            error!("Import cache failed: {}", err);
            return Err(err);
        };
        self.cache_state.lock().entry(info.static_range()).or_default().add_file(size);

        self.metrics.cache_count.inc();
        self.metrics.cache_size.inc_by(size);
        Ok(())
    }

    pub async fn remove_cache(&self, info: &CacheFileInfo) -> Option<()> {
        let path = info.to_path(&self.cache_dir);
        let metadata = metadata(&path).await.ok()?;
        let size = async_filesize_fast(&path, &metadata).await?;

        debug!("Delete cache: {:?}", path);
        if let Err(err) = std::fs::remove_file(&path) {
            error!("Delete cache file error: path={:?}, err={}", &path, err);
            return None;
        }

        if let Some(state) = self.cache_state.lock().get_mut(&info.static_range()) {
            state.remove_file(size);
        }

        self.metrics.cache_count.dec();
        self.metrics.cache_size.dec_by(size);

        Some(())
    }

    pub fn update_settings(&self, settings: Arc<Settings>) {
        let size_limit = settings.size_limit();
        info!("Set size limit to {:} GiB", size_limit / 1024 / 1024 / 1024);
        self.size_limit.store(size_limit, Relaxed);
        self.metrics.cache_capacity.set(size_limit.try_into().unwrap_or(i64::MAX));
    }

    pub async fn save_state(&self) {
        let mut file = match File::create(&self.cache_state_path).await {
            Ok(file) => file,
            Err(err) => {
                error!("Create cache state file error: err={}", err);
                return;
            }
        };
        let buf = match rmp_serde::to_vec_named(&*self.cache_state.lock()) {
            Ok(buf) => buf,
            Err(err) => {
                error!("Serialize cache state error: err={}", err);
                return;
            }
        };
        if let Err(err) = file.write_all(&buf).await {
            error!("Write cache state error: err={}", err);
        }
    }

    fn get_io_pool(&self) -> Handle {
        self.io_pool.as_ref().map_or_else(|| Handle::current(), |rt| rt.handle().clone())
    }

    fn start_background_task(new: Arc<Self>) {
        let manager = Arc::downgrade(&new);
        spawn(async move {
            // Check cache size every 10min
            let mut interval = interval(Duration::from_mins(10));
            interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if let Some(manager) = manager.upgrade() {
                    manager.save_state().await;
                    manager.check_cache_usage().await;
                } else {
                    break;
                }
            }
        });
    }

    async fn mark_recently_accessed(&self, info: &CacheFileInfo) {
        let path = info.to_path(&self.cache_dir);
        let _ = spawn_blocking(move || {
            if let Err(err) = set_file_mtime(&path, FileTime::now()) {
                error!("Update cache file time error: path={:?}, err={}", &path, err);
            }
        })
        .await;
    }

    async fn scan_cache(&self, static_range: Vec<String>, parallelism: usize, verify_cache: bool) -> Result<(), Error> {
        let mut dirs = Vec::with_capacity(static_range.len());

        let mut root = read_dir(&self.cache_dir).await?;
        while let Some(l1) = root.next_entry().await? {
            let l1_path = l1.path();
            if !l1_path.is_dir() {
                warn!("Found unexpected file in cache dir: {}", l1_path.to_str().unwrap_or_default());
                continue;
            };

            let mut l1_stream = read_dir(&l1_path).await?;
            while let Some(l2) = l1_stream.next_entry().await? {
                let l2_path = l2.path();
                if !l2_path.is_dir() {
                    warn!("Found unexpected file in cache dir: {}", l2_path.to_str().unwrap_or_default());
                    continue;
                };

                let mut hash = l1.file_name().clone();
                hash.push(l2.file_name());
                if let Some(sr) = static_range.iter().find(|sr| hash.eq_ignore_ascii_case(sr)) {
                    dirs.push((sr, l2_path));
                } else {
                    warn!("Delete not in static range dir: {}", l2_path.to_str().unwrap_or_default());
                    if let Err(err) = remove_dir_all(&l2_path).await {
                        error!("Delete cache dir error: path={:?}, err={}", &l2_path, err);
                    }
                }
            }
        }

        debug!("Cache dir number: {}", &dirs.len());

        let mut counter = 0;
        let total = dirs.len();
        for (sr, path) in dirs.into_iter() {
            // Check old state match
            let file_count = match open_dir(&path).await {
                Some(stream) => stream.filter_map(|e| async { e.ok() }).count().await as u64,
                None => continue,
            };
            if file_count == self.cache_state.lock().get(sr).map(|s| s.file_count).unwrap_or(0) {
                counter += 1;
                if counter % 100 == 0 || counter == total {
                    info!("Scanned {}/{} static ranges.", counter, total);
                }
                continue;
            }

            // State mismatch, scan dir
            self.cache_state.lock().remove(sr); // Clear old state

            let files = match open_dir(&path).await {
                Some(mut stream) => list_files(&mut stream).await,
                None => continue,
            };

            stream::iter(files)
                .for_each_concurrent(parallelism, |entry| async move {
                    let path = entry.path();
                    let metadata = entry.metadata().await;
                    if let Err(err) = metadata {
                        error!("Read cache file metadata error: path={:?}, err={}", path, err);
                        return;
                    }
                    let metadata = metadata.unwrap();
                    if metadata.is_dir() {
                        warn!("Found unexpected dir in cache dir: {:?}", path);
                        return;
                    }

                    // Parse info
                    let info = entry.file_name().to_str().and_then(CacheFileInfo::from_file_id);
                    if info.is_none() {
                        warn!("Invalid cache file: {:?}", path);
                        return;
                    }
                    let info = info.unwrap();

                    let size = metadata.len();
                    if size != info.size() as u64 {
                        warn!("Delete corrupt cache file: path={:?}, size={:x?}, actual={:x?}", &path, &info.size(), size);

                        if let Err(err) = remove_file(&path).await {
                            error!("Delete corrupt cache file error: path={:?}, err={}", &path, err);
                        }
                        return;
                    }

                    if verify_cache {
                        let mut file = match File::open(&path).await {
                            Ok(file) => file,
                            Err(err) => {
                                error!("Open cache file {:?} error: {}", path, err);
                                return;
                            }
                        };
                        let mut hasher = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
                        let mut buf = vec![0; 1024 * 1024]; // 1MiB
                        loop {
                            match file.read(&mut buf).await {
                                Ok(n) => {
                                    if n == 0 {
                                        break;
                                    }
                                    hasher.update(&buf[0..n]);
                                }
                                Err(e) => {
                                    error!("Read cache file {:?} error: {}", path, e);
                                    break;
                                }
                            }
                        }
                        let actual_hash = hasher.finish();
                        if actual_hash.as_ref() != info.hash {
                            warn!("Delete corrupt cache file: path={:?}, hash={:x?}, actual={:x?}", path, &info.hash, &actual_hash);
                            if let Err(err) = remove_file(&path).await {
                                error!("Delete corrupt cache file error: path={:?}, err={}", path, err);
                            }
                            return;
                        }
                    }

                    // Update cache state
                    if let Some(size) = async_filesize_fast(&path, &metadata).await {
                        let mtime = FileTime::from_last_modification_time(&metadata).unix_seconds();
                        let mut cache_state = self.cache_state.lock();
                        let state = cache_state.entry(info.static_range()).or_default();
                        state.add_file(size);
                        if state.oldest > mtime {
                            state.oldest = mtime;
                        }
                    }
                })
                .await;

            // Scan progress
            counter += 1;
            if counter % 100 == 0 || counter == total {
                info!("Scanned {}/{} static ranges.", counter, total);
            }
        }

        if counter == 0 && static_range.len() > 20 {
            error!(
                "This client has static ranges assigned to it, but the cache is empty. Check file permissions and file system integrity."
            );
            return Err(Error::new(std::io::ErrorKind::NotFound, "Cache is empty."));
        }

        let (total_size, file_count) = self
            .cache_state
            .lock()
            .values()
            .fold((0, 0), |(size, count), state| (size + state.size, count + state.file_count));
        info!("Finished cache scan. Cache size: {}, file count: {}", total_size, file_count);

        self.metrics.cache_size.set(total_size);
        self.metrics.cache_count.set(file_count);
        self.metrics.static_range.set(self.cache_state.lock().len() as i64);

        Ok(())
    }

    async fn check_cache_usage(&self) {
        let total_size = self.cache_state.lock().values().fold(0, |acc, state| acc + state.size);
        let size_limit = self.size_limit.load(Relaxed);
        let disk_free = get_available_space(&self.cache_dir);
        let mut need_free = total_size.saturating_sub(size_limit);

        // Update metrics
        self.metrics.cache_size.set(total_size);
        self.metrics.static_range.set(self.cache_state.lock().len() as i64);

        if let Some(free) = disk_free
            && free < SIZE_100MB
        {
            warn!("Disk space is low than 100MiB: available={}MiB", free / 1024 / 1024);
            need_free += SIZE_100MB.saturating_sub(free);
        }

        debug!("Cache usage: totel={total_size}bytes, limit={size_limit}bytes, available={disk_free:?}bytes");

        if need_free == 0 {
            return;
        }

        // Minimum cleanup 100MB
        if need_free < SIZE_100MB {
            need_free = SIZE_100MB;
        }

        debug!("Start cache cleaner: need_free={}bytes", need_free);
        while need_free > 0 {
            // Select the oldest directory
            let static_range;
            let target_dir;
            let cut_off;
            {
                let map = self.cache_state.lock();
                let mut state = map.iter().collect::<Vec<_>>();
                if state.is_empty() {
                    return;
                }
                state.sort_unstable_by_key(|(_, a)| a.oldest);
                let (sr, state) = state[0];
                static_range = sr.clone();
                target_dir = self.cache_dir.join(&sr[0..2]).join(&sr[2..4]);
                // Set max cleanup cutoff based on the oldest time
                let offset = match DateTime::from_timestamp_secs(state.oldest).map(|date| Utc::now().signed_duration_since(date)) {
                    Some(date) if date > TimeDelta::days(180) => 86400 * 30, // 30 days
                    Some(date) if date > TimeDelta::days(90) => 86400 * 7,   // 7 days
                    Some(date) if date > TimeDelta::days(30) => 86400 * 3,   // 3 days
                    _ => 86400,                                              // Default 1 day
                };
                cut_off = FileTime::from_unix_time(state.oldest + offset, 0);
            }

            // List files
            let files = match open_dir(&target_dir).await {
                Some(mut stream) => list_files(&mut stream).await,
                None => break,
            };

            // Sort by mtime
            let mut files: Vec<(DirEntry, FileTime, Metadata)> = stream::iter(files)
                .filter_map(|entry| async move {
                    let metadata = match entry.metadata().await {
                        Ok(metadata) => metadata,
                        Err(err) => {
                            error!("Read cache dir {:?} error: {}", entry.path(), err);
                            return None;
                        }
                    };

                    if metadata.is_file() {
                        Some((entry, FileTime::from_last_modification_time(&metadata), metadata))
                    } else {
                        None
                    }
                })
                .collect()
                .await;
            files.sort_unstable_by_key(|(_, a, _)| *a);

            // Delete cache until need_free is 0 or mtime is new than cut_off
            let mut new_oldest = files.last().map_or_else(FileTime::now, |(_, mtime, _)| *mtime);
            for (entry, mtime, metadata) in files {
                if mtime > cut_off || need_free == 0 {
                    new_oldest = mtime;
                    break;
                }

                let info = entry.file_name().to_str().and_then(CacheFileInfo::from_file_id);
                let path = entry.path();
                if info.is_none() {
                    warn!("Invalid cache file: {:?}", path);
                    continue;
                }

                if let Some(size) = async_filesize_fast(&path, &metadata).await {
                    self.remove_cache(&info.unwrap()).await;
                    need_free = need_free.saturating_sub(size);
                }
            }

            // Update oldest
            if let Some(state) = self.cache_state.lock().get_mut(&static_range) {
                state.oldest = new_oldest.unix_seconds();
            }
            self.save_state().await;
        }
    }
}

async fn async_filesize(path: &Path) -> Option<u64> {
    let path2 = path.to_path_buf();
    match spawn_blocking(move || file_real_size(path2)).await {
        Ok(Ok(size)) => Some(size),
        Ok(Err(e)) => {
            error!("Read cache file {:?} size error: {}", path, e);
            None
        }
        Err(e) => {
            error!("Read cache file {:?} size error: {}", path, e);
            None
        }
    }
}

async fn async_filesize_fast(path: &Path, metadata: &Metadata) -> Option<u64> {
    let path2 = path.to_path_buf();
    let metadata = metadata.clone();
    match spawn_blocking(move || file_real_size_fast(path2, &metadata)).await {
        Ok(Ok(size)) => Some(size),
        Ok(Err(e)) => {
            error!("Read cache file {:?} size error: {}", path, e);
            None
        }
        Err(e) => {
            error!("Read cache file {:?} size error: {}", path, e);
            None
        }
    }
}

fn validate_full_response(headers: &reqwest::header::HeaderMap, file_size: u64) -> Result<(), Error> {
    let content_length = parse_content_length(headers)?;
    if content_length == file_size {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::InvalidData,
            format!("rclone full GET Content-Length mismatch: expected {file_size}, got {content_length}"),
        ))
    }
}

fn validate_partial_response(headers: &reqwest::header::HeaderMap, offset: u64, file_size: u64) -> Result<(), Error> {
    let expected_length = file_size
        .checked_sub(offset)
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, format!("rclone range offset {offset} exceeds file size {file_size}")))?;
    let content_length = parse_content_length(headers)?;
    if content_length != expected_length {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!("rclone range GET Content-Length mismatch: expected {expected_length}, got {content_length}"),
        ));
    }

    let content_range = headers
        .get(CONTENT_RANGE)
        .and_then(|header| header.to_str().ok())
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "rclone range GET missing Content-Range"))?;
    let (start, end, total) = parse_content_range(content_range)?;
    if start == offset && total == file_size && end.checked_sub(start).map(|span| span + 1) == Some(content_length) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::InvalidData,
            format!(
                "rclone range GET Content-Range mismatch: expected start={offset}, total={file_size}, len={content_length}; got {content_range}"
            ),
        ))
    }
}

fn parse_content_length(headers: &reqwest::header::HeaderMap) -> Result<u64, Error> {
    headers
        .get(CONTENT_LENGTH)
        .and_then(|header| header.to_str().ok())
        .and_then(|header| header.parse().ok())
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "rclone GET missing or invalid Content-Length"))
}

fn parse_content_range(header: &str) -> Result<(u64, u64, u64), Error> {
    let rest = header
        .strip_prefix("bytes ")
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, format!("invalid Content-Range prefix: {header}")))?;
    let (range, total) = rest
        .split_once('/')
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, format!("invalid Content-Range total: {header}")))?;
    let (start, end) = range
        .split_once('-')
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, format!("invalid Content-Range range: {header}")))?;
    let start = start
        .parse()
        .map_err(|_| Error::new(ErrorKind::InvalidData, format!("invalid Content-Range start: {header}")))?;
    let end = end
        .parse()
        .map_err(|_| Error::new(ErrorKind::InvalidData, format!("invalid Content-Range end: {header}")))?;
    let total = total
        .parse()
        .map_err(|_| Error::new(ErrorKind::InvalidData, format!("invalid Content-Range total: {header}")))?;
    Ok((start, end, total))
}

fn slash_path(path: &Path) -> Result<String, Error> {
    let mut segments = Vec::new();
    for component in path.components() {
        let std::path::Component::Normal(segment) = component else {
            return Err(Error::new(ErrorKind::InvalidInput, format!("cache relative path contains non-normal component: {path:?}")));
        };
        let segment = segment
            .to_str()
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, format!("cache relative path is not UTF-8: {path:?}")))?;
        segments.push(segment);
    }
    if segments.is_empty() {
        return Err(Error::new(ErrorKind::InvalidInput, "cache relative path is empty"));
    }
    Ok(segments.join("/"))
}

fn url_path(relative_path: &str) -> String {
    relative_path.split('/').map(percent_encode_segment).collect::<Vec<_>>().join("/")
}

fn percent_encode_segment(segment: &str) -> String {
    let mut encoded = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => encoded.push(byte as char),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

async fn delete_java_cache_data<P: AsRef<Path>>(data_dir: P) {
    let base = data_dir.as_ref();
    let _ = remove_file(base.join("pcache_info")).await;
    let _ = remove_file(base.join("pcache_ages")).await;
    let _ = remove_file(base.join("pcache_lru")).await;
}

async fn read_state(path: &Path) -> Result<HashMap<String, CacheState>, Box<dyn std::error::Error>> {
    let mut file = File::open(path).await?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).await?;
    Ok(rmp_serde::from_slice(&buf)?)
}

async fn open_dir(path: &Path) -> Option<ReadDirStream> {
    read_dir(path)
        .map_ok(ReadDirStream::new)
        .await
        .inspect_err(|err| error!("Read cache dir error: path={:?}, err={}", path, err))
        .ok()
}

async fn list_files(stream: &mut ReadDirStream) -> Vec<DirEntry> {
    let mut files: Vec<DirEntry> = stream
        .inspect_err(|err| error!("List cache file error: {}", err))
        .filter_map(|entry| async { entry.ok() })
        .collect()
        .await;

    sort_by_inode(&mut files);

    files
}

#[cfg(unix)]
fn sort_by_inode(files: &mut [DirEntry]) {
    files.sort_by_key(|f| f.ino());
}

#[cfg(not(unix))]
fn sort_by_inode(_files: &mut [DirEntry]) {
    // Not support
}

#[cfg(unix)]
async fn fix_permission(path: &Path) {
    use std::os::unix::prelude::PermissionsExt;

    use tokio::fs::set_permissions;

    _ = set_permissions(&path, PermissionsExt::from_mode(0o644)).await;
}

#[cfg(not(unix))]
async fn fix_permission(_path: &Path) {
    // Skip
}

#[cfg(unix)]
fn get_available_space(path: &Path) -> Option<u64> {
    use rustix::fs::statvfs;
    if let Ok(stat) = statvfs(path) {
        Some(stat.f_bavail * stat.f_bsize)
    } else {
        None
    }
}

#[cfg(windows)]
fn get_available_space(path: &Path) -> Option<u64> {
    use windows::{Win32::Storage::FileSystem::GetDiskFreeSpaceExW, core::HSTRING};

    let full_path = path.canonicalize().ok()?;
    let mut free: u64 = 0;

    if unsafe { GetDiskFreeSpaceExW(&HSTRING::from(full_path.as_path()), Some(&mut free), None, None) }.is_ok() {
        Some(free)
    } else {
        None
    }
}

#[cfg(not(any(unix, windows)))]
fn get_available_space(_path: &Path) -> Option<u64> {
    None // Not support
}

async fn clean_temp_dir(path: &Path) {
    info!("Deleting old temp files");

    if let Ok(mut dir) = read_dir(path).await {
        while let Ok(Some(file)) = dir.next_entry().await {
            let path = file.path();
            if path.is_file() && file.file_name().to_string_lossy().starts_with("proxyfile_") {
                debug!("Delete old temp file: {:?}", path);
                let _ = remove_file(path).await;
            }
        }
    }
}

#[derive(Clone, Hash, Eq, PartialEq)]
enum FileType {
    Jpeg,
    Png,
    Gif,
    Mp4,
    Webm,
    Webp,
    Avif,
    Jpegxl,
    Other(String),
}

impl FileType {
    fn to_mime(&self) -> Mime {
        match self {
            Self::Jpeg => mime::IMAGE_JPEG,
            Self::Png => mime::IMAGE_PNG,
            Self::Gif => mime::IMAGE_GIF,
            Self::Mp4 => "video/mp4".parse().unwrap(),
            Self::Webm => "video/webm".parse().unwrap(),
            Self::Webp => "image/webp".parse().unwrap(),
            Self::Avif => "image/avif".parse().unwrap(),
            Self::Jpegxl => "image/jxl".parse().unwrap(),
            Self::Other(_) => mime::APPLICATION_OCTET_STREAM,
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::Jpeg => "jpg",
            Self::Png => "png",
            Self::Gif => "gif",
            Self::Mp4 => "mp4",
            Self::Webm => "wbm",
            Self::Webp => "wbp",
            Self::Avif => "avf",
            Self::Jpegxl => "jxl",
            Self::Other(s) => s,
        }
    }
}

impl Display for FileType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl From<&str> for FileType {
    fn from(s: &str) -> Self {
        match s {
            "jpg" => Self::Jpeg,
            "png" => Self::Png,
            "gif" => Self::Gif,
            "mp4" => Self::Mp4,
            "wbm" => Self::Webm,
            "wbp" => Self::Webp,
            "avf" => Self::Avif,
            "jxl" => Self::Jpegxl,
            _ => Self::Other(s.to_string()),
        }
    }
}

#[derive(Clone, Hash, Eq, PartialEq)]
pub struct CacheFileInfo {
    hash: [u8; 20],
    size: u32,
    xres: u32,
    yres: u32,
    mime_type: FileType,
}

impl CacheFileInfo {
    pub fn from_file_id<T: AsRef<str>>(id: T) -> Option<CacheFileInfo> {
        let mut part = id.as_ref().split('-');
        let none_res = part.clone().count() == 3;

        Some(CacheFileInfo {
            hash: decode_to_array(part.next()?).ok()?,
            size: part.next().and_then(|s| s.parse().ok())?,
            xres: if none_res { 0 } else { part.next().and_then(|s| s.parse().ok())? },
            yres: if none_res { 0 } else { part.next().and_then(|s| s.parse().ok())? },
            mime_type: part.next()?.into(),
        })
    }

    /// Get the cache file's size.
    pub fn size(&self) -> u32 {
        self.size
    }

    pub fn hash(&self) -> [u8; 20] {
        self.hash
    }

    pub fn cache_file_name(&self) -> String {
        let hash = const_hex::encode(self.hash);
        if self.xres > 0 {
            format!("{}-{}-{}-{}-{}", hash, self.size, self.xres, self.yres, self.mime_type)
        } else {
            format!("{}-{}-{}", hash, self.size, self.mime_type)
        }
    }

    pub fn cache_relative_path(&self) -> PathBuf {
        let hash = const_hex::encode(self.hash);
        let filename = self.cache_file_name();
        let mut path = PathBuf::with_capacity(7 + filename.len()); // 2 level dir + filename length
        path.push(&hash[0..2]);
        path.push(&hash[2..4]);
        path.push(filename);
        path
    }

    fn to_path(&self, cache_dir: &Path) -> PathBuf {
        let relative = self.cache_relative_path();
        let base = cache_dir.as_os_str();
        let mut path = PathBuf::with_capacity(base.len() + 1 + relative.as_os_str().len());
        path.push(base);
        path.push(relative);
        path
    }

    fn static_range(&self) -> String {
        const_hex::encode(&self.hash[0..2])
    }

    pub fn mime_type(&self) -> Mime {
        self.mime_type.to_mime()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn collect_cache_stream(stream: CacheStream) -> Vec<u8> {
        stream
            .try_fold(Vec::new(), |mut acc, chunk| async move {
                acc.extend_from_slice(&chunk);
                Ok(acc)
            })
            .await
            .unwrap()
    }

    fn regular_file_count(path: &Path) -> usize {
        std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| {
                if path.is_dir() {
                    regular_file_count(&path)
                } else if path.is_file() {
                    1
                } else {
                    0
                }
            })
            .sum()
    }

    #[test]
    fn cache_relative_path_matches_legacy_layout() {
        let info = CacheFileInfo::from_file_id("0123456789abcdef0123456789abcdef01234567-12345-jpg").unwrap();
        assert_eq!(info.cache_file_name(), "0123456789abcdef0123456789abcdef01234567-12345-jpg");
        assert_eq!(info.cache_relative_path(), PathBuf::from("01").join("23").join(info.cache_file_name()));
    }

    #[tokio::test]
    #[ignore = "integration test: requires an installed rclone binary and starts a local rclone subprocess"]
    async fn rclone_backend_import_and_hit_full_and_range_integration() {
        let remote_dir = tempfile::tempdir().unwrap();
        let config_dir = tempfile::tempdir().unwrap();
        let data_dir = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let temp_dir = tempfile::tempdir().unwrap();
        let config_path = config_dir.path().join("rclone.conf");
        std::fs::write(&config_path, "[local]\ntype = local\n").unwrap();

        let manager = Arc::new(
            RcloneManager::start(
                crate::rclone_manager::RcloneConfig::new(
                    PathBuf::from("rclone"),
                    config_path,
                    format!("local:{}", remote_dir.path().display()),
                    None,
                    None,
                    Some(Duration::from_secs(10)),
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap(),
        );

        let cache = CacheManager::new_rclone(
            CacheConfig::new(data_dir.path(), cache_dir.path(), temp_dir.path()),
            manager.clone(),
            Arc::new(Metrics::new()),
        )
        .await
        .unwrap();

        let body = b"0123456789abcdef";
        let hash = digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, body);
        let info = CacheFileInfo {
            hash: hash.as_ref().try_into().unwrap(),
            size: body.len() as u32,
            xres: 0,
            yres: 0,
            mime_type: FileType::Jpeg,
        };

        let mut tempfile = tempfile::NamedTempFile::new_in(temp_dir.path()).unwrap();
        std::io::Write::write_all(&mut tempfile, body).unwrap();
        let temp_path = tempfile.into_temp_path();

        cache.import_cache(&info, &temp_path).await.unwrap();
        assert!(remote_dir.path().join(info.cache_relative_path()).is_file());
        assert_eq!(regular_file_count(cache_dir.path()), 0);
        assert!(!data_dir.path().join("cache_state.dat").exists());

        let full = match cache.get_file(&info, None).await {
            CacheFileResult::Full(stream) => collect_cache_stream(stream).await,
            CacheFileResult::NotFound => panic!("expected full remote cache hit, got miss"),
            CacheFileResult::Fatal(err) => panic!("expected full remote cache hit, got fatal: {err}"),
            CacheFileResult::Partial(_) => panic!("expected full remote cache hit, got partial"),
        };
        assert_eq!(&full[..], body);

        let partial = match cache.get_file(&info, Some(4)).await {
            CacheFileResult::Partial(stream) => collect_cache_stream(stream).await,
            _ => panic!("expected partial remote cache hit"),
        };
        assert_eq!(&partial[..], &body[4..]);

        manager.shutdown().await;
    }
}
