use std::{
    io::SeekFrom,
    ops::RangeInclusive,
    sync::Arc,
    time::{Duration, Instant},
};

use async_stream::stream;
use aws_lc_rs::digest;
use axum::{
    body::Body,
    extract::{Path, State},
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{
            ACCEPT_RANGES, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG, IF_NONE_MATCH, IF_RANGE,
            RANGE,
        },
    },
    response::{IntoResponse, Response},
};
use bytes::BytesMut;
use futures::StreamExt;
use http_range_header::parse_range_header;
use log::error;
use reqwest::IntoUrl;
use tempfile::TempPath;
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::watch,
    time::{sleep, timeout},
};

use crate::{
    AppState, CacheDownloadStatus,
    cache_manager::{CacheFileInfo, CacheFileResult},
    metrics::{LABEL_CACHE_DOWNLOAD, LABEL_CACHE_FETCH_URL},
    route::{forbidden, not_found, parse_additional},
    server::util::TruncateBody,
    util::{create_http_client, string_to_hash},
};

const TTL: RangeInclusive<i64> = -900..=900; // Token TTL 15 minutes
const CACHE_HEADER: HeaderValue = HeaderValue::from_static("public, max-age=31536000, immutable");
const DEFAULT_CD: HeaderValue = HeaderValue::from_static("inline");

pub(super) async fn hath(
    Path((file_id, additional, file_name)): Path<(String, String, String)>,
    headers: HeaderMap,
    data: State<Arc<AppState>>,
) -> impl IntoResponse {
    let additional = parse_additional(&additional);
    let mut keystamp = additional.get("keystamp").unwrap_or(&"").split('-');
    let file_index = additional.get("fileindex").unwrap_or(&"");
    let xres = additional.get("xres").unwrap_or(&"");

    // keystamp check
    let time = keystamp.next().unwrap_or_default();
    let hash = keystamp.next().unwrap_or_default();
    let time_diff = &(data.rpc.get_timestemp() - time.parse::<i64>().unwrap_or_default());
    let hash_string = format!("{}-{}-{}-hotlinkthis", time, file_id, data.rpc.key());
    if time.is_empty() || hash.is_empty() || !TTL.contains(time_diff) || !string_to_hash(hash_string).starts_with(hash) {
        return forbidden();
    };

    // Parse file info
    let info = match CacheFileInfo::from_file_id(&file_id) {
        Some(info) => info,
        None => return not_found(),
    };
    let file_size = info.size() as u64;
    let content_type = HeaderValue::from_maybe_shared(info.mime_type().to_string()).unwrap();
    let content_disposition = HeaderValue::from_maybe_shared(format!("inline; filename=\"{file_name}\"")).unwrap_or(DEFAULT_CD);

    // ETag
    // Browser only send range request if have etag
    let etag = {
        let mut builder = String::with_capacity(10);
        builder.push('"');
        builder.push_str(&const_hex::encode(&info.hash()[..4])); // First 8 hex
        builder.push('"');
        builder
    };
    // Handle If-None-Match
    if headers.get(IF_NONE_MATCH).is_some_and(|h| h.to_str().is_ok_and(|s| s == etag)) {
        // 304 Not Modified
        return Response::builder()
            .header(CACHE_CONTROL, CACHE_HEADER)
            .header(CONTENT_LENGTH, file_size) // rfc9110 section 8.6
            .header(ETAG, etag)
            .status(StatusCode::NOT_MODIFIED)
            .body(Body::empty())
            .unwrap();
    }

    // Range request
    let mut range = headers
        .get(RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|h| parse_range_header(h).ok())
        .and_then(|r| r.validate(file_size).ok())
        .filter(|r| r.len() == 1)
        .and_then(|r| r.into_iter().next());
    // Check If-Range
    if headers.get(IF_RANGE).is_some_and(|h| h.to_str().is_ok_and(|s| s != etag)) {
        range.take(); // etag not match, ignore range request
    }

    // Build response
    let response = Response::builder()
        .header(CACHE_CONTROL, CACHE_HEADER)
        .header(CONTENT_DISPOSITION, content_disposition)
        .header(CONTENT_TYPE, content_type)
        .header(ETAG, etag);

    // Check cache hit
    let file_stream = match data.cache_manager.get_file(&info, range.as_ref().map(|r| *r.start())).await {
        CacheFileResult::Full(stream) => {
            if range.as_ref().is_some_and(|r| *r.start() != 0) {
                // File seek fail, reject range request
                range.take();
            }
            Some(stream)
        }
        CacheFileResult::Partial(stream) => Some(stream),
        CacheFileResult::NotFound => None,
        CacheFileResult::Fatal(err) => {
            error!("Cache backend failure while reading cache file: {}", err);
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };

    if let Some(stream) = file_stream {
        return if let Some(r) = range {
            let content_length = r.end() - r.start() + 1;
            let content_range = format!("bytes {}-{}/{}", r.start(), r.end(), file_size);
            response
                .header(ACCEPT_RANGES, "bytes")
                .header(CONTENT_LENGTH, content_length)
                .header(CONTENT_RANGE, content_range)
                .status(StatusCode::PARTIAL_CONTENT)
                .body(Body::new(TruncateBody::new(Body::from_stream(stream), content_length)))
                .unwrap()
        } else {
            response
                .header(ACCEPT_RANGES, "bytes")
                .header(CONTENT_LENGTH, file_size)
                .body(Body::from_stream(stream))
                .unwrap()
        };
    }

    if data.cache_manager.is_remote() {
        return remote_cache_miss(response, &file_id, file_index, xres, info, file_size, range.clone(), data.0.clone()).await;
    }

    // Cache miss, proxy request
    // Check if the file is already downloading
    let (temp_tx, temp_rx) = watch::channel(None); // Tempfile
    let tx = Arc::new(watch::channel(CacheDownloadStatus::Pending).0); // Download progress
    let state;
    {
        let mut download_state = data.download_state.lock();
        state = download_state.get(&info.hash()).cloned();
        // Tracking download progress
        if state.is_none() {
            download_state.insert(info.hash(), (temp_rx.clone(), tx.clone()));
        }
    }

    let (temp_path, mut rx) = if let Some((mut tempfile, progress)) = state {
        let tempfile = tempfile.wait_for(Option::is_some).await;
        if let Err(err) = tempfile {
            error!("Waiting tempfile create error: {}", err);
            data.download_state.lock().remove(&info.hash());
            return not_found();
        }
        (tempfile.unwrap().as_ref().unwrap().clone(), progress.subscribe())
    } else {
        // Make sure the state will be removed when cancellation.
        let data2 = data.clone();
        let state_guard = scopeguard::guard(info.hash(), move |hash| {
            data2.download_state.lock().remove(&hash);
        });

        let temp_path = Arc::new(data.cache_manager.create_temp_file().await);
        temp_tx.send_replace(Some(temp_path.clone()));

        let metrics = data.metrics.clone();
        let fetch_time = Instant::now();
        let sources = match data.rpc.sr_fetch(file_index, xres, &file_id).await {
            Some(v) => v,
            None => return not_found(),
        };
        metrics
            .cache_received_duration
            .get_or_create(&LABEL_CACHE_FETCH_URL)
            .observe(fetch_time.elapsed().as_secs_f64());

        // Download worker
        let tx2: Arc<watch::Sender<CacheDownloadStatus>> = tx.clone();
        let info2 = info.clone();
        let temp_path2 = temp_path.clone();
        tokio::spawn(async move {
            let download_time = Instant::now();
            let mut hasher = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
            let mut progress = 0;
            let mut reqwest = data.reqwest.clone();
            let mut sources = sources.iter().cycle();
            let mut use_proxy = data.has_proxy;
            'retry: for retry in 0..3 {
                let mut file = match OpenOptions::new().write(true).create(true).truncate(false).open(&*temp_path2).await {
                    Ok(mut f) => {
                        if let Err(err) = f.seek(SeekFrom::Start(progress)).await {
                            error!("Cache tempfile seek fail: {}", err);
                            continue;
                        }
                        f
                    }
                    Err(err) => {
                        error!("Cache tempfile create fail: {}", err);
                        continue;
                    }
                };

                // Send request
                let source = sources.next().unwrap();
                let request = reqwest.get(source).send().await;
                let mut stream = match request.and_then(|r| r.error_for_status()) {
                    Ok(r) => r.bytes_stream(),
                    Err(mut err) => {
                        err = err_with_url(err, source);
                        error!("Cache download request fail: {err:?}");

                        // Disable proxy on connect error and third retry
                        if use_proxy && (err.is_connect() || retry == 1) {
                            reqwest = create_http_client(Duration::from_secs(30), None);
                            use_proxy = false;
                        }

                        continue;
                    }
                };

                // Start download
                let mut download = 0;
                while let Some(bytes) = stream.next().await {
                    let bytes = match bytes {
                        Ok(it) => it,
                        Err(mut err) => {
                            err = err_with_url(err, source);
                            error!("Cache download fail: {err:?}");
                            continue 'retry;
                        }
                    };
                    download += bytes.len() as u64;

                    // Skip downloaded data
                    if download <= progress {
                        continue;
                    }
                    let write_size = (download - progress) as usize;
                    let start = bytes.len() - write_size;
                    let data = &bytes[start..];
                    if let Err(err) = file.write_all(data).await {
                        error!("Cache tempfile write fail: {}", err);
                        break 'retry;
                    }
                    hasher.update(data);
                    progress += write_size as u64;
                    metrics.cache_received_size.inc_by(write_size as u64);
                    tx2.send_replace(CacheDownloadStatus::Progress(progress));
                }
                if progress == file_size {
                    if let Err(err) = file.flush().await {
                        error!("Cache tempfile flush fail: {}", err);
                        break 'retry;
                    }
                    let hash = hasher.finish();
                    let duration = download_time.elapsed();
                    tx2.send_replace(CacheDownloadStatus::Progress(progress));
                    let _ = file.sync_all().await; // fsync
                    drop(file); // Close file
                    tx2.closed().await; // Wait all request done
                    data.download_state.lock().remove(&info2.hash());
                    if hash.as_ref() == info2.hash() {
                        tx2.closed().await; // Wait again to avoid race conditions
                        match data.cache_manager.import_cache(&info2, &temp_path2).await {
                            Ok(()) => {
                                metrics.cache_received.inc();
                                metrics
                                    .cache_received_duration
                                    .get_or_create(&LABEL_CACHE_DOWNLOAD)
                                    .observe(duration.as_secs_f64());
                            }
                            Err(err) => error!("Cache import failed after hash verification: {}", err),
                        }
                    } else {
                        error!("Cache tempfile hash mismatch: expected: {:x?}, got: {:x?}", info2.hash(), hash);
                    }
                    return;
                }
            }

            // Try remove from download state anyway
            drop(state_guard);
        });

        (temp_path, tx.subscribe())
    };

    // Wait download start or 404
    let no_progress = rx.borrow().progress_bytes() == 0;
    if no_progress && rx.changed().await.is_err() {
        return not_found();
    }

    response
        .header(CONTENT_LENGTH, file_size)
        .body(Body::from_stream(stream! {
            let mut file = File::open(temp_path.as_ref()).await.unwrap();
            let mut read_off = 0;
            let mut write_off = rx.borrow().progress_bytes();

            let wait_time = Duration::from_secs(30);
            'watch: while write_off > read_off || timeout(wait_time, rx.changed()).await.is_ok_and(|r| r.is_ok()) {
                write_off = rx.borrow().progress_bytes();

                let mut buffer = BytesMut::with_capacity(64*1024); // 64 KiB
                while write_off > read_off {
                    buffer.reserve(64*1024);
                    match file.read_buf(&mut buffer).await {
                        Ok(0) => {
                            // Data may not synced to disk, retry later
                            sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                        Ok(s) => read_off += s as u64,
                        Err(err) => yield Err(err)
                    }
                    yield Ok(buffer.split().freeze());

                    // EOF
                    if read_off == file_size {
                        break 'watch;
                    }
                }
            }
        }))
        .unwrap()
}

#[derive(Debug)]
enum RemoteMissError {
    NotFound,
    Backend,
}

async fn remote_cache_miss(
    response: axum::http::response::Builder,
    file_id: &str,
    file_index: &str,
    xres: &str,
    info: CacheFileInfo,
    file_size: u64,
    range: Option<RangeInclusive<u64>>,
    data: Arc<AppState>,
) -> Response {
    let (temp_tx, temp_rx) = watch::channel(None);
    let tx = Arc::new(watch::channel(CacheDownloadStatus::Pending).0);
    let state;
    {
        let mut download_state = data.download_state.lock();
        state = download_state.get(&info.hash()).cloned();
        if state.is_none() {
            download_state.insert(info.hash(), (temp_rx.clone(), tx.clone()));
        }
    }

    if let Some((mut tempfile, progress)) = state {
        let tempfile = tempfile.wait_for(Option::is_some).await;
        if let Err(err) = tempfile {
            error!("Waiting remote cache tempfile create error: {}", err);
            data.download_state.lock().remove(&info.hash());
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let temp_path = tempfile.unwrap().as_ref().unwrap().clone();
        let mut rx = progress.subscribe();
        loop {
            let status = *rx.borrow();
            match status {
                CacheDownloadStatus::Complete => return serve_temp_file(response, temp_path, file_size, range).await,
                CacheDownloadStatus::NotFound => return not_found(),
                CacheDownloadStatus::RemoteFailed => return StatusCode::BAD_GATEWAY.into_response(),
                CacheDownloadStatus::Pending | CacheDownloadStatus::Progress(_) => (),
            }

            if rx.changed().await.is_err() {
                let status = *rx.borrow();
                return match status {
                    CacheDownloadStatus::Complete => serve_temp_file(response, temp_path, file_size, range).await,
                    CacheDownloadStatus::NotFound => not_found(),
                    _ => StatusCode::BAD_GATEWAY.into_response(),
                };
            }
        }
    }

    let data2 = data.clone();
    let state_guard = scopeguard::guard(info.hash(), move |hash| {
        data2.download_state.lock().remove(&hash);
    });

    let temp_path = Arc::new(data.cache_manager.create_temp_file().await);
    temp_tx.send_replace(Some(temp_path.clone()));

    let metrics = data.metrics.clone();
    let fetch_time = Instant::now();
    let sources = match data.rpc.sr_fetch(file_index, xres, file_id).await {
        Some(v) if !v.is_empty() => v,
        _ => {
            tx.send_replace(CacheDownloadStatus::NotFound);
            drop(state_guard);
            return not_found();
        }
    };
    metrics
        .cache_received_duration
        .get_or_create(&LABEL_CACHE_FETCH_URL)
        .observe(fetch_time.elapsed().as_secs_f64());

    match download_verify_import_remote(data, sources, info, file_size, temp_path.clone(), tx.clone()).await {
        Ok(duration) => {
            tx.send_replace(CacheDownloadStatus::Complete);
            metrics.cache_received.inc();
            metrics
                .cache_received_duration
                .get_or_create(&LABEL_CACHE_DOWNLOAD)
                .observe(duration.as_secs_f64());
            drop(state_guard);
            serve_temp_file(response, temp_path, file_size, range).await
        }
        Err(RemoteMissError::NotFound) => {
            tx.send_replace(CacheDownloadStatus::NotFound);
            drop(state_guard);
            not_found()
        }
        Err(RemoteMissError::Backend) => {
            tx.send_replace(CacheDownloadStatus::RemoteFailed);
            drop(state_guard);
            StatusCode::BAD_GATEWAY.into_response()
        }
    }
}

async fn download_verify_import_remote(
    data: Arc<AppState>,
    sources: Vec<String>,
    info: CacheFileInfo,
    file_size: u64,
    temp_path: Arc<TempPath>,
    tx: Arc<watch::Sender<CacheDownloadStatus>>,
) -> Result<Duration, RemoteMissError> {
    let download_time = Instant::now();
    let mut hasher = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
    let mut progress = 0;
    let mut reqwest = data.reqwest.clone();
    let mut sources = sources.iter().cycle();
    let mut use_proxy = data.has_proxy;

    'retry: for retry in 0..3 {
        let mut file = match OpenOptions::new().write(true).create(true).truncate(false).open(&*temp_path).await {
            Ok(mut f) => {
                if let Err(err) = f.seek(SeekFrom::Start(progress)).await {
                    error!("Remote cache tempfile seek fail: {}", err);
                    return Err(RemoteMissError::Backend);
                }
                f
            }
            Err(err) => {
                error!("Remote cache tempfile create fail: {}", err);
                return Err(RemoteMissError::Backend);
            }
        };

        let Some(source) = sources.next() else {
            return Err(RemoteMissError::NotFound);
        };
        let request = reqwest.get(source).send().await;
        let mut stream = match request.and_then(|r| r.error_for_status()) {
            Ok(r) => r.bytes_stream(),
            Err(mut err) => {
                err = err_with_url(err, source);
                error!("Remote cache download request fail: {err:?}");

                if use_proxy && (err.is_connect() || retry == 1) {
                    reqwest = create_http_client(Duration::from_secs(30), None);
                    use_proxy = false;
                }

                continue;
            }
        };

        let mut download = 0;
        while let Some(bytes) = stream.next().await {
            let bytes = match bytes {
                Ok(it) => it,
                Err(mut err) => {
                    err = err_with_url(err, source);
                    error!("Remote cache download fail: {err:?}");
                    continue 'retry;
                }
            };
            download += bytes.len() as u64;

            if download <= progress {
                continue;
            }
            let write_size = (download - progress) as usize;
            let start = bytes.len() - write_size;
            let chunk = &bytes[start..];
            if let Err(err) = file.write_all(chunk).await {
                error!("Remote cache tempfile write fail: {}", err);
                return Err(RemoteMissError::Backend);
            }
            hasher.update(chunk);
            progress += write_size as u64;
            data.metrics.cache_received_size.inc_by(write_size as u64);
            tx.send_replace(CacheDownloadStatus::Progress(progress));
        }

        if progress == file_size {
            if let Err(err) = file.flush().await {
                error!("Remote cache tempfile flush fail: {}", err);
                return Err(RemoteMissError::Backend);
            }
            let hash = hasher.finish();
            let duration = download_time.elapsed();
            tx.send_replace(CacheDownloadStatus::Progress(progress));
            let _ = file.sync_all().await;
            drop(file);

            if hash.as_ref() != info.hash() {
                error!("Remote cache tempfile hash mismatch: expected: {:x?}, got: {:x?}", info.hash(), hash);
                return Err(RemoteMissError::NotFound);
            }

            if let Err(err) = data.cache_manager.import_cache(&info, &temp_path).await {
                error!("Remote cache import failed after hash verification: {}", err);
                return Err(RemoteMissError::Backend);
            }
            return Ok(duration);
        }

        if progress > file_size {
            error!("Remote cache tempfile size exceeded expected size: expected={}, got={}", file_size, progress);
            return Err(RemoteMissError::NotFound);
        }
    }

    Err(RemoteMissError::NotFound)
}

async fn serve_temp_file(
    response: axum::http::response::Builder,
    temp_path: Arc<TempPath>,
    file_size: u64,
    range: Option<RangeInclusive<u64>>,
) -> Response {
    let mut file = match File::open(temp_path.as_ref()).await {
        Ok(file) => file,
        Err(err) => {
            error!("Open verified cache tempfile failed: {}", err);
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };

    let (response, content_length) = if let Some(range) = range {
        let start = *range.start();
        let end = *range.end();
        if let Err(err) = file.seek(SeekFrom::Start(start)).await {
            error!("Seek verified cache tempfile failed: {}", err);
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let content_length = end - start + 1;
        let content_range = format!("bytes {start}-{end}/{file_size}");
        (
            response
                .header(ACCEPT_RANGES, "bytes")
                .header(CONTENT_RANGE, content_range)
                .status(StatusCode::PARTIAL_CONTENT),
            content_length,
        )
    } else {
        (response.header(ACCEPT_RANGES, "bytes"), file_size)
    };

    response
        .header(CONTENT_LENGTH, content_length)
        .body(Body::from_stream(stream! {
            let mut file = file;
            let mut read_off = 0;
            while read_off < content_length {
                let mut buffer = BytesMut::with_capacity(64 * 1024);
                match file.read_buf(&mut buffer).await {
                    Ok(0) => break,
                    Ok(size) => {
                        let remaining = content_length - read_off;
                        let emit_size = remaining.min(size as u64) as usize;
                        read_off += emit_size as u64;
                        yield Ok(buffer.split_to(emit_size).freeze());
                    }
                    Err(err) => {
                        yield Err(err);
                        break;
                    }
                }
            }
        }))
        .unwrap()
}

/// Helper function to add url to reqwest error
///
/// Some kind of reqwest error doesn't have url, so add it manually
fn err_with_url<T: IntoUrl>(error: reqwest::Error, url: T) -> reqwest::Error {
    if error.url().is_none()
        && let Ok(url) = url.into_url()
    {
        error.with_url(url)
    } else {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cache_manager::{CacheConfig, CacheManager},
        metrics::Metrics,
        rpc::RPCClient,
        util::create_http_client,
    };
    use http_body_util::BodyExt;
    use parking_lot::Mutex;
    use tempfile::TempPath;
    use tokio::{net::TcpListener, sync::mpsc};

    fn regular_file_count(path: &std::path::Path) -> usize {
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

    async fn source_server(body: &'static [u8]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let response = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.write_all(body).await;
            }
        });
        format!("http://{addr}/source")
    }

    #[tokio::test]
    async fn serve_temp_file_preserves_range_response() {
        let mut tempfile = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut tempfile, b"0123456789abcdef").unwrap();
        let temp_path = Arc::new(tempfile.into_temp_path());

        let response =
            serve_temp_file(Response::builder().header(CACHE_CONTROL, CACHE_HEADER).header(ETAG, "\"test\""), temp_path, 16, Some(4..=7))
                .await;

        let (parts, body) = response.into_parts();
        assert_eq!(parts.status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(parts.headers.get(ACCEPT_RANGES).unwrap(), "bytes");
        assert_eq!(parts.headers.get(CONTENT_LENGTH).unwrap(), "4");
        assert_eq!(parts.headers.get(CONTENT_RANGE).unwrap(), "bytes 4-7/16");
        let body = body.collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], b"4567");
    }

    #[tokio::test]
    #[ignore = "integration test: requires an installed rclone binary and starts a local rclone subprocess"]
    async fn remote_strict_download_imports_before_success_integration() {
        let remote_dir = tempfile::tempdir().unwrap();
        let config_dir = tempfile::tempdir().unwrap();
        let data_dir = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let temp_dir = tempfile::tempdir().unwrap();
        let config_path = config_dir.path().join("rclone.conf");
        std::fs::write(&config_path, "[local]\ntype = local\n").unwrap();

        let manager = Arc::new(
            crate::rclone_manager::RcloneManager::start(
                crate::rclone_manager::RcloneConfig::new(
                    std::path::PathBuf::from("rclone"),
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
        let metrics = Arc::new(Metrics::new());
        let cache_manager = CacheManager::new_rclone(
            CacheConfig::new(data_dir.path(), cache_dir.path(), temp_dir.path()),
            manager.clone(),
            metrics.clone(),
        )
        .await
        .unwrap();
        let (command_channel, _rx) = mpsc::channel(1);
        let state = Arc::new(AppState {
            reqwest: create_http_client(Duration::from_secs(30), None),
            rpc: Arc::new(RPCClient::new(1, "01234567890123456789", true, 0, None)),
            download_state: Mutex::new(Default::default()),
            cache_manager,
            command_channel,
            has_proxy: false,
            metrics,
        });

        let body = b"strict remote miss body";
        let hash = digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, body);
        let file_id = format!("{}-{}-jpg", const_hex::encode(hash.as_ref()), body.len());
        let info = CacheFileInfo::from_file_id(file_id).unwrap();
        let temp_path: Arc<TempPath> = Arc::new(state.cache_manager.create_temp_file().await);
        let tx = Arc::new(watch::channel(CacheDownloadStatus::Pending).0);

        let duration =
            download_verify_import_remote(state, vec![source_server(body).await], info.clone(), body.len() as u64, temp_path, tx)
                .await
                .unwrap();

        assert!(duration >= Duration::ZERO);
        assert!(remote_dir.path().join(info.cache_relative_path()).is_file());
        assert_eq!(regular_file_count(cache_dir.path()), 0);
        assert!(!data_dir.path().join("cache_state.dat").exists());

        manager.shutdown().await;
    }
}
