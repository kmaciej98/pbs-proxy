// SPDX-License-Identifier: Apache-2.0

//! Backup and reader sessions: `101 Switching Protocols`, then HTTP/2 on the
//! same connection.

use std::error::Error as StdError;
use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{Either, Full};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HeaderValue, UPGRADE};
use hyper::service::Service;
use hyper::{Request, Response, StatusCode, Version};
use hyper_util::rt::{TokioExecutor, TokioTimer};

use crate::server::Reply;

pub const BACKUP_PROTOCOL: &str = "proxmox-backup-protocol-v1";
pub const READER_PROTOCOL: &str = "proxmox-backup-reader-protocol-v1";

/// Flow control window of one request: how much data a client can make us buffer
/// before we read it. The window of the connection has room for all requests.
/// Otherwise requests waiting for memory could block those that hold it.
const STREAM_WINDOW: u32 = 1024 * 1024;
/// Pings notice clients that vanished without closing the connection.
const PING_INTERVAL: Duration = Duration::from_secs(30);
const PING_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_FRAME_SIZE: u32 = 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum UpgradeError {
    #[error("missing or unexpected Upgrade header, expected '{0}'")]
    Protocol(&'static str),
    #[error("sessions must be started over HTTP/1.1")]
    HttpVersion,
}

/// Accepts an upgrade request.
///
/// Returns the `101` reply and a future that serves the HTTP/2 session until
/// the client disconnects. The caller must spawn the future and send the reply;
/// the session starts once the reply is on the wire.
pub fn accept<S>(
    req: Request<Incoming>,
    protocol: &'static str,
    max_streams: u32,
    service: S,
) -> Result<(Reply, impl Future<Output = hyper::Result<()>> + Send), UpgradeError>
where
    S: Service<Request<Incoming>, Response = Reply> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    if req.version() != Version::HTTP_11 {
        return Err(UpgradeError::HttpVersion);
    }
    if req.headers().get(UPGRADE).map(HeaderValue::as_bytes) != Some(protocol.as_bytes()) {
        return Err(UpgradeError::Protocol(protocol));
    }

    let mut reply = Response::new(Either::Left(Full::new(Bytes::new())));
    *reply.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let headers = reply.headers_mut();
    headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(UPGRADE, HeaderValue::from_static(protocol));

    let session = async move {
        let io = hyper::upgrade::on(req).await?;
        // `Upgraded` already implements hyper's IO traits. The peer speaks
        // HTTP/2 right away, starting with the connection preface.
        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .initial_stream_window_size(STREAM_WINDOW)
            .initial_connection_window_size(max_streams * STREAM_WINDOW)
            .max_concurrent_streams(max_streams)
            .max_frame_size(MAX_FRAME_SIZE)
            .timer(TokioTimer::new())
            .keep_alive_interval(PING_INTERVAL)
            .keep_alive_timeout(PING_TIMEOUT)
            .serve_connection(io, service)
            .await
    };
    Ok((reply, session))
}
