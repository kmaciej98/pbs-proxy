// SPDX-License-Identifier: Apache-2.0

//! TLS listener that serves HTTP/1.1 connections with upgrade support.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::channel::Channel;
use http_body_util::{Either, Full};
use hyper::body::Incoming;
use hyper::service::Service;
use hyper::{Request, Response};
use hyper_util::rt::{TokioIo, TokioTimer};
use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, warn};

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause after a failed `accept`, e.g. when out of file descriptors.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Complete, or sent bit by bit while a long task runs.
pub type Reply = Response<Either<Full<Bytes>, Channel<Bytes>>>;

/// Limits what clients can use up before they log in. Backup and restore sessions
/// do not count.
const MAX_CONNECTIONS: usize = 256;
/// Per connection, and the longest possible request header.
const MAX_BUFFER: usize = 16 * 1024;

/// Accepts connections until the returned future is dropped.
pub async fn serve<S>(listener: TcpListener, tls: TlsAcceptor, service: S)
where
    S: Service<Request<Incoming>, Response = Reply, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let permit = connections.clone().acquire_owned().await;
        let (tcp, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(err) => {
                warn!("accept failed: {err}");
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
        };
        let _ = tcp.set_nodelay(true);
        // Notices clients that vanished before they could be pinged.
        let _ = SockRef::from(&tcp).set_tcp_keepalive(
            &TcpKeepalive::new()
                .with_time(Duration::from_secs(60))
                .with_interval(Duration::from_secs(15))
                .with_retries(4),
        );
        let tls = tls.clone();
        let service = service.clone();

        tokio::spawn(async move {
            let _permit = permit;
            let stream = match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, tls.accept(tcp)).await {
                Ok(Ok(stream)) => stream,
                Ok(Err(err)) => return debug!(%peer, "TLS handshake failed: {err}"),
                Err(_) => return debug!(%peer, "TLS handshake timed out"),
            };
            let result = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .max_buf_size(MAX_BUFFER)
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades()
                .await;
            if let Err(err) = result {
                debug!(%peer, "HTTP connection ended: {err}");
            }
        });
    }
}
