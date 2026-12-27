// SPDX-License-Identifier: Apache-2.0

//! HTTP/1.1 to HTTP/2 upgrade over TLS, with the client settings used by
//! `proxmox-backup-client` and QEMU.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use http_body_util::{BodyExt, Either, Empty, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper::header::{CONNECTION, HOST, UPGRADE};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use pbs_proxy::server::{self, Reply};
use pbs_proxy::session::{self, BACKUP_PROTOCOL, READER_PROTOCOL};
use pbs_proxy::tls::{Identity, fingerprint};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::{CryptoProvider, aws_lc_rs};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{ClientConfig, DigitallySignedStruct, Error, SignatureScheme};

const CHUNK: usize = 4 * 1024 * 1024;
/// Largest chunk the protocol allows, including the encrypted blob header.
const MAX_CHUNK: usize = 16 * 1024 * 1024 + 44;

struct Server {
    addr: SocketAddr,
    fingerprint: String,
    /// Receives one message per finished session: whether it ended cleanly.
    ended: mpsc::UnboundedReceiver<bool>,
    _dir: TempDir,
}

impl Server {
    async fn start() -> Result<Self> {
        let dir = TempDir::new()?;
        let identity = Identity::load_or_create(&dir.0)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (sender, ended) = mpsc::unbounded_channel();

        let service = service_fn(move |req| {
            let sender = sender.clone();
            async move { Ok::<_, Infallible>(upgrade(req, sender)) }
        });
        tokio::spawn(server::serve(listener, identity.acceptor()?, service));
        Ok(Self {
            addr,
            fingerprint: identity.fingerprint(),
            ended,
            _dir: dir,
        })
    }

    /// Opens a TLS connection that speaks HTTP/1.1.
    async fn connect(&self) -> Result<SendRequest<Empty<Bytes>>> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let verifier = Arc::new(Pinned(self.fingerprint.clone(), provider.clone()));
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();
        let tcp = TcpStream::connect(self.addr).await?;
        let tls = TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("pbs-proxy")?, tcp)
            .await?;
        let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
        tokio::spawn(connection.with_upgrades());
        Ok(sender)
    }

    /// Starts a session with the same HTTP/2 settings as the official client.
    async fn session(&self, protocol: &str) -> Result<h2::client::SendRequest<Bytes>> {
        let response = self
            .connect()
            .await?
            .send_request(upgrade_request(protocol))
            .await?;
        ensure!(response.status() == StatusCode::SWITCHING_PROTOCOLS);
        ensure!(response.headers()[UPGRADE] == protocol);

        let io = TokioIo::new(hyper::upgrade::on(response).await?);
        let (sender, connection) = h2::client::Builder::new()
            .initial_connection_window_size((1 << 31) - 2)
            .initial_window_size((1 << 31) - 2)
            .max_frame_size(4 * 1024 * 1024)
            .handshake(io)
            .await?;
        tokio::spawn(connection);
        Ok(sender.ready().await?)
    }
}

fn upgrade_request(protocol: &str) -> Request<Empty<Bytes>> {
    Request::get("/api2/json/backup?store=test")
        .header(HOST, "pbs-proxy")
        .header(CONNECTION, "upgrade")
        .header(UPGRADE, protocol)
        .body(Empty::new())
        .unwrap()
}

fn upgrade(req: Request<Incoming>, ended: mpsc::UnboundedSender<bool>) -> Reply {
    let protocol = match req.headers().get(UPGRADE) {
        Some(value) if value == READER_PROTOCOL => READER_PROTOCOL,
        _ => BACKUP_PROTOCOL,
    };
    match session::accept(req, protocol, 16, service_fn(echo)) {
        Ok((reply, session)) => {
            tokio::spawn(async move {
                let _ = ended.send(session.await.is_ok());
            });
            reply
        }
        Err(err) => {
            let mut reply = Response::new(Either::Left(Full::new(err.to_string().into())));
            *reply.status_mut() = StatusCode::BAD_REQUEST;
            reply
        }
    }
}

/// Returns the request body unchanged.
async fn echo(req: Request<Incoming>) -> Result<Reply, hyper::Error> {
    let body = req.into_body().collect().await?.to_bytes();
    Ok(Response::new(Either::Left(Full::new(body))))
}

/// Sends `data` in one stream and returns the echoed body.
async fn exchange(client: h2::client::SendRequest<Bytes>, data: Bytes) -> Result<Vec<u8>> {
    let request = Request::post("https://localhost/echo").body(())?;
    let (response, mut stream) = client.ready().await?.send_request(request, false)?;

    let mut rest = data;
    while !rest.is_empty() {
        stream.reserve_capacity(rest.len());
        let capacity = std::future::poll_fn(|cx| stream.poll_capacity(cx))
            .await
            .context("stream closed")??;
        stream.send_data(rest.split_to(capacity.min(rest.len())), false)?;
    }
    stream.send_data(Bytes::new(), true)?;

    let response = response.await?;
    ensure!(response.status() == StatusCode::OK);
    let mut body = response.into_body();
    let mut received = Vec::new();
    while let Some(data) = body.data().await {
        let data = data?;
        body.flow_control().release_capacity(data.len())?;
        received.extend_from_slice(&data);
    }
    Ok(received)
}

fn pattern(len: usize, seed: usize) -> Bytes {
    (0..len)
        .map(|i| ((i * 31 + i / 251 + seed) % 256) as u8)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_chunks_survive_both_directions() -> Result<()> {
    let server = Server::start().await?;
    for protocol in [BACKUP_PROTOCOL, READER_PROTOCOL] {
        let client = server.session(protocol).await?;
        let mut tasks = JoinSet::new();
        for seed in 0..16 {
            let client = client.clone();
            tasks.spawn(async move {
                let data = pattern(CHUNK, seed);
                Ok::<_, anyhow::Error>(exchange(client, data.clone()).await? == data)
            });
        }
        while let Some(equal) = tasks.join_next().await {
            ensure!(equal??, "data was changed");
        }
    }
    Ok(())
}

#[tokio::test]
async fn largest_chunk_and_empty_body() -> Result<()> {
    let server = Server::start().await?;
    let client = server.session(BACKUP_PROTOCOL).await?;
    for len in [MAX_CHUNK, 0, 1] {
        let data = pattern(len, 7);
        ensure!(exchange(client.clone(), data.clone()).await? == data);
    }
    Ok(())
}

#[tokio::test]
async fn unknown_protocol_is_refused() -> Result<()> {
    let server = Server::start().await?;
    let mut client = server.connect().await?;
    let response = client.send_request(upgrade_request("h2c")).await?;
    ensure!(response.status() == StatusCode::BAD_REQUEST);
    let text = response.into_body().collect().await?.to_bytes();
    ensure!(text.starts_with(b"missing or unexpected Upgrade header"));
    Ok(())
}

#[tokio::test]
async fn session_ends_when_the_client_disappears() -> Result<()> {
    let mut server = Server::start().await?;
    let client = server.session(BACKUP_PROTOCOL).await?;
    ensure!(exchange(client.clone(), pattern(10, 0)).await?.len() == 10);

    // Leaves an unfinished upload behind.
    let request = Request::post("https://localhost/echo").body(())?;
    let (response, stream) = client.ready().await?.send_request(request, false)?;
    drop((response, stream));

    let ended = tokio::time::timeout(Duration::from_secs(5), server.ended.recv()).await;
    ensure!(ended.context("session still running")?.is_some());
    Ok(())
}

#[test]
fn certificate_is_kept() -> Result<()> {
    let dir = TempDir::new()?;
    let first = Identity::load_or_create(&dir.0)?.fingerprint();
    ensure!(first.len() == 95 && first == Identity::load_or_create(&dir.0)?.fingerprint());
    std::fs::remove_file(dir.0.join("key.pem"))?;
    ensure!(Identity::load_or_create(&dir.0).is_err());
    Ok(())
}

/// Accepts only the certificate with the given fingerprint.
#[derive(Debug)]
struct Pinned(String, Arc<CryptoProvider>);

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        match fingerprint(cert) == self.0 {
            true => Ok(ServerCertVerified::assertion()),
            false => Err(Error::General("fingerprint mismatch".into())),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let algorithms = &self.1.signature_verification_algorithms;
        tokio_rustls::rustls::crypto::verify_tls12_signature(message, cert, dss, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let algorithms = &self.1.signature_verification_algorithms;
        tokio_rustls::rustls::crypto::verify_tls13_signature(message, cert, dss, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.1.signature_verification_algorithms.supported_schemes()
    }
}

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new() -> Result<Self> {
        use std::sync::atomic::{AtomicU32, Ordering};
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!(
            "pbs-proxy-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
