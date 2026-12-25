//! Stage 0 experiment: enough of the server side for
//! `proxmox-backup-client benchmark`, which uploads 4 MiB blocks through a
//! backup session. All data is discarded and logins are not checked.
//!
//! Usage: `h2_upgrade_server <listen address> <certificate directory>`

use std::convert::Infallible;
use std::path::Path;

use anyhow::{Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use pbs_proxy::server::{self, Reply};
use pbs_proxy::{session, tls};
use tokio::net::TcpListener;
use tracing::{info, warn};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_env_filter("debug").init();

    let mut args = std::env::args().skip(1);
    let listen = args.next().context("missing listen address")?;
    let dir = args.next().context("missing certificate directory")?;

    let identity = tls::Identity::load_or_create(Path::new(&dir))?;
    println!("fingerprint {}", identity.fingerprint());
    let listener = TcpListener::bind(&listen).await?;
    server::serve(listener, identity.acceptor()?, service_fn(api)).await;
    Ok(())
}

async fn api(req: Request<Incoming>) -> Result<Reply, Infallible> {
    let path = req.uri().path().trim_start_matches('/').to_string();
    info!("{} /{path}", req.method());

    let protocol = match path.as_str() {
        "api2/json/backup" => session::BACKUP_PROTOCOL,
        "api2/json/reader" => session::READER_PROTOCOL,
        _ => return Ok(reply(StatusCode::NOT_FOUND, "not found")),
    };
    Ok(
        match session::accept(req, protocol, service_fn(speedtest)) {
            Ok((response, session)) => {
                tokio::spawn(async move {
                    match session.await {
                        Ok(()) => info!("session closed"),
                        Err(err) => warn!("session failed: {err}"),
                    }
                });
                response
            }
            Err(err) => reply(StatusCode::BAD_REQUEST, &err.to_string()),
        },
    )
}

async fn speedtest(req: Request<Incoming>) -> Result<Reply, hyper::Error> {
    if req.method() != Method::POST || req.uri().path() != "/speedtest" {
        return Ok(reply(StatusCode::NOT_FOUND, "not found"));
    }
    let mut body = req.into_body();
    let mut size = 0;
    while let Some(frame) = body.frame().await {
        size += frame?.data_ref().map_or(0, Bytes::len);
    }
    info!("received {size} bytes");
    Ok(reply(StatusCode::OK, r#"{"data":null}"#))
}

fn reply(status: StatusCode, text: &str) -> Reply {
    let mut reply = Response::new(Full::new(Bytes::copy_from_slice(text.as_bytes())));
    *reply.status_mut() = status;
    reply
}
