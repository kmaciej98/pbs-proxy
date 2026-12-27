// SPDX-License-Identifier: Apache-2.0

//! Requests that the official client never sends: mistakes, attacks and lost
//! connections. Needs `compose.test.yaml`, see `scripts/test.sh`.

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use common::{KEYS, Link, SERVERS};
use http_body_util::{BodyExt, Full};
use hyper::header::{AUTHORIZATION, CONNECTION, CONTENT_TYPE, HOST, UPGRADE};
use hyper::service::service_fn;
use hyper::{Request, StatusCode};
use hyper_util::rt::TokioIo;
use pbs_proxy::api::App;
use pbs_proxy::auth::{Auth, LOCAL_HEADER};
use pbs_proxy::config::Config;
use pbs_proxy::format::{FIXED_CHUNK_SIZE, sha256};
use pbs_proxy::server;
use pbs_proxy::session::{BACKUP_PROTOCOL, READER_PROTOCOL};
use pbs_proxy::tls::Identity;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::rustls::pki_types::ServerName;

const TOKEN: &str = "PBSAPIToken=backup@pbs!test:secret";
const SIZE: u64 = FIXED_CHUNK_SIZE + 512;

struct Proxy {
    address: SocketAddr,
    tls: Arc<ClientConfig>,
    link: Link,
    data: TempDir,
}

type Answer = (StatusCode, Vec<u8>);

impl Proxy {
    async fn start(port: u16) -> Result<Self> {
        let link = Link::new(port, SERVERS[0]).await?;
        let host_key = common::host_key("host_key.pub")?.to_openssh()?;
        let data = TempDir::new()?;
        let env = [
            ("DATA_DIR", data.path().display().to_string()),
            ("REQUIRE_ENCRYPTION", "false".into()),
            ("LOGIN__USER", "backup@pbs!test".into()),
            ("LOGIN__PASSWORD", "secret".into()),
            ("SFTP__HOST", "toxiproxy".into()),
            ("SFTP__PORT", link.port.to_string()),
            ("SFTP__USER", "proxytest".into()),
            ("SFTP__KEY_FILE", format!("{KEYS}/client_key")),
            ("SFTP__HOST_KEY", host_key),
            ("SFTP__PATH", format!("protocol-{port}")),
        ];
        let env = env.map(|(name, value)| (format!("PBS_PROXY_{name}"), value));
        let config = Config::load("/nonexistent".as_ref(), env.into_iter())?;
        let auth = Auth::new(
            &config.login.user,
            config.login.password.as_str(),
            data.path(),
        )?;
        let app = App::new(&config, auth)?;
        let identity = Identity::load_or_create(data.path())?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let service = service_fn(move |req| app.clone().handle(req));
        tokio::spawn(server::serve(listener, identity.acceptor()?, service));
        Ok(Self {
            address,
            tls: Arc::new(identity.client_config()?),
            link,
            data,
        })
    }

    async fn request(
        &self,
        path: &str,
        headers: &[(&str, &str)],
    ) -> Result<hyper::Response<hyper::body::Incoming>> {
        self.request_with("GET", path, headers, "").await
    }

    async fn request_with(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: impl Into<Bytes>,
    ) -> Result<hyper::Response<hyper::body::Incoming>> {
        let tcp = TcpStream::connect(self.address).await?;
        let tls = TlsConnector::from(self.tls.clone())
            .connect(ServerName::try_from("pbs-proxy")?, tcp)
            .await?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
        tokio::spawn(connection.with_upgrades());
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(HOST, "pbs-proxy");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        Ok(sender
            .send_request(request.body(Full::new(body.into()))?)
            .await?)
    }

    async fn get(&self, path: &str) -> Result<Answer> {
        let reply = self
            .request(path, &[(AUTHORIZATION.as_str(), TOKEN)])
            .await?;
        let status = reply.status();
        Ok((status, reply.into_body().collect().await?.to_bytes().into()))
    }

    /// A request about the datastore. Returns the data or the error message.
    async fn admin(
        &self,
        method: &str,
        path: &str,
        content_type: &str,
        body: impl Into<Bytes>,
    ) -> Result<Result<Value, String>> {
        let headers = [
            (AUTHORIZATION.as_str(), TOKEN),
            (CONTENT_TYPE.as_str(), content_type),
        ];
        let path = format!("/api2/json/admin/datastore/backup/{path}");
        let reply = self.request_with(method, &path, &headers, body).await?;
        let status = reply.status();
        let body = reply.into_body().collect().await?.to_bytes();
        if status != StatusCode::OK {
            return Ok(Err(String::from_utf8_lossy(&body).into()));
        }
        Ok(Ok(serde_json::from_slice::<Value>(&body)?["data"].take()))
    }

    /// A complete backup of VM 100.
    async fn full_backup(&self, time: i64) -> Result<()> {
        let session = self.backup("100", time).await?;
        let close = session.disk().await?;
        session
            .ok("POST", &format!("fixed_close?{close}"), "")
            .await?;
        session.manifest(time, SIZE).await?;
        session.ok("POST", "finish", "").await?;
        Ok(())
    }

    async fn list(&self) -> Result<Vec<Value>> {
        let (status, body) = self
            .get("//api2/json/admin/datastore/backup/snapshots")
            .await?;
        ensure!(status == StatusCode::OK);
        let mut body: Value = serde_json::from_slice(&body)?;
        Ok(serde_json::from_value(body["data"].take())?)
    }

    /// Opens a session. The error holds the answer of the server.
    async fn session(&self, protocol: &str, query: &str) -> Result<Session, Answer> {
        let endpoint = match protocol {
            READER_PROTOCOL => "reader",
            _ => "backup",
        };
        let path = format!("/api2/json/{endpoint}?store=backup&{query}");
        let headers = [
            (AUTHORIZATION.as_str(), TOKEN),
            (CONNECTION.as_str(), "upgrade"),
            (UPGRADE.as_str(), protocol),
        ];
        let reply = self.request(&path, &headers).await.unwrap();
        if reply.status() != StatusCode::SWITCHING_PROTOCOLS {
            let status = reply.status();
            let body = reply.into_body().collect().await.unwrap().to_bytes();
            return Err((status, body.into()));
        }
        let io = TokioIo::new(hyper::upgrade::on(reply).await.unwrap());
        let (sender, connection) = h2::client::handshake(io).await.unwrap();
        let connection = tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(Session { sender, connection })
    }

    /// Starts a backup, waiting for an earlier one to be cleaned up.
    async fn backup(&self, id: &str, time: i64) -> Result<Session> {
        let mut answer = None;
        for _ in 0..50 {
            match self.session(BACKUP_PROTOCOL, &backup_query(id, time)).await {
                Ok(session) => return Ok(session),
                Err(err) => answer = Some(err),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (status, body) = answer.unwrap_or_default();
        anyhow::bail!("{status}: {}", String::from_utf8_lossy(&body))
    }
}

fn backup_query(id: &str, time: i64) -> String {
    format!("backup-type=vm&backup-id={id}&backup-time={time}")
}

struct Session {
    sender: h2::client::SendRequest<Bytes>,
    connection: tokio::task::JoinHandle<()>,
}

impl Drop for Session {
    /// Hangs up without a goodbye.
    fn drop(&mut self) {
        self.connection.abort();
    }
}

impl Session {
    async fn send(&self, method: &str, path: &str, body: impl Into<Bytes>) -> Result<Answer> {
        let request = Request::builder()
            .method(method)
            .uri(format!("https://localhost/{path}"))
            .body(())?;
        let mut sender = self.sender.clone().ready().await?;
        let (response, mut stream) = sender.send_request(request, false)?;
        stream.send_data(body.into(), true)?;
        let response = response.await?;
        let status = response.status();
        let mut body = response.into_body();
        let mut data = Vec::new();
        while let Some(part) = body.data().await {
            let part = part?;
            body.flow_control().release_capacity(part.len())?;
            data.extend_from_slice(&part);
        }
        Ok((status, data))
    }

    /// Uploads like the real clients, which stop at the first sign of trouble
    /// and then never see the reply.
    async fn upload(&self, path: &str, mut data: Bytes) -> Result<Answer> {
        let request = Request::builder()
            .method("POST")
            .uri(format!("https://localhost/{path}"))
            .body(())?;
        let mut sender = self.sender.clone().ready().await?;
        let (response, mut stream) = sender.send_request(request, false)?;
        while !data.is_empty() {
            stream.reserve_capacity(data.len());
            let capacity = std::future::poll_fn(|cx| stream.poll_capacity(cx)).await;
            let capacity = capacity.context("stream closed")??;
            let part = data.split_to(capacity.min(data.len()));
            stream.send_data(part, data.is_empty())?;
        }
        let response = response.await?;
        let status = response.status();
        let mut body = response.into_body();
        let message = body.data().await.context("no message")??;
        Ok((status, message.to_vec()))
    }

    async fn ok(&self, method: &str, path: &str, body: impl Into<Bytes>) -> Result<Value> {
        let (status, data) = self.send(method, path, body).await?;
        ensure!(
            status == StatusCode::OK,
            "{path}: {status} {}",
            String::from_utf8_lossy(&data)
        );
        Ok(serde_json::from_slice::<Value>(&data)?["data"].take())
    }

    /// Uploads a disk of `SIZE` bytes and returns the parameters to close it.
    async fn disk(&self) -> Result<String> {
        let wid = self
            .ok(
                "POST",
                &format!("fixed_index?archive-name=disk.img.fidx&size={SIZE}"),
                "",
            )
            .await?;
        let mut digests = Vec::new();
        for content in contents() {
            let blob = blob(&content);
            let digest = sha256(&content);
            self.ok(
                "POST",
                &chunk_path(&wid, digest, content.len(), &blob),
                blob,
            )
            .await?;
            digests.push(digest);
        }
        let append = json!({
            "wid": wid,
            "digest-list": digests.iter().map(hex::encode).collect::<Vec<_>>(),
            "offset-list": [0, FIXED_CHUNK_SIZE],
        });
        self.ok("PUT", "fixed_index", append.to_string()).await?;
        let csum = hex::encode(sha256(&digests.concat()));
        Ok(format!("wid={wid}&chunk-count=2&size={SIZE}&csum={csum}"))
    }

    async fn manifest(&self, time: i64, size: u64) -> Result<Value> {
        let digests = contents().map(|content| sha256(&content));
        let checksum = hex::encode(sha256(&digests.concat()));
        self.manifest_with(time, size, &checksum).await
    }

    async fn manifest_with(&self, time: i64, size: u64, checksum: &str) -> Result<Value> {
        let manifest = json!({
            "backup-type": "vm",
            "backup-id": "100",
            "backup-time": time,
            "files": [{
                "filename": "disk.img.fidx",
                "size": size,
                "csum": checksum,
            }],
        });
        let blob = blob(manifest.to_string().as_bytes());
        let path = format!("blob?file-name=index.json.blob&encoded-size={}", blob.len());
        self.ok("POST", &path, blob).await
    }
}

fn contents() -> [Vec<u8>; 2] {
    [vec![1; FIXED_CHUNK_SIZE as usize], vec![2; 512]]
}

fn blob(content: &[u8]) -> Vec<u8> {
    let magic = [66, 171, 56, 7, 190, 131, 112, 161];
    let crc = crc32fast::hash(content).to_le_bytes();
    [&magic[..], &crc, content].concat()
}

fn chunk_path(wid: &Value, digest: [u8; 32], size: usize, blob: &[u8]) -> String {
    let digest = hex::encode(digest);
    let encoded = blob.len();
    format!("fixed_chunk?wid={wid}&digest={digest}&size={size}&encoded-size={encoded}")
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn login_is_required() -> Result<()> {
    let proxy = Proxy::start(24000).await?;
    let wrong = format!("{TOKEN}x");
    for headers in [&[][..], &[(AUTHORIZATION.as_str(), &wrong[..])]] {
        for path in [
            "/api2/json/version",
            "/api2/json/backup?store=backup",
            "/nonsense",
        ] {
            let reply = proxy.request(path, headers).await?;
            ensure!(reply.status() == StatusCode::UNAUTHORIZED, "{path}");
        }
    }
    let (status, _) = proxy.get("/api2/json/version").await?;
    ensure!(status == StatusCode::OK);
    let (status, _) = proxy.get("/api2/json/admin/datastore/other/status").await?;
    ensure!(status == StatusCode::NOT_FOUND);
    Ok(())
}

/// The account of Proxmox VE is not enough, it takes the data directory.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn jobs_are_for_local_commands() -> Result<()> {
    let proxy = Proxy::start(24070).await?;
    proxy.full_backup(1).await?;
    let auth = Auth::new("backup@pbs!test", "secret", proxy.data.path())?;
    let local = auth.local_token();
    for (headers, path, expected) in [
        ((AUTHORIZATION.as_str(), TOKEN), "/jobs/gc?delete=true", 401),
        ((LOCAL_HEADER, "0:00"), "/jobs/gc", 401),
        ((LOCAL_HEADER, local.as_str()), "/jobs/other", 404),
        ((LOCAL_HEADER, local.as_str()), "/jobs/gc?delete=maybe", 400),
        (
            (LOCAL_HEADER, local.as_str()),
            "/jobs/check?read-data=true",
            200,
        ),
        ((LOCAL_HEADER, local.as_str()), "/jobs/gc?delete=true", 200),
        ((LOCAL_HEADER, local.as_str()), "/jobs/reindex", 200),
    ] {
        let reply = proxy.request_with("POST", path, &[headers], "").await?;
        ensure!(
            reply.status().as_u16() == expected,
            "{path}: {}",
            reply.status()
        );
        let body = reply.into_body().collect().await?.to_bytes();
        let text = String::from_utf8_lossy(&body);
        println!("{path}: {text}");
        if expected == 200 {
            ensure!(
                !text.contains("problem") && text.ends_with("\"done\"\n"),
                "{text}"
            );
        }
    }
    // The local token is good for nothing else.
    let headers = [(LOCAL_HEADER, local.as_str())];
    let reply = proxy
        .request("/api2/json/admin/datastore", &headers)
        .await?;
    ensure!(reply.status() == StatusCode::UNAUTHORIZED);
    ensure!(proxy.list().await?.len() == 1);
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn mistakes_end_the_backup() -> Result<()> {
    let proxy = Proxy::start(24010).await?;
    let good = blob(&contents()[1]);
    let digest = sha256(&contents()[1]);
    let one = json!(1);
    let wrong_digest = chunk_path(&one, [0; 32], 512, &good);
    let wrong_size = chunk_path(&one, digest, 511, &good);
    let wrong_length = chunk_path(&one, digest, 512, &good[1..]);
    let wrong_writer = chunk_path(&json!(9), digest, 512, &good);
    let unknown = json!({"wid": 1, "digest-list": ["00".repeat(32)], "offset-list": [0]});
    let empty = "00".repeat(32);
    let cases: [(&str, &str, Vec<u8>); 9] = [
        ("POST", &wrong_digest, good.clone()),
        ("POST", &wrong_size, good.clone()),
        ("POST", &wrong_length, good.clone()),
        ("POST", &wrong_writer, good.clone()),
        ("PUT", "fixed_index", unknown.to_string().into()),
        (
            "POST",
            &format!("fixed_close?wid=1&chunk-count=0&size=0&csum={empty}"),
            vec![],
        ),
        ("POST", "blob?file-name=..%2Fx.blob&encoded-size=1", vec![0]),
        ("POST", "blob?file-name=x.blob&encoded-size=20", vec![0; 20]),
        ("POST", "finish", vec![]),
    ];
    for (time, (method, path, body)) in (1..).zip(cases) {
        let session = proxy.backup("100", time).await?;
        session
            .ok(
                "POST",
                &format!("fixed_index?archive-name=disk.img.fidx&size={SIZE}"),
                "",
            )
            .await?;
        let (status, message) = session.send(method, path, body).await?;
        let message = String::from_utf8_lossy(&message).to_string();
        println!("{path}: {message}");
        ensure!(status == StatusCode::BAD_REQUEST, "{path}: {status}");
        // Nothing works any more, whatever the client tries.
        let (status, again) = session.send("GET", "previous_backup_time", "").await?;
        ensure!(status == StatusCode::BAD_REQUEST);
        ensure!(String::from_utf8_lossy(&again) == message);
        ensure!(proxy.list().await?.is_empty());
    }
    Ok(())
}

/// Large uploads get the reason as well, not just a closed stream.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn failed_uploads_get_the_reason() -> Result<()> {
    let proxy = Proxy::start(24040).await?;
    let session = proxy.backup("100", 1).await?;
    let data = vec![7; 3 * 1024 * 1024];
    let path = chunk_path(&json!(9), [1; 32], data.len(), &data);
    let uploads = (0..8).map(|_| session.upload(&path, data.clone().into()));
    for answer in futures_util::future::join_all(uploads).await {
        let (status, message) = answer?;
        ensure!(status == StatusCode::BAD_REQUEST);
        ensure!(message == b"no such writer 9");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn incomplete_backups_cannot_be_finished() -> Result<()> {
    let proxy = Proxy::start(24020).await?;

    let session = proxy.backup("100", 1).await?;
    let close = session.disk().await?;
    session
        .ok("POST", &format!("fixed_close?{close}"), "")
        .await?;
    let (status, _) = session.send("POST", "finish", "").await?;
    ensure!(status == StatusCode::BAD_REQUEST, "no manifest");
    drop(session);

    let session = proxy.backup("100", 2).await?;
    session.disk().await?;
    session.manifest(2, SIZE).await?;
    let (status, _) = session.send("POST", "finish", "").await?;
    ensure!(status == StatusCode::BAD_REQUEST, "disk not closed");
    drop(session);

    let session = proxy.backup("100", 3).await?;
    let close = session.disk().await?;
    session
        .ok("POST", &format!("fixed_close?{close}"), "")
        .await?;
    session.manifest(3, SIZE - 1).await?;
    let (status, _) = session.send("POST", "finish", "").await?;
    ensure!(status == StatusCode::BAD_REQUEST, "wrong manifest");
    drop(session);

    ensure!(proxy.list().await?.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn sessions_are_kept_apart() -> Result<()> {
    let proxy = Proxy::start(24030).await?;
    let session = proxy.backup("100", 5).await?;
    let busy = proxy
        .session(BACKUP_PROTOCOL, &backup_query("100", 6))
        .await;
    ensure!(busy.is_err(), "two backups of one machine");
    let other = proxy
        .session(BACKUP_PROTOCOL, &backup_query("101", 6))
        .await;
    ensure!(other.is_ok(), "another machine");

    let close = session.disk().await?;
    session
        .ok("POST", &format!("fixed_close?{close}"), "")
        .await?;
    session.manifest(5, SIZE).await?;
    ensure!(proxy.list().await?.is_empty(), "not finished yet");
    session.ok("POST", "finish", "").await?;
    let list = proxy.list().await?;
    ensure!(list.len() == 1 && list[0]["backup-time"] == 5, "{list:?}");
    ensure!(session.send("POST", "finish", "").await?.0 != StatusCode::OK);
    drop(session);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let old = proxy
        .session(BACKUP_PROTOCOL, &backup_query("100", 5))
        .await;
    let (_, message) = old.err().expect("same time twice");
    let message = String::from_utf8_lossy(&message).to_string();
    ensure!(message.contains("not older"), "{message}");

    // Restore sessions need an existing backup and stay inside it.
    let missing = proxy
        .session(READER_PROTOCOL, &backup_query("100", 4))
        .await;
    ensure!(missing.is_err());
    let Ok(reader) = proxy
        .session(READER_PROTOCOL, &backup_query("100", 5))
        .await
    else {
        anyhow::bail!("no restore session");
    };
    let chunk = format!("chunk?digest={}", hex::encode(sha256(&contents()[1])));
    for name in ["../5/x.blob", "../../../.proxy/lock", "owner"] {
        let name = name.replace('/', "%2F");
        let path = format!("download?file-name={name}");
        ensure!(reader.send("GET", &path, "").await?.0 == StatusCode::BAD_REQUEST);
    }
    let (status, _) = reader
        .send("GET", "download?file-name=disk.img.fidx", "")
        .await?;
    ensure!(status == StatusCode::OK);
    let (status, data) = reader.send("GET", &chunk, "").await?;
    ensure!(status == StatusCode::OK && data == blob(&contents()[1]));
    Ok(())
}

/// Notes, protection, log, deleting and retention, in the forms in which Proxmox
/// VE and the official client send them.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn finished_backups_can_be_managed() -> Result<()> {
    const FORM: &str = "application/x-www-form-urlencoded";
    const JSON: &str = "application/json";
    let proxy = Proxy::start(24050).await?;
    for time in 1..=5 {
        proxy.full_backup(time).await?;
    }
    let query = |time| backup_query("100", time);
    let get = async |what: &str| {
        let path = format!("{what}?{}", query(1));
        proxy.admin("GET", &path, FORM, "").await
    };

    // The client puts everything in the address, Proxmox VE in the body.
    ensure!(get("notes").await? == Ok("".into()));
    let path = format!("notes?{}&notes=one%0Atwo", query(1));
    ensure!(proxy.admin("PUT", &path, FORM, "").await? == Ok(Value::Null));
    ensure!(get("notes").await? == Ok("one\ntwo".into()));
    ensure!(proxy.list().await?[0]["comment"] == "one");
    ensure!(get("protected").await? == Ok(false.into()));
    let protect = async |value: &str| {
        let body = format!("{}&protected={value}", query(1));
        proxy.admin("PUT", "protected", FORM, body).await
    };
    ensure!(protect("1").await? == Ok(Value::Null));
    ensure!(get("protected").await? == Ok(true.into()));
    ensure!(proxy.list().await?[0]["protected"] == true);
    ensure!(protect("maybe").await?.is_err());
    let missing = proxy.admin("PUT", "protected", FORM, query(1)).await?;
    ensure!(missing.is_err());

    let path = format!("upload-backup-log?{}", query(1));
    let upload = async |body: Vec<u8>| {
        let kind = "application/octet-stream";
        proxy.admin("POST", &path, kind, body).await
    };
    ensure!(upload(b"no blob".to_vec()).await?.is_err());
    ensure!(upload(blob(b"log")).await? == Ok(Value::Null));
    ensure!(upload(blob(b"log")).await?.is_err());
    let files = get("files").await?.unwrap_or_default();
    let last = files.as_array().and_then(|files| files.last()).cloned();
    ensure!(last == Some(json!({"filename": "client.log.blob"})));
    let Ok(reader) = proxy.session(READER_PROTOCOL, &query(1)).await else {
        anyhow::bail!("no restore session");
    };
    let (_, log) = reader
        .send("GET", "download?file-name=client.log.blob", "")
        .await?;
    ensure!(log == blob(b"log"));

    // Deleting: protected, being restored, missing, and possible.
    let delete = async |time| {
        let path = format!("snapshots?{}", query(time));
        proxy.admin("DELETE", &path, FORM, "").await
    };
    let message = delete(1).await?.unwrap_err();
    ensure!(message.contains("is protected"), "{message}");
    let Ok(reader) = proxy.session(READER_PROTOCOL, &query(2)).await else {
        anyhow::bail!("no restore session");
    };
    let message = delete(2).await?.unwrap_err();
    ensure!(message.contains("is in use"), "{message}");
    ensure!(delete(9).await?.is_err());
    ensure!(delete(3).await? == Ok(Value::Null));
    ensure!(proxy.list().await?.len() == 4);

    let prune = async |rules: Value| {
        let mut body = json!({"backup-type": "vm", "backup-id": "100"});
        for (name, value) in rules.as_object().into_iter().flatten() {
            body[name] = value.clone();
        }
        let result = proxy.admin("POST", "prune", JSON, body.to_string()).await?;
        Ok::<_, anyhow::Error>(result.map(|list| {
            let items = list.as_array().cloned().unwrap_or_default();
            let item = |item: &Value| (item["backup-time"].as_i64(), item["keep"] == true);
            items.iter().map(item).collect::<Vec<_>>()
        }))
    };
    let keep = |result: [bool; 4]| {
        let times = [1, 2, 4, 5].map(Some);
        Ok::<_, String>(times.into_iter().zip(result).collect::<Vec<_>>())
    };
    ensure!(prune(json!({})).await? == keep([true; 4]));
    ensure!(prune(json!({"keep-sometimes": 1})).await?.is_err());
    // One is protected and two is being restored.
    let last = json!({"keep-last": 1, "dry-run": true});
    ensure!(prune(last).await? == keep([true, true, false, true]));
    ensure!(proxy.list().await?.len() == 4);
    ensure!(prune(json!({"keep-last": 1})).await? == keep([true, true, false, true]));
    ensure!(proxy.list().await?.len() == 3);
    drop(reader);
    tokio::time::sleep(Duration::from_millis(300)).await;
    ensure!(prune(json!({"keep-last": 1})).await?.is_ok());
    let list = proxy.list().await?;
    let times: Vec<_> = list.iter().map(|item| &item["backup-time"]).collect();
    ensure!(times == [1, 5], "{times:?}");

    // Another datastore, namespaces and unknown calls.
    for path in ["snapshots?ns=x&", "gc?", "nonsense?"] {
        let path = format!("{path}{}", query(1));
        ensure!(proxy.admin("DELETE", &path, FORM, "").await?.is_err());
    }
    Ok(())
}

/// Does what QEMU does. The official client never sends only the changed chunks
/// of an image.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn images_continue_the_previous_backup() -> Result<()> {
    let proxy = Proxy::start(24060).await?;
    let session = proxy.backup("100", 1).await?;
    ensure!(session.ok("GET", "previous_backup_time", "").await? == Value::Null);
    let manifest = "previous?archive-name=index.json.blob";
    ensure!(session.send("GET", manifest, "").await?.0 != StatusCode::OK);
    drop(session);
    proxy.full_backup(1).await?;

    let old = contents().map(|content| sha256(&content));
    let old_checksum = hex::encode(sha256(&old.concat()));
    let create = |size: u64, checksum: &str| {
        format!("fixed_index?archive-name=disk.img.fidx&size={size}&reuse-csum={checksum}")
    };

    // Another disk than the client remembers, and other sizes.
    let zero = "00".repeat(32);
    for (time, path) in [
        (2, create(SIZE, &zero)),
        (3, create(SIZE + 512, &old_checksum)),
        (4, create(SIZE + FIXED_CHUNK_SIZE, &old_checksum)),
        (
            5,
            create(SIZE, &old_checksum).replace("disk.img", "other.img"),
        ),
    ] {
        let session = proxy.backup("100", time).await?;
        let (status, _) = session.send("POST", &path, "").await?;
        ensure!(status == StatusCode::BAD_REQUEST, "{path}: {status}");
    }

    // The first chunk was written to, the short one at the end was not.
    let session = proxy.backup("100", 6).await?;
    ensure!(session.ok("GET", "previous_backup_time", "").await? == 1);
    let (status, _) = session.send("GET", manifest, "").await?;
    ensure!(status == StatusCode::OK);
    let index = "previous?archive-name=disk.img.fidx";
    let (status, raw) = session.send("GET", index, "").await?;
    ensure!(status == StatusCode::OK && raw[4096..] == old.concat());
    let message = proxy
        .admin(
            "DELETE",
            &format!("snapshots?{}", backup_query("100", 1)),
            "",
            "",
        )
        .await?
        .unwrap_err();
    ensure!(message.contains("is in use"), "{message}");

    let wid = session.ok("POST", &create(SIZE, &old_checksum), "").await?;
    let content = vec![3; FIXED_CHUNK_SIZE as usize];
    let digest = sha256(&content);
    let chunk = blob(&content);
    let path = chunk_path(&wid, digest, content.len(), &chunk);
    session.ok("POST", &path, chunk).await?;
    let append = json!({
        "wid": wid, "digest-list": [hex::encode(digest)], "offset-list": [0]
    });
    session.ok("PUT", "fixed_index", append.to_string()).await?;
    let checksum = hex::encode(sha256(&[digest, old[1]].concat()));
    let close = format!("fixed_close?wid={wid}&chunk-count=1&size={FIXED_CHUNK_SIZE}");
    session
        .ok("POST", &format!("{close}&csum={checksum}"), "")
        .await?;
    session.manifest_with(6, SIZE, &checksum).await?;
    session.ok("POST", "finish", "").await?;

    // Retention may remove the previous backup while the session is still open.
    let delete = format!("snapshots?{}", backup_query("100", 1));
    ensure!(proxy.admin("DELETE", &delete, "", "").await? == Ok(Value::Null));
    let Ok(reader) = proxy
        .session(READER_PROTOCOL, &backup_query("100", 6))
        .await
    else {
        anyhow::bail!("no restore session");
    };
    let (_, raw) = reader
        .send("GET", "download?file-name=disk.img.fidx", "")
        .await?;
    ensure!(raw[4096..] == [digest, old[1]].concat());
    ensure!(raw[64..72] == SIZE.to_le_bytes());
    drop(session);

    // Nothing changed at all.
    let session = proxy.backup("100", 7).await?;
    let wid = session.ok("POST", &create(SIZE, &checksum), "").await?;
    let close = format!("fixed_close?wid={wid}&chunk-count=0&size=0&csum={checksum}");
    session.ok("POST", &close, "").await?;
    session.manifest_with(7, SIZE, &checksum).await?;
    session.ok("POST", "finish", "").await?;
    drop(session);

    // An index with another size or content: the client must not even see the
    // manifest. It then makes a full backup.
    let link = Link::new(24061, SERVERS[0]).await?;
    let client = pbs_proxy::sftp::Client::connect(&link.config()?).await?;
    let path = "protocol-24060/vm/100/1970-01-01T00:00:07Z/disk.img.fidx";
    let mut other_size = client.get(path, 10_000).await?;
    other_size[64] ^= 1;
    client.write(path, &other_size).await?;
    let session = proxy.backup("100", 8).await?;
    let (status, message) = session.send("GET", manifest, "").await?;
    let message = String::from_utf8_lossy(&message).to_string();
    ensure!(
        status != StatusCode::OK && message.contains("differs from the manifest"),
        "{message}"
    );
    drop(session);
    client.write(path, b"damaged").await?;
    let session = proxy.backup("100", 8).await?;
    let (status, message) = session.send("GET", manifest, "").await?;
    let message = String::from_utf8_lossy(&message).to_string();
    ensure!(
        status != StatusCode::OK && message.contains("damaged"),
        "{message}"
    );
    // A full backup still works.
    let close = session.disk().await?;
    session
        .ok("POST", &format!("fixed_close?{close}"), "")
        .await?;
    session.manifest(8, SIZE).await?;
    session.ok("POST", "finish", "").await?;
    drop(session);

    // The previous backup can be deleted once the running one has failed.
    let session = proxy.backup("100", 9).await?;
    let delete = format!("snapshots?{}", backup_query("100", 8));
    ensure!(proxy.admin("DELETE", &delete, "", "").await?.is_err());
    drop(session);
    drop(proxy.backup("100", 9).await?);
    tokio::time::sleep(Duration::from_millis(300)).await;
    ensure!(proxy.admin("DELETE", &delete, "", "").await? == Ok(Value::Null));

    // An outage must not turn into a full backup.
    let session = proxy.backup("100", 9).await?;
    proxy.link.cut().await?;
    let (status, _) = session.send("GET", manifest, "").await?;
    ensure!(status != StatusCode::OK);
    let path = format!("fixed_index?archive-name=disk.img.fidx&size={SIZE}");
    let (status, _) = session.send("POST", &path, "").await?;
    ensure!(status == StatusCode::BAD_REQUEST);
    Ok(())
}
