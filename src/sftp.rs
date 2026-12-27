// SPDX-License-Identifier: Apache-2.0

//! SFTP client in which no operation can wait forever.
//!
//! Dropped packets do not close a TCP connection, so a dead server looks like
//! silence. Every operation therefore has its own deadline. Once one is missed,
//! the state of the connection is unknown: the socket is shut down, everything
//! else waiting on it fails right away, and the caller has to reconnect.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::future::Future;
use std::net::Shutdown;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt, stream};
use russh::ChannelMsg;
use russh::client::{self, AuthResult, Handle, KeyboardInteractiveAuthResponse, Prompt};
use russh::kex;
use russh::keys::{
    Algorithm, HashAlg, PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate,
    load_secret_key,
};
use russh::{MethodKind, MethodSet};
use russh_sftp::client::RawSftpSession;
use russh_sftp::client::error::Error as SftpError;
use russh_sftp::extensions;
use russh_sftp::protocol::{FileAttributes, OpenFlags, SftpHandle, StatusCode};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tracing::{debug, warn};

use crate::password::Password;

/// Payload of one read or write request. SFTP v3 servers must accept packets of
/// 34000 bytes, so this works everywhere.
const BLOCK_SIZE: usize = 32 * 1024;
/// Requests in flight per transfer.
const PIPELINE: usize = 32;
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// Key exchanges, best first. The later ones are for older servers and still
/// considered secure. SHA-1 variants are left out, and so is DH group exchange,
/// which fails with some servers that support the fixed groups just as well.
const KEY_EXCHANGES: &[kex::Name] = &[
    kex::MLKEM768X25519_SHA256,
    kex::CURVE25519,
    kex::CURVE25519_PRE_RFC_8731,
    kex::ECDH_SHA2_NISTP256,
    kex::ECDH_SHA2_NISTP384,
    kex::ECDH_SHA2_NISTP521,
    kex::DH_G16_SHA512,
    kex::DH_G14_SHA256,
    // Not algorithms: signature types for RSA keys, and the Terrapin fix.
    kex::EXTENSION_SUPPORT_AS_CLIENT,
    kex::EXTENSION_OPENSSH_STRICT_KEX_AS_CLIENT,
];

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub user: String,
    /// The server may want a key, a password or both.
    pub key_file: Option<PathBuf>,
    pub password: Option<Password>,
    /// Accepted host keys. Any other key is refused.
    pub host_keys: Vec<PublicKey>,
    /// Limit for the whole connection setup, including login.
    pub connect_timeout: Duration,
    /// Limit for a single SFTP request.
    pub request_timeout: Duration,
    /// Ignore server extensions and use plain SFTP v3 only.
    pub plain: bool,
}

/// Print these with their source, e.g. as `{:#}` of an `anyhow::Error`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("SFTP {op}: no response within {limit:?}")]
    Timeout { op: &'static str, limit: Duration },
    #[error("SFTP connection failed")]
    Connect(#[from] std::io::Error),
    #[error("SSH connection failed")]
    Ssh(#[from] russh::Error),
    #[error("cannot load the SSH key")]
    Key(#[from] russh::keys::Error),
    #[error("no SSH host key configured")]
    NoHostKey,
    #[error("the SFTP server presented an unexpected host key")]
    HostKey,
    #[error("the SFTP server refused the login: {reason}")]
    Login { reason: String },
    #[error("the SSH server does not offer SFTP")]
    NoSftp,
    #[error("SFTP {op}: connection lost")]
    Disconnected { op: &'static str },
    #[error("SFTP {op} failed")]
    Request { op: &'static str, source: SftpError },
    #[error("{path}: expected {expected} bytes, the server has {actual}")]
    Size {
        path: String,
        expected: u64,
        actual: u64,
    },
    #[error("no space left on the SFTP server")]
    Full,
    #[error("{path}: {size} bytes exceed the limit of {limit}")]
    TooLarge { path: String, size: u64, limit: u64 },
}

impl Error {
    /// The connection broke while in use. Trying again on a new one may help.
    pub fn is_disconnected(&self) -> bool {
        matches!(self, Error::Disconnected { .. })
    }

    /// The server cannot be used, rather than refusing a single request.
    pub fn is_outage(&self) -> bool {
        !matches!(
            self,
            Error::Request { .. } | Error::Size { .. } | Error::TooLarge { .. } | Error::Full
        )
    }

    pub fn is_not_found(&self) -> bool {
        matches!(
            self,
            Error::Request { source: SftpError::Status(status), .. }
                if status.status_code == StatusCode::NoSuchFile
        )
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Optional server features, detected after connecting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Features {
    pub posix_rename: bool,
    pub fsync: bool,
    pub statvfs: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Space {
    pub total: u64,
    pub available: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    /// False for directories and anything unusual, such as links.
    pub is_file: bool,
    pub size: u64,
    /// Time of the last change in seconds since 1970, if the server tells.
    pub modified: Option<u32>,
}

pub struct Client {
    sftp: RawSftpSession,
    ssh: Handle<HostKeyCheck>,
    socket: SocketGuard,
    features: Features,
    request_timeout: Duration,
}

impl Client {
    /// Connects, checks the host key, logs in and starts SFTP.
    pub async fn connect(config: &Config) -> Result<Self> {
        let limit = config.connect_timeout;
        // Dropping the unfinished future also drops its `SocketGuard`, which
        // stops the SSH task running in the background.
        timeout(limit, Self::connect_inner(config))
            .await
            .unwrap_or(Err(Error::Timeout {
                op: "connect",
                limit,
            }))
    }

    async fn connect_inner(config: &Config) -> Result<Self> {
        if config.host_keys.is_empty() {
            return Err(Error::NoHostKey);
        }
        let key = match &config.key_file {
            Some(path) => Some(load_secret_key(path, None)?),
            None => None,
        };

        let tcp = TcpStream::connect((config.host.as_str(), config.port)).await?;
        tcp.set_nodelay(true)?;
        let socket = SocketGuard::new(&tcp)?;

        let mut ssh_config = client::Config::default();
        ssh_config.keepalive_interval = Some(KEEPALIVE_INTERVAL);
        ssh_config.preferred.key = host_key_algorithms(&config.host_keys);
        ssh_config.preferred.kex = Cow::Borrowed(KEY_EXCHANGES);

        let refused = Arc::new(AtomicBool::new(false));
        let check = HostKeyCheck {
            accepted: config.host_keys.clone(),
            refused: refused.clone(),
        };
        let mut ssh = client::connect_stream(Arc::new(ssh_config), tcp, check)
            .await
            .map_err(|err| match refused.load(Ordering::SeqCst) {
                true => Error::HostKey,
                false => Error::Ssh(err),
            })?;

        log_in(&mut ssh, config, key).await?;

        let mut channel = ssh.channel_open_session().await?;
        channel.request_subsystem(true, "sftp").await?;
        loop {
            match channel.wait().await {
                Some(ChannelMsg::Success) => break,
                Some(ChannelMsg::Failure) => return Err(Error::NoSftp),
                Some(_) => {}
                None => return Err(Error::Disconnected { op: "connect" }),
            }
        }

        let sftp_config = russh_sftp::client::Config {
            // The library counts from sending a request, not from the last sign
            // of life, so on a slow link it would give up on a full pipeline.
            // The real limit is enforced in `deadline`.
            request_timeout_secs: config.request_timeout.as_secs() * (PIPELINE as u64 + 1),
            ..Default::default()
        };
        let sftp = RawSftpSession::new_with_config(channel.into_stream(), sftp_config);
        let version = sftp
            .init()
            .await
            .map_err(|source| Error::Request { op: "init", source })?;
        debug!(version = version.version, extensions = ?version.extensions, "SFTP connected");

        let has = |name: &str| !config.plain && version.extensions.contains_key(name);
        let features = Features {
            posix_rename: has(extensions::POSIX_RENAME),
            fsync: has(extensions::FSYNC),
            statvfs: has(extensions::STATVFS),
        };
        if !features.fsync {
            static ONCE: Once = Once::new();
            ONCE.call_once(|| {
                warn!("the SFTP server cannot confirm that data reached its disk (no fsync)");
            });
        }

        Ok(Self {
            sftp,
            ssh,
            socket,
            features,
            request_timeout: config.request_timeout,
        })
    }

    pub fn features(&self) -> Features {
        self.features
    }

    /// False once the connection failed. It never recovers, connect again.
    pub fn is_alive(&self) -> bool {
        !self.socket.is_closed() && !self.ssh.is_closed()
    }

    /// Writes a file and checks that the server has all of it. The file is
    /// incomplete until this returns, so write to a temporary name.
    pub async fn write(&self, path: &str, data: &[u8]) -> Result<()> {
        let flags = OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE;
        self.write_with(path, data, flags).await
    }

    /// Like `write`, but fails if the file exists.
    pub async fn write_new(&self, path: &str, data: &[u8]) -> Result<()> {
        let flags = OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE;
        self.write_with(path, data, flags).await
    }

    async fn write_with(&self, path: &str, data: &[u8], flags: OpenFlags) -> Result<()> {
        let result = self.try_write(path, data, flags).await;
        // SFTP v3 has no code for a full disk, only "failure".
        if matches!(result, Err(Error::Request { .. } | Error::Size { .. }))
            && let Ok(Some(space)) = self.space(path).await
            && space.available < data.len() as u64
        {
            return Err(Error::Full);
        }
        result
    }

    async fn try_write(&self, path: &str, data: &[u8], flags: OpenFlags) -> Result<()> {
        let handle = self.open(path, flags).await?;
        let written = self.write_all(&handle, data).await;
        let closed = self.close(handle).await;
        written.and(closed)?;

        let expected = data.len() as u64;
        let actual = self.size(path).await?;
        if actual != expected {
            return Err(Error::Size {
                path: path.to_string(),
                expected,
                actual,
            });
        }
        Ok(())
    }

    /// Reads a whole file, refusing files larger than `limit`.
    pub async fn get(&self, path: &str, limit: u64) -> Result<Vec<u8>> {
        let handle = self.open(path, OpenFlags::READ).await?;
        let data = self.read_all(&handle, path, limit).await;
        let closed = self.close(handle).await;
        let data = data?;
        closed?;
        Ok(data)
    }

    pub async fn size(&self, path: &str) -> Result<u64> {
        let attrs = self.request("stat", self.sftp.stat(path)).await?.attrs;
        Ok(attrs.size.unwrap_or(0))
    }

    /// Names of all files and directories in `path`, without `.` and `..`.
    pub async fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let handle = self
            .request("opendir", self.sftp.opendir(path))
            .await?
            .handle;
        let entries = self.read_dir(&handle).await;
        let closed = self.close(handle).await;
        let entries = entries?;
        closed?;
        Ok(entries)
    }

    async fn read_dir(&self, handle: &SftpHandle) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        loop {
            let read = self.sftp.readdir(handle.clone());
            match self.request("readdir", read).await {
                Ok(names) => entries.extend(names.files.into_iter().map(|file| Entry {
                    is_file: file.attrs.file_type().is_file(),
                    size: file.attrs.size.unwrap_or(0),
                    modified: file.attrs.mtime,
                    name: file.filename.to_string(),
                })),
                Err(Error::Request {
                    source: SftpError::Status(status),
                    ..
                }) if status.status_code == StatusCode::Eof => break,
                Err(err) => return Err(err),
            }
        }
        entries.retain(|entry| entry.name != "." && entry.name != "..");
        Ok(entries)
    }

    pub async fn create_dir(&self, path: &str) -> Result<()> {
        self.request("mkdir", self.sftp.mkdir(path, FileAttributes::empty()))
            .await?;
        Ok(())
    }

    pub async fn remove_dir(&self, path: &str) -> Result<()> {
        self.request("rmdir", self.sftp.rmdir(path)).await?;
        Ok(())
    }

    pub async fn remove(&self, path: &str) -> Result<()> {
        self.request("remove", self.sftp.remove(path)).await?;
        Ok(())
    }

    /// Renames a file. Whether an existing target is replaced depends on the
    /// server; see [`Features::posix_rename`].
    pub async fn rename(&self, from: &str, to: &str) -> Result<()> {
        if self.features.posix_rename {
            self.request("rename", self.sftp.posix_rename(from, to))
                .await?;
        } else {
            self.request("rename", self.sftp.rename(from, to)).await?;
        }
        Ok(())
    }

    /// Free space, or `None` if the server cannot tell.
    pub async fn space(&self, path: &str) -> Result<Option<Space>> {
        if !self.features.statvfs {
            return Ok(None);
        }
        let stat = self.request("statvfs", self.sftp.statvfs(path)).await?;
        Ok(Some(Space {
            total: stat.blocks.saturating_mul(stat.fragment_size),
            available: stat.blocks_avail.saturating_mul(stat.fragment_size),
        }))
    }

    async fn open(&self, path: &str, flags: OpenFlags) -> Result<SftpHandle> {
        let open = self.sftp.open(path, flags, FileAttributes::empty());
        Ok(self.request("open", open).await?.handle)
    }

    async fn close(&self, handle: SftpHandle) -> Result<()> {
        self.request("close", self.sftp.close(handle)).await?;
        Ok(())
    }

    /// Writes and syncs. The deadline applies to each acknowledgement, so a slow
    /// server is fine as long as it makes progress.
    async fn write_all(&self, handle: &SftpHandle, data: &[u8]) -> Result<()> {
        let mut pending = VecDeque::with_capacity(PIPELINE);
        for (index, block) in data.chunks(BLOCK_SIZE).enumerate() {
            if pending.len() == PIPELINE
                && let Some(oldest) = pending.pop_front()
            {
                self.request("write", oldest).await?;
            }
            let offset = (index * BLOCK_SIZE) as u64;
            let write = self.sftp.write_nowait(handle, offset, block);
            pending.push_back(write.map_err(|err| self.failure("write", err))?);
        }
        for write in pending {
            self.request("write", write).await?;
        }
        if self.features.fsync {
            self.request("fsync", self.sftp.fsync(handle.clone()))
                .await?;
        }
        Ok(())
    }

    async fn read_all(&self, handle: &SftpHandle, path: &str, limit: u64) -> Result<Vec<u8>> {
        let stat = self.request("stat", self.sftp.fstat(handle.clone()));
        let size = stat.await?.attrs.size.unwrap_or(0);
        if size > limit {
            return Err(Error::TooLarge {
                path: path.to_string(),
                size,
                limit,
            });
        }

        let blocks = (0..size).step_by(BLOCK_SIZE).map(|offset| {
            let len = (size - offset).min(BLOCK_SIZE as u64) as usize;
            self.read_block(handle, path, offset, len)
        });
        let mut blocks = pin!(stream::iter(blocks).buffered(PIPELINE));
        let mut data = Vec::with_capacity(size as usize);
        // As with writes, the deadline applies to each block and not to the
        // whole pipeline.
        while let Some(block) = self.deadline("read", blocks.try_next()).await? {
            data.extend_from_slice(&block);
        }
        Ok(data)
    }

    /// Reads exactly `len` bytes; servers may return less per request. The
    /// caller sets the deadline.
    async fn read_block(
        &self,
        handle: &SftpHandle,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        let mut block = Vec::with_capacity(len);
        while block.len() < len {
            let position = offset + block.len() as u64;
            let missing = (len - block.len()) as u32;
            let data = match self.sftp.read(handle.clone(), position, missing).await {
                Ok(reply) => reply.data,
                Err(SftpError::Status(status)) if status.status_code == StatusCode::Eof => {
                    Vec::new()
                }
                Err(err) => return Err(self.failure("read", err)),
            };
            if data.is_empty() || data.len() > missing as usize {
                return Err(Error::Size {
                    path: path.to_string(),
                    expected: offset + len as u64,
                    actual: position + data.len() as u64,
                });
            }
            block.extend_from_slice(&data);
        }
        Ok(block)
    }

    /// Runs one SFTP request with a deadline.
    async fn request<T>(
        &self,
        op: &'static str,
        request: impl Future<Output = Result<T, SftpError>>,
    ) -> Result<T> {
        let request = async { request.await.map_err(|err| self.failure(op, err)) };
        self.deadline(op, request).await
    }

    /// Gives up on the connection if `step` takes too long.
    async fn deadline<T>(
        &self,
        op: &'static str,
        step: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let limit = self.request_timeout;
        match timeout(limit, step).await {
            Ok(result) => result,
            // Another request may have closed the connection in the meantime.
            Err(_) if self.socket.is_closed() => Err(Error::Disconnected { op }),
            Err(_) => {
                self.socket.close();
                Err(Error::Timeout { op, limit })
            }
        }
    }

    /// Classifies an error. A status reply means the connection still works,
    /// anything else ends it.
    fn failure(&self, op: &'static str, source: SftpError) -> Error {
        match source {
            SftpError::Status(_) | SftpError::Limited(_) => Error::Request { op, source },
            _ => {
                debug!(op, "SFTP connection failed: {source}");
                self.socket.close();
                Error::Disconnected { op }
            }
        }
    }
}

struct HostKeyCheck {
    accepted: Vec<PublicKey>,
    refused: Arc<AtomicBool>,
}

impl client::Handler for HostKeyCheck {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let known = match key {
            PublicKeyOrCertificate::PublicKey { key, .. } => self
                .accepted
                .iter()
                .any(|accepted| accepted.key_data() == key.key_data()),
            PublicKeyOrCertificate::Certificate(_) => false,
        };
        if !known {
            self.refused.store(true, Ordering::SeqCst);
        }
        Ok(known)
    }
}

/// Does what the server asks for, in its order. It may want several steps.
async fn log_in(
    ssh: &mut Handle<HostKeyCheck>,
    config: &Config,
    mut key: Option<PrivateKey>,
) -> Result<()> {
    let user = &config.user;
    let mut password = config.password.as_ref();
    let mut refused = Vec::new();
    // The usual way to ask what the server accepts.
    let mut answer = ssh.authenticate_none(user).await?;
    loop {
        let AuthResult::Failure {
            remaining_methods, ..
        } = &answer
        else {
            return Ok(());
        };
        let wants = |method| remaining_methods.contains(&method);
        if remaining_methods.is_empty() {
            return Err(match refused.last() {
                Some(name) => Error::Login {
                    reason: format!("{name} not accepted, and nothing else is offered"),
                },
                None => Error::Disconnected { op: "login" },
            });
        }

        // Nothing is tried twice, because servers block clients that fail often.
        let (name, next) = if wants(MethodKind::PublicKey)
            && let Some(key) = key.take()
        {
            let hash = match key.algorithm() {
                Algorithm::Rsa { .. } => ssh
                    .best_supported_rsa_hash()
                    .await?
                    .unwrap_or(Some(HashAlg::Sha256)),
                _ => None,
            };
            let key = PrivateKeyWithHashAlg::new(Arc::new(key), hash);
            ("key", ssh.authenticate_publickey(user, key).await?)
        } else if wants(MethodKind::Password)
            && let Some(password) = password.take()
        {
            let password = password.as_str();
            ("password", ssh.authenticate_password(user, password).await?)
        } else if wants(MethodKind::KeyboardInteractive)
            && let Some(password) = password.take()
        {
            ("password", answer_prompts(ssh, user, password).await?)
        } else {
            return Err(Error::Login {
                reason: refusal(&refused, remaining_methods),
            });
        };
        if let AuthResult::Failure {
            partial_success: false,
            ..
        } = next
        {
            refused.push(name);
        }
        answer = next;
    }
}

/// Some servers ask for the password in a dialog. Everything else that needs
/// a person, such as a one-time code, is not possible.
async fn answer_prompts(
    ssh: &mut Handle<HostKeyCheck>,
    user: &str,
    password: &Password,
) -> Result<AuthResult> {
    let mut password = Some(password);
    let mut answer = ssh
        .authenticate_keyboard_interactive_start(user, None)
        .await;
    loop {
        let reply = match answer {
            // The other ways to log in report a closed connection like this.
            Err(russh::Error::RecvError | russh::Error::SendError) => {
                return Ok(AuthResult::Failure {
                    remaining_methods: MethodSet::empty(),
                    partial_success: false,
                });
            }
            Err(err) => return Err(err.into()),
            Ok(answer) => answer,
        };
        let responses = match reply {
            KeyboardInteractiveAuthResponse::Success => return Ok(AuthResult::Success),
            KeyboardInteractiveAuthResponse::Failure {
                remaining_methods,
                partial_success,
            } => {
                return Ok(AuthResult::Failure {
                    remaining_methods,
                    partial_success,
                });
            }
            KeyboardInteractiveAuthResponse::InfoRequest { prompts, .. } => match &prompts[..] {
                [] => Vec::new(),
                [Prompt { echo: false, .. }] if let Some(password) = password.take() => {
                    vec![password.as_str().to_string()]
                }
                _ => {
                    let reason = match password {
                        Some(_) => "the server asks for more than a password",
                        None => "password not accepted, or the server wants a code as well",
                    };
                    return Err(Error::Login {
                        reason: reason.into(),
                    });
                }
            },
        };
        answer = ssh
            .authenticate_keyboard_interactive_respond(responses)
            .await;
    }
}

fn refusal(refused: &[&str], remaining: &MethodSet) -> String {
    let wanted: Vec<_> = remaining.iter().map(<&str>::from).collect();
    let wanted = match wanted.is_empty() {
        true => "nothing else".into(),
        false => wanted.join(", "),
    };
    match refused.is_empty() {
        true => format!("the server wants {wanted}, which is not configured"),
        false => format!(
            "{} not accepted; the server offers {wanted}",
            refused.join(" and ")
        ),
    }
}

/// Asks the server only for the types of host key we can check. Otherwise it
/// may pick a type that is not configured and be refused for no good reason.
fn host_key_algorithms(keys: &[PublicKey]) -> Cow<'static, [Algorithm]> {
    let mut algorithms = Vec::new();
    for key in keys {
        match key.algorithm() {
            Algorithm::Rsa { .. } => {
                for hash in [HashAlg::Sha512, HashAlg::Sha256] {
                    algorithms.push(Algorithm::Rsa { hash: Some(hash) });
                }
            }
            other => algorithms.push(other),
        }
    }
    Cow::Owned(algorithms)
}

/// Second handle to the TCP socket, used to stop the SSH task from outside.
///
/// That task may be blocked writing to a dead peer, which the kernel tolerates
/// for many minutes. Shutting the socket down ends it immediately.
struct SocketGuard {
    socket: socket2::Socket,
    closed: AtomicBool,
}

impl SocketGuard {
    fn new(tcp: &TcpStream) -> std::io::Result<Self> {
        Ok(Self {
            socket: socket2::SockRef::from(tcp).try_clone()?,
            closed: AtomicBool::new(false),
        })
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn close(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            // Drop what was not sent yet. Otherwise the kernel may still deliver
            // it minutes later, and a late "remove" could hit a chunk that was
            // uploaded again in the meantime.
            let _ = self.socket.set_linger(Some(Duration::ZERO));
            let _ = self.socket.shutdown(Shutdown::Both);
        }
    }
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        self.close();
    }
}
