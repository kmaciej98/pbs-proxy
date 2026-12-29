// SPDX-License-Identifier: Apache-2.0

//! Configuration from a YAML file, overridden by environment variables.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use russh::keys::PublicKey;
use serde::{Deserialize, de};
use serde_json::{Map, Value};

use crate::format::MAX_ENCODED_SIZE;
use crate::password::Password;
use crate::schedule::{self, Schedule};
use crate::sftp;
use crate::snapshot::is_safe_name;

/// `PBS_PROXY_SFTP__HOST=example.com` sets `host` in the section `sftp`.
const ENV_PREFIX: &str = "PBS_PROXY_";
/// Used by the command line, not part of the configuration.
const ENV_RESERVED: [&str; 2] = ["PBS_PROXY_CONFIG", "PBS_PROXY_LOG"];

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// Index, TLS certificate and ticket secret. Never holds backup data.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Name of the datastore presented to Proxmox VE.
    #[serde(default = "default_datastore")]
    pub datastore: String,
    #[serde(default = "default_true")]
    pub require_encryption: bool,
    /// Memory for chunks on their way to the SFTP server, shared by all backups.
    #[serde(default = "default_chunk_memory")]
    pub chunk_memory_mib: u32,
    /// Capacity in GB to report instead of what the SFTP server says.
    pub capacity: Option<u32>,
    /// When to free the space of deleted backups, `None` for never.
    #[serde(default = "default_gc", deserialize_with = "schedule::deserialize")]
    pub gc: Option<Schedule>,
    pub login: Login,
    pub sftp: Sftp,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Login {
    /// `user@realm`, or `user@realm!token` for an API token.
    pub user: String,
    pub password: Password,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sftp {
    pub host: String,
    #[serde(default = "default_ssh_port")]
    pub port: u16,
    pub user: String,
    /// The server may want a key, a password or both.
    pub key_file: Option<PathBuf>,
    pub password: Option<Password>,
    /// Accepted host keys, as printed by `ssh-keyscan` without the host name.
    pub host_key: OneOrMany,
    /// Directory of the repository, relative to the login directory or absolute.
    #[serde(default = "default_path")]
    pub path: String,
    #[serde(default = "default_connections")]
    pub connections: usize,
    #[serde(default = "default_connect_timeout")]
    pub connect_timeout_secs: u64,
    #[serde(default = "default_request_timeout")]
    pub request_timeout_secs: u64,
    /// Ignore server extensions and use plain SFTP v3 only.
    #[serde(default)]
    pub plain: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 8007))
}
fn default_data_dir() -> PathBuf {
    "/data".into()
}
fn default_datastore() -> String {
    "backup".into()
}
fn default_true() -> bool {
    true
}
fn default_gc() -> Option<Schedule> {
    Some(Schedule::parse("daily 05:00").expect("valid"))
}
fn default_chunk_memory() -> u32 {
    64
}
fn default_ssh_port() -> u16 {
    22
}
fn default_path() -> String {
    "pbs-proxy".into()
}
fn default_connections() -> usize {
    4
}
fn default_connect_timeout() -> u64 {
    10
}
fn default_request_timeout() -> u64 {
    30
}

impl Config {
    /// Reads `path`, which may be missing if the environment has everything.
    pub fn load(path: &Path, env: impl Iterator<Item = (String, String)>) -> Result<Self> {
        let mut settings = match fs::read_to_string(path) {
            // A file with nothing but comments counts as empty.
            Ok(text) => parse::<Option<Map<_, _>>>(&text)
                .with_context(|| format!("parsing {path:?}"))?
                .unwrap_or_default(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Map::new(),
            Err(err) => return Err(err).with_context(|| format!("reading {path:?}")),
        };
        for (name, value) in env {
            if let Some(key) = name.strip_prefix(ENV_PREFIX)
                && !ENV_RESERVED.contains(&name.as_str())
            {
                set(&mut settings, key, &value).with_context(|| format!("applying {name}"))?;
            }
        }
        for section in ["login", "sftp"] {
            // The error below would quote the text, which may be a password.
            ensure!(
                !settings.get(section).is_some_and(Value::is_string),
                "{section} must contain settings, not a text"
            );
        }
        let config: Self = serde_json::from_value(Value::Object(settings))
            .with_context(|| format!("invalid configuration ({path:?} and environment)"))?;
        config.check()?;
        Ok(config)
    }

    fn check(&self) -> Result<()> {
        ensure!(
            is_safe_name(&self.datastore),
            "invalid datastore name {:?}",
            self.datastore
        );
        ensure!(
            self.login.user.contains('@'),
            "login.user must look like user@pbs or user@pbs!token"
        );
        ensure!(
            !self.login.password.as_str().is_empty(),
            "login.password is not set"
        );
        ensure!(
            u64::from(self.chunk_memory_mib) * 1024 * 1024 > MAX_ENCODED_SIZE as u64,
            "chunk_memory_mib must be at least 17"
        );
        ensure!(self.capacity != Some(0), "capacity must not be zero");
        ensure!(
            (1..=64).contains(&self.sftp.connections),
            "sftp.connections must be between 1 and 64"
        );
        ensure!(
            self.sftp.connect_timeout_secs > 0 && self.sftp.request_timeout_secs > 0,
            "SFTP timeouts must not be zero"
        );
        ensure!(
            self.sftp.key_file.is_some() || self.sftp.password.is_some(),
            "set sftp.key_file, sftp.password or both"
        );
        ensure!(
            (self.sftp.password.as_ref()).is_none_or(|password| !password.as_str().is_empty()),
            "sftp.password is empty"
        );
        let path = self.sftp.path.trim_end_matches('/');
        ensure!(
            !path.is_empty() && !path.split('/').any(|part| part == ".."),
            "invalid sftp.path {:?}",
            self.sftp.path
        );
        Ok(())
    }

    pub fn capacity_bytes(&self) -> Option<u64> {
        self.capacity.map(|gb| u64::from(gb) * 1_000_000_000)
    }
}

impl Sftp {
    pub fn client_config(&self) -> Result<sftp::Config> {
        let keys = match &self.host_key {
            OneOrMany::One(key) => std::slice::from_ref(key),
            OneOrMany::Many(keys) => keys,
        };
        let host_keys = keys
            .iter()
            .map(|key| {
                PublicKey::from_openssh(key)
                    .with_context(|| format!("sftp.host_key: cannot parse {key:?}"))
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(!host_keys.is_empty(), "sftp.host_key is empty");
        if let Some(path) = &self.key_file {
            russh::keys::load_secret_key(path, None)
                .with_context(|| format!("reading the SSH key {path:?} (sftp.key_file)"))?;
        }
        Ok(sftp::Config {
            host: self.host.clone(),
            port: self.port,
            user: self.user.clone(),
            key_file: self.key_file.clone(),
            password: self.password.clone(),
            host_keys,
            connect_timeout: Duration::from_secs(self.connect_timeout_secs),
            request_timeout: Duration::from_secs(self.request_timeout_secs),
            plain: self.plain,
        })
    }
}

/// Parses YAML. Errors name the line but do not quote it, because it may contain
/// the password.
fn parse<T: de::DeserializeOwned>(text: &str) -> Result<T, serde_saphyr::Error> {
    let options = serde_saphyr::options! { with_snippet: false };
    serde_saphyr::from_str_with_options(text, options)
}

/// Sets `SECTION__KEY`. Numbers and so on are written as in the file, anything
/// that is not valid there is taken as text. Passwords are always text.
fn set(settings: &mut Map<String, Value>, key: &str, value: &str) -> Result<()> {
    let key = key.to_ascii_lowercase();
    let is_password = key.ends_with("__password");
    let (section, name) = match key.split_once("__") {
        Some((section, name)) => {
            let section = settings
                .entry(section)
                .or_insert_with(|| Value::Object(Map::new()));
            (section.as_object_mut().context("not a section")?, name)
        }
        None => (settings, key.as_str()),
    };
    let value = match parse(value) {
        _ if is_password => Value::String(value.to_string()),
        Ok(Value::Null | Value::Object(_)) | Err(_) => Value::String(value.to_string()),
        Ok(value) => value,
    };
    section.insert(name.to_string(), value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENV: [(&str, &str); 7] = [
        ("PBS_PROXY_LOGIN__USER", "backup@pbs"),
        ("PBS_PROXY_LOGIN__PASSWORD", "0123 #x: '"),
        ("PBS_PROXY_SFTP__HOST", "192.0.2.1"),
        ("PBS_PROXY_SFTP__PORT", "2222"),
        ("PBS_PROXY_SFTP__USER", "backup"),
        ("PBS_PROXY_SFTP__KEY_FILE", "/run/secrets/ssh_key"),
        ("PBS_PROXY_SFTP__HOST_KEY", "ssh-ed25519 AAAA"),
    ];

    fn load(extra: &[(&str, &str)]) -> Result<Config> {
        let env = ENV.iter().chain(extra);
        Config::load(
            Path::new("/nonexistent/config.yaml"),
            env.map(|(name, value)| (name.to_string(), value.to_string())),
        )
    }

    #[test]
    fn reads_the_environment() {
        let config = load(&[
            ("PBS_PROXY_REQUIRE_ENCRYPTION", "false"),
            ("PBS_PROXY_LOG", "debug"),
            ("HOME", "/"),
        ])
        .unwrap();
        assert_eq!(config.sftp.host, "192.0.2.1");
        assert_eq!(config.sftp.port, 2222);
        assert_eq!(config.sftp.connections, 4);
        assert_eq!(config.login.password.as_str(), "0123 #x: '");
        assert!(!config.require_encryption);
        let config = load(&[("PBS_PROXY_SFTP__PASSWORD", "0123")]).unwrap();
        assert_eq!(config.sftp.password.unwrap().as_str(), "0123");
        assert!(load(&[]).unwrap().require_encryption);
        // Without the setting, space is still freed.
        let daily = Schedule::parse("daily 05:00").ok();
        assert_eq!(load(&[]).unwrap().gc, daily);
        for (text, expected) in [
            ("sun 23:30", Schedule::parse("sun 23:30").ok()),
            ("off", None),
            ("false", None),
        ] {
            let config = load(&[("PBS_PROXY_GC", text)]).unwrap();
            assert_eq!(config.gc, expected, "{text}");
        }
    }

    #[test]
    fn refuses_mistakes() {
        for (name, value) in [
            ("PBS_PROXY_REQUIRE_ENCRYPTON", "false"),
            ("PBS_PROXY_DATASTORE", "../x"),
            ("PBS_PROXY_LOGIN__USER", "backup"),
            ("PBS_PROXY_LOGIN__PASSWORD", ""),
            ("PBS_PROXY_SFTP__PASSWORD", ""),
            ("PBS_PROXY_SFTP__CONNECTIONS", "0"),
            ("PBS_PROXY_SFTP__PATH", "a/../b"),
            ("PBS_PROXY_SFTP__PATH", "/"),
            ("PBS_PROXY_CHUNK_MEMORY_MIB", "16"),
            ("PBS_PROXY_CAPACITY", "0"),
            ("PBS_PROXY_CAPACITY", "1 TB"),
            ("PBS_PROXY_GC", "daily"),
            ("PBS_PROXY_GC", "true"),
            ("PBS_PROXY_GC", ""),
        ] {
            assert!(load(&[(name, value)]).is_err(), "{name}={value}");
        }
    }

    #[test]
    fn never_shows_the_password() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let load = |text: &str| {
            fs::write(&path, text).unwrap();
            let env = ENV.iter().filter(|(name, _)| !name.contains("PASSWORD"));
            Config::load(
                &path,
                env.map(|(name, value)| (name.to_string(), value.to_string())),
            )
        };
        let config = load("login:\n  password: 'it''s 1234567'\n").unwrap();
        assert_eq!(config.login.password.as_str(), "it's 1234567");
        assert!(!format!("{config:?}").contains("1234567"));
        for text in [
            "login: 'x1234567'\n",
            "sftp: 'x1234567'\n",
            "login:\n  password: 1234567\n",
            "login:\n  password: [1234567]\n",
            "login:\n  password: '1234567\n",
            "login:\n  password: \"\\1234567\"\n",
            "login:\n  password: 'a'1234567'\n",
            "login:\n  password: @1234567\n",
            "login:\n  password: 1234567: x\n",
        ] {
            let error = format!("{:?}", load(text).unwrap_err());
            assert!(!error.contains("1234567"), "{error}");
        }
    }

    #[test]
    fn reads_the_example() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let example = include_str!("../config.example.yaml");
        let load = |text: &str, env: &[(&str, &str)]| {
            fs::write(&path, text).unwrap();
            let env = env
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()));
            Config::load(&path, env)
        };
        // The password has to be chosen.
        let error = load(example, &[]).unwrap_err().to_string();
        assert!(error.contains("login.password is not set"), "{error}");
        let example = &example.replace("\n  password: ''", "\n  password: 'secret'");
        let config = load(example, &[]).unwrap();
        assert_eq!(config.login.password.as_str(), "secret");
        assert_eq!(config.login.user, "backup@pbs");
        assert_eq!(config.sftp.host, "sftp.example.com");
        assert!(matches!(&config.sftp.host_key, OneOrMany::One(key) if key.starts_with("ssh-")));
        assert_eq!(config.capacity_bytes(), None);
        assert_eq!(config.gc, default_gc());

        // The settings that are commented out are valid, too.
        let mut all = example.clone();
        for name in [
            "capacity",
            "connections",
            "connect_timeout_secs",
            "request_timeout_secs",
        ] {
            let comment = format!("# {name}: ");
            assert!(all.contains(&comment), "{name}");
            all = all.replace(&comment, &comment[2..]);
        }
        // A key, a password or both.
        let key = "  key_file: /run/secrets/ssh_key\n";
        assert!(example.contains(key) && example.contains("  # password: ''\n"));
        let password = &example.replace("  # password: ''\n", "  password: 'x'\n");
        let config = load(password, &[]).unwrap();
        assert!(config.sftp.key_file.is_some() && config.sftp.password.is_some());
        let config = load(&password.replace(key, ""), &[]).unwrap();
        assert!(config.sftp.key_file.is_none() && config.sftp.password.is_some());
        assert!(load(&example.replace(key, ""), &[]).is_err());

        let config = load(&all, &[("PBS_PROXY_SFTP__PORT", "23")]).unwrap();
        assert_eq!(config.capacity_bytes(), Some(1_000_000_000_000));
        assert_eq!(config.sftp.request_timeout_secs, 30);
        assert_eq!(config.sftp.port, 23);

        assert!(load("# nothing\n", &ENV).is_ok());
        assert!(load("", &ENV).is_ok());
        for text in [
            "sftp: [",
            "listen",
            "datastore: a\ndatastore: b",
            "[sftp]\nport = 1",
        ] {
            assert!(load(text, &ENV).is_err(), "{text}");
        }
        let list = "sftp:\n  host_key:\n    - ssh-ed25519 AAAA\n    - ssh-rsa BBBB\n";
        let config = load(list, &ENV[..6]).unwrap();
        assert!(matches!(config.sftp.host_key, OneOrMany::Many(keys) if keys.len() == 2));
    }
}
