//! Self-signed TLS certificate, generated once and then reused.
//!
//! Proxmox VE pins the certificate fingerprint, so a new certificate means a
//! broken storage. The files must survive restarts and updates.

use std::fs;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use aws_lc_rs::digest;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::aws_lc_rs::default_provider;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

pub struct Identity {
    cert: CertificateDer<'static>,
    key: PrivateKeyDer<'static>,
}

impl Identity {
    /// Loads the identity from `dir`, creating it on first use.
    pub fn load_or_create(dir: &Path) -> Result<Self> {
        let cert_path = dir.join("cert.pem");
        let key_path = dir.join("key.pem");

        match (cert_path.exists(), key_path.exists()) {
            (true, true) => {}
            (false, false) => {
                let new = rcgen::generate_simple_self_signed(vec!["pbs-proxy".to_string()])
                    .context("generating the TLS certificate")?;
                write_new(&key_path, new.signing_key.serialize_pem().as_bytes(), 0o600)?;
                write_new(&cert_path, new.cert.pem().as_bytes(), 0o644)?;
            }
            // Replacing half of the pair would silently change the fingerprint.
            _ => bail!("only one of {cert_path:?} and {key_path:?} exists"),
        }

        Ok(Self {
            cert: CertificateDer::from_pem_file(&cert_path)
                .with_context(|| format!("reading {cert_path:?}"))?,
            key: PrivateKeyDer::from_pem_file(&key_path)
                .with_context(|| format!("reading {key_path:?}"))?,
        })
    }

    /// SHA-256 fingerprint in the form Proxmox VE expects.
    pub fn fingerprint(&self) -> String {
        fingerprint(&self.cert)
    }

    pub fn acceptor(&self) -> Result<TlsAcceptor> {
        // No ALPN: sessions start as HTTP/1.1 and switch to HTTP/2 by upgrade.
        let config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(vec![self.cert.clone()], self.key.clone_key())?;
        Ok(TlsAcceptor::from(Arc::new(config)))
    }
}

pub fn fingerprint(cert: &CertificateDer<'_>) -> String {
    let hash = digest::digest(&digest::SHA256, cert);
    let hex: Vec<String> = hash.as_ref().iter().map(|b| format!("{b:02x}")).collect();
    hex.join(":")
}

fn write_new(path: &Path, data: &[u8], mode: u32) -> Result<()> {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
        .and_then(|mut file| {
            file.write_all(data)?;
            file.sync_all()
        })
        .with_context(|| format!("writing {path:?}"))
}
