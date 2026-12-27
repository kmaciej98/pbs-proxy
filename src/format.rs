// SPDX-License-Identifier: Apache-2.0

//! File formats: chunks, blobs, indexes and the manifest.
//!
//! Chunks and blobs share one container: an 8 byte magic number, the CRC32 of
//! the payload, for encrypted data an IV and a tag, then the payload.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail, ensure};
use aws_lc_rs::digest::{self, SHA256};
use serde::Deserialize;
use serde_json::Value;

pub type Digest = [u8; 32];

/// Size of all chunks of a disk image, except for the last one.
pub const FIXED_CHUNK_SIZE: u64 = 4 * 1024 * 1024;
/// Largest disk image. While being backed up or restored, its index takes 64 MiB
/// of memory.
pub const MAX_IMAGE_SIZE: u64 = 8 << 40;
/// Size of the index of the largest image. An archive index may be as large,
/// which is enough for some 6 TiB.
pub const MAX_INDEX_SIZE: u64 = INDEX_HEADER as u64 + MAX_IMAGE_SIZE / FIXED_CHUNK_SIZE * 32;
/// Limit for the content of a single chunk or blob.
pub const MAX_CHUNK_SIZE: usize = 16 * 1024 * 1024;
/// The same including the largest header.
pub const MAX_ENCODED_SIZE: usize = MAX_CHUNK_SIZE + ENCRYPTED_HEADER;

/// The smallest possible chunk or blob, one without content.
pub const MIN_ENCODED_SIZE: usize = HEADER;

const HEADER: usize = 8 + 4;
const ENCRYPTED_HEADER: usize = HEADER + 16 + 16;

const PLAIN: [u8; 8] = [66, 171, 56, 7, 190, 131, 112, 161];
const PLAIN_ZSTD: [u8; 8] = [49, 185, 88, 66, 111, 182, 163, 127];
const ENCRYPTED: [u8; 8] = [123, 103, 133, 190, 34, 45, 76, 240];
const ENCRYPTED_ZSTD: [u8; 8] = [230, 89, 27, 191, 11, 191, 216, 11];

const FIXED_INDEX: [u8; 8] = [47, 127, 65, 237, 145, 253, 15, 205];
const DYNAMIC_INDEX: [u8; 8] = [28, 145, 78, 165, 25, 186, 179, 205];
const INDEX_HEADER: usize = 4096;
/// Entry of a dynamic index: end offset and digest.
const DYNAMIC_ENTRY: usize = 8 + 32;

pub const MANIFEST_NAME: &str = "index.json.blob";
/// Marks a backup that must not be deleted.
pub const PROTECTED_NAME: &str = ".protected";
/// The task log, uploaded after the backup is finished.
pub const LOG_NAME: &str = "client.log.blob";
/// The backup key, encrypted with the master key of the owner.
const MASTER_KEY_NAME: &str = "rsa-encrypted.key.blob";

pub const UNENCRYPTED_ERROR: &str = "unencrypted backups are not accepted: \
     set an encryption key for this storage in Proxmox VE, \
     or require_encryption: false in the proxy configuration";

/// A chunk or blob with a valid header and checksum.
pub struct Blob<'a> {
    pub encrypted: bool,
    compressed: bool,
    payload: &'a [u8],
}

impl<'a> Blob<'a> {
    pub fn parse(raw: &'a [u8]) -> Result<Self> {
        ensure!(raw.len() >= HEADER, "too short ({} bytes)", raw.len());
        let (header, rest) = raw.split_at(HEADER);
        let (encrypted, compressed) = match header[..8].try_into()? {
            PLAIN => (false, false),
            PLAIN_ZSTD => (false, true),
            ENCRYPTED => (true, false),
            ENCRYPTED_ZSTD => (true, true),
            _ => bail!("unknown format"),
        };
        let payload = match encrypted {
            true => raw.get(ENCRYPTED_HEADER..).context("incomplete header")?,
            false => rest,
        };
        let expected = u32::from_le_bytes(header[8..].try_into()?);
        ensure!(crc32fast::hash(payload) == expected, "wrong CRC32");
        Ok(Self {
            encrypted,
            compressed,
            payload,
        })
    }

    /// Returns the content of an unencrypted blob of at most `limit` bytes.
    pub fn decode(&self, limit: usize) -> Result<Vec<u8>> {
        ensure!(!self.encrypted, "the data is encrypted");
        if self.compressed {
            return zstd::bulk::decompress(self.payload, limit).context("cannot decompress");
        }
        ensure!(self.payload.len() <= limit, "larger than {limit} bytes");
        Ok(self.payload.to_vec())
    }
}

/// Wraps data in an unencrypted, uncompressed blob.
pub fn encode_blob(data: &[u8]) -> Vec<u8> {
    let crc = crc32fast::hash(data).to_le_bytes();
    [&PLAIN[..], &crc, data].concat()
}

/// Checks everything about an uploaded chunk that is possible without the key.
pub fn check_chunk(raw: &[u8], digest: &Digest, size: usize, encrypt: bool) -> Result<()> {
    let blob = Blob::parse(raw)?;
    if blob.encrypted {
        ensure!(
            blob.compressed || blob.payload.len() == size,
            "wrong size: {} instead of {size} bytes",
            blob.payload.len()
        );
        return Ok(());
    }
    ensure!(!encrypt, UNENCRYPTED_ERROR);
    let data = blob.decode(size)?;
    ensure!(
        data.len() == size,
        "wrong size: {} instead of {size} bytes",
        data.len()
    );
    ensure!(sha256(&data) == *digest, "the content has another digest");
    Ok(())
}

/// Checks a stored chunk, whose size is not known.
pub fn check_stored_chunk(raw: &[u8], digest: &Digest) -> Result<()> {
    let blob = Blob::parse(raw)?;
    ensure!(
        blob.encrypted || sha256(&blob.decode(MAX_CHUNK_SIZE)?) == *digest,
        "the content has another digest"
    );
    Ok(())
}

/// Whether a blob may be unencrypted even if encryption is required.
pub fn is_never_encrypted(name: &str) -> bool {
    matches!(name, MANIFEST_NAME | MASTER_KEY_NAME)
}

pub fn sha256(data: &[u8]) -> Digest {
    let mut digest = Digest::default();
    digest.copy_from_slice(digest::digest(&SHA256, data).as_ref());
    digest
}

pub fn parse_digest(text: &str) -> Result<Digest> {
    let mut digest = Digest::default();
    hex::decode_to_slice(text, &mut digest).with_context(|| format!("invalid digest {text:?}"))?;
    Ok(digest)
}

/// A `.fidx` file being filled in. It is kept in its final form, as it takes
/// 8 MiB per TiB.
pub struct FixedIndex {
    raw: Vec<u8>,
}

impl FixedIndex {
    pub fn with_capacity(chunks: usize) -> Self {
        let mut raw = Vec::with_capacity(INDEX_HEADER + chunks * 32);
        raw.resize(INDEX_HEADER, 0);
        Self { raw }
    }

    /// Continues with the content of a file that `check_index` accepted.
    pub fn from_file(raw: Vec<u8>) -> Self {
        Self { raw }
    }

    pub fn set(&mut self, position: usize, digest: &Digest) {
        let start = INDEX_HEADER + position * 32;
        if self.raw.len() < start + 32 {
            self.raw.resize(start + 32, 0);
        }
        self.raw[start..start + 32].copy_from_slice(digest);
    }

    /// Returns the file for a disk image of `size` bytes and its checksum.
    pub fn finish(mut self, size: u64, uuid: [u8; 16], ctime: i64) -> (Vec<u8>, Digest) {
        let checksum = sha256(&self.raw[INDEX_HEADER..]);
        fill_header(&mut self.raw, &FIXED_INDEX, &uuid, ctime, &checksum);
        self.raw[64..72].copy_from_slice(&size.to_le_bytes());
        self.raw[72..80].copy_from_slice(&FIXED_CHUNK_SIZE.to_le_bytes());
        (self.raw, checksum)
    }
}

/// A `.didx` file being written, for archives with chunks of any size.
pub struct DynamicIndex {
    raw: Vec<u8>,
}

impl Default for DynamicIndex {
    fn default() -> Self {
        Self {
            raw: vec![0; INDEX_HEADER],
        }
    }
}

impl DynamicIndex {
    /// Adds the next chunk, which ends at `end`.
    pub fn push(&mut self, end: u64, digest: &Digest) -> Result<()> {
        ensure!(
            ((self.raw.len() + DYNAMIC_ENTRY) as u64) <= MAX_INDEX_SIZE,
            "too many chunks"
        );
        self.raw.extend_from_slice(&end.to_le_bytes());
        self.raw.extend_from_slice(digest);
        Ok(())
    }

    /// Returns the file and its checksum.
    pub fn finish(mut self, uuid: [u8; 16], ctime: i64) -> (Vec<u8>, Digest) {
        let checksum = sha256(&self.raw[INDEX_HEADER..]);
        fill_header(&mut self.raw, &DYNAMIC_INDEX, &uuid, ctime, &checksum);
        (self.raw, checksum)
    }
}

/// The part of the header that both kinds of index have in common.
fn fill_header(raw: &mut [u8], magic: &[u8; 8], uuid: &[u8; 16], ctime: i64, checksum: &Digest) {
    raw[..8].copy_from_slice(magic);
    raw[8..24].copy_from_slice(uuid);
    raw[24..32].copy_from_slice(&ctime.to_le_bytes());
    raw[32..64].copy_from_slice(checksum);
}

/// Checks that an index file is complete and undamaged.
pub fn check_index(name: &str, raw: &[u8]) -> Result<()> {
    match name.ends_with(".didx") {
        true => check_dynamic_index(raw),
        false => check_fixed_index(raw),
    }
}

/// Returns the content after the header.
fn check_header<'a>(raw: &'a [u8], magic: &[u8; 8]) -> Result<&'a [u8]> {
    ensure!(raw.starts_with(magic), "not an index of this type");
    let entries = raw.get(INDEX_HEADER..).context("incomplete header")?;
    ensure!(sha256(entries) == raw[32..64], "wrong index checksum");
    Ok(entries)
}

fn check_dynamic_index(raw: &[u8]) -> Result<()> {
    let entries = check_header(raw, &DYNAMIC_INDEX)?;
    ensure!(
        entries.len().is_multiple_of(DYNAMIC_ENTRY),
        "incomplete entry"
    );
    let (entries, _) = entries.as_chunks::<DYNAMIC_ENTRY>();
    ensure!(
        entries.first().is_none_or(|entry| read_end(entry) > 0)
            && entries.is_sorted_by(|entry, next| read_end(entry) < read_end(next)),
        "chunks out of order"
    );
    Ok(())
}

/// Reads the number at the start of an entry of a dynamic index.
fn read_end(entry: &[u8]) -> u64 {
    let mut end = [0; 8];
    end.copy_from_slice(&entry[..8]);
    u64::from_le_bytes(end)
}

/// Returns digest and size of the chunks in an index that `check_index`
/// accepted.
pub fn index_chunks(raw: &[u8]) -> impl Iterator<Item = (Digest, u64)> {
    let image_size = raw.starts_with(&FIXED_INDEX).then(|| image_size(raw));
    let entry_size = match image_size {
        Some(_) => 32,
        None => DYNAMIC_ENTRY,
    };
    let mut start = 0;
    raw[INDEX_HEADER..]
        .chunks_exact(entry_size)
        .map(move |entry| {
            let end = match image_size {
                Some(size) => size.min(start + FIXED_CHUNK_SIZE),
                None => read_end(entry),
            };
            let size = end - start;
            start = end;
            let mut digest = Digest::default();
            digest.copy_from_slice(&entry[entry_size - 32..]);
            (digest, size)
        })
}

/// Size of the disk image that a complete `.fidx` file describes.
pub fn image_size(raw: &[u8]) -> u64 {
    let mut size = [0; 8];
    size.copy_from_slice(&raw[64..72]);
    u64::from_le_bytes(size)
}

fn check_fixed_index(raw: &[u8]) -> Result<()> {
    let digests = check_header(raw, &FIXED_INDEX)?;
    ensure!(
        image_size(raw).div_ceil(FIXED_CHUNK_SIZE) * 32 == digests.len() as u64,
        "wrong number of chunks"
    );
    Ok(())
}

/// The parts of `index.json` that the proxy needs.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Manifest {
    pub backup_type: String,
    pub backup_id: String,
    pub backup_time: i64,
    pub files: Vec<ManifestFile>,
    #[serde(default)]
    pub unprotected: BTreeMap<String, Value>,
    pub signature: Option<String>,
}

impl Manifest {
    /// Reads `index.json.blob`. Also returns the content of `index.json`.
    pub fn parse(raw: &[u8]) -> Result<(Self, Vec<u8>)> {
        let parse = || {
            let json = Blob::parse(raw)?.decode(MAX_CHUNK_SIZE)?;
            Ok::<_, anyhow::Error>((serde_json::from_slice(&json)?, json))
        };
        parse().context(MANIFEST_NAME)
    }
}

/// Returns `index.json.blob` with other notes. They are not covered by the
/// signature, which protects the rest.
pub fn replace_notes(raw: &[u8], notes: &str) -> Result<Vec<u8>> {
    let (_, json) = Manifest::parse(raw)?;
    let mut manifest: Value = serde_json::from_slice(&json)?;
    manifest["unprotected"]["notes"] = notes.into();
    Ok(encode_blob(&serde_json::to_vec_pretty(&manifest)?))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ManifestFile {
    pub filename: String,
    #[serde(default = "crypt_mode_none")]
    pub crypt_mode: String,
    pub size: u64,
    pub csum: String,
}

impl ManifestFile {
    pub fn is_index(&self) -> bool {
        is_index(&self.filename)
    }

    /// Checks that `raw` is the undamaged content of this file. This hashes all
    /// of it, so keep it off the async threads.
    pub fn check(&self, raw: &[u8]) -> Result<()> {
        let (size, checksum) = if self.is_index() {
            check_index(&self.filename, raw)?;
            // The size of an image is not covered by the checksum in the index.
            let size = index_chunks(raw).map(|(_, size)| size).sum();
            (size, hex::encode(&raw[32..64]))
        } else {
            Blob::parse(raw)?;
            (raw.len() as u64, hex::encode(sha256(raw)))
        };
        ensure!(
            size == self.size && checksum == self.csum,
            "it differs from the manifest"
        );
        Ok(())
    }
}

/// Whether a file lists chunks.
pub fn is_index(name: &str) -> bool {
    name.ends_with(".fidx") || name.ends_with(".didx")
}

fn crypt_mode_none() -> String {
    "none".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(magic: [u8; 8], payload: &[u8]) -> Vec<u8> {
        let iv_and_tag: &[u8] = match magic {
            ENCRYPTED | ENCRYPTED_ZSTD => &[9; 32],
            _ => &[],
        };
        let crc = crc32fast::hash(payload).to_le_bytes();
        [&magic[..], &crc, iv_and_tag, payload].concat()
    }

    #[test]
    fn checks_chunks() {
        let data = vec![7; 100_000];
        let digest = sha256(&data);
        let plain = encode(PLAIN, &data);
        let compressed = encode(PLAIN_ZSTD, &zstd::bulk::compress(&data, 1).unwrap());
        for raw in [&plain, &compressed] {
            check_chunk(raw, &digest, data.len(), false).unwrap();
            assert!(check_chunk(raw, &digest, data.len(), true).is_err());
            assert!(check_chunk(raw, &digest, data.len() - 1, false).is_err());
            assert!(check_chunk(raw, &digest, data.len() + 1, false).is_err());
            assert!(check_chunk(raw, &[0; 32], data.len(), false).is_err());
            let mut damaged = raw.clone();
            damaged[20] ^= 1;
            assert!(check_chunk(&damaged, &digest, data.len(), false).is_err());
        }

        // The digest of encrypted data depends on the key, so it is not checked.
        let encrypted = encode(ENCRYPTED, &data);
        check_chunk(&encrypted, &[0; 32], data.len(), true).unwrap();
        assert!(check_chunk(&encrypted, &[0; 32], data.len() - 1, true).is_err());
        check_chunk(&encode(ENCRYPTED_ZSTD, &[0; 8]), &[0; 32], 100, true).unwrap();
        assert!(Blob::parse(&encrypted[..43]).is_err());
        assert!(Blob::parse(&encode([0; 8], &data)).is_err());
        assert!(Blob::parse(&[]).is_err());
    }

    #[test]
    fn limits_decompression() {
        let bomb = encode(
            PLAIN_ZSTD,
            &zstd::bulk::compress(&vec![0; 50_000_000], 1).unwrap(),
        );
        assert!(Blob::parse(&bomb).unwrap().decode(1000).is_err());
    }

    #[test]
    fn fixed_index() {
        let size = FIXED_CHUNK_SIZE + 512;
        let mut index = FixedIndex::with_capacity(0);
        index.set(1, &[2; 32]);
        index.set(0, &[1; 32]);
        let (raw, checksum) = index.finish(size, [9; 16], 1000);
        assert_eq!(raw.len(), 4096 + 64);
        assert_eq!(raw[4096..], [[1; 32], [2; 32]].concat());
        assert_eq!(checksum, sha256(&raw[4096..]));
        check_fixed_index(&raw).unwrap();
        let chunks: Vec<_> = index_chunks(&raw).collect();
        assert_eq!(chunks, [([1; 32], FIXED_CHUNK_SIZE), ([2; 32], 512)]);
        for position in [0, 40, 67, 4096] {
            let mut damaged = raw.clone();
            damaged[position] ^= 0x80;
            assert!(check_fixed_index(&damaged).is_err(), "{position}");
        }
        assert!(check_fixed_index(&raw[..4096 + 32]).is_err());
        assert!(check_fixed_index(&raw[..100]).is_err());
    }

    #[test]
    fn dynamic_index() {
        let mut index = DynamicIndex::default();
        index.push(100, &[1; 32]).unwrap();
        index.push(1 << 33, &[2; 32]).unwrap();
        let (raw, checksum) = index.finish([9; 16], 1000);
        assert_eq!(raw.len(), 4096 + 80);
        assert_eq!(raw[4096..4104], 100u64.to_le_bytes());
        assert_eq!(raw[4136..4144], (1u64 << 33).to_le_bytes());
        assert_eq!(checksum, sha256(&raw[4096..]));
        check_index("root.pxar.didx", &raw).unwrap();
        let chunks: Vec<_> = index_chunks(&raw).collect();
        assert_eq!(chunks, [([1; 32], 100), ([2; 32], (1 << 33) - 100)]);
        assert!(check_index("disk.img.fidx", &raw).is_err());
        assert!(check_index("root.pxar.didx", &raw[..4096 + 40]).is_err());
        assert!(check_index("root.pxar.didx", &raw[..10]).is_err());

        for ends in [&[0][..], &[100, 100], &[100, 99]] {
            let mut disordered = DynamicIndex::default();
            for end in ends {
                disordered.push(*end, &[1; 32]).unwrap();
            }
            let (raw, _) = disordered.finish([9; 16], 1000);
            assert!(check_index("root.pxar.didx", &raw).is_err());
        }
    }

    #[test]
    fn notes() {
        let json = br#"{"backup-type": "vm", "backup-id": "100", "backup-time": 1,
            "files": [], "signature": "abc", "unprotected": {"key-fingerprint": "f"}}"#;
        let raw = replace_notes(&encode(PLAIN, json), "first\nsecond \u{17c}").unwrap();
        let raw = replace_notes(&raw, "third \u{17c}").unwrap();
        let (manifest, _) = Manifest::parse(&raw).unwrap();
        assert_eq!(manifest.unprotected["notes"], "third \u{17c}");
        assert_eq!(manifest.unprotected["key-fingerprint"], "f");
        assert_eq!(manifest.signature.as_deref(), Some("abc"));

        let none = br#"{"backup-type": "vm", "backup-id": "100", "backup-time": 1,
            "files": []}"#;
        replace_notes(&encode(PLAIN, none), "new").unwrap();
        assert!(replace_notes(&encode(PLAIN, b"[]"), "new").is_err());
    }
}
