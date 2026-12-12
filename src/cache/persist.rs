//! Persistent cache state, replacing the Java `pcache_info` / `pcache_ages` /
//! `pcache_lru` files (which used `ObjectOutputStream` and cannot be read from Rust).
//!
//! Everything lives in one file, `pcache_state`, in the data directory:
//!
//! ```text
//! offset  size        field
//! 0       8           magic  b"HAHPCACH"
//! 8       4           format version (u32 LE, currently 1)
//! 12      8           cache_count (u64 LE)
//! 20      8           cache_size  (u64 LE)
//! 28      4           lru_clear_pointer (u32 LE)
//! 32      4           n = number of static range entries (u32 LE)
//! 36      12*n        n × { 4 bytes ASCII static range, i64 LE oldest mtime in ms }
//! ..      2*1048576   LRU table, u16 LE each
//! ..      20          SHA-1 of every preceding byte
//! ```
//!
//! The file is written to `pcache_state.tmp` and renamed into place, so a crash while
//! saving never leaves a half-written state behind. A file that fails any check is
//! rejected and the caller falls back to a full cache rescan.

use std::collections::HashMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use sha1::{Digest, Sha1};

pub const STATE_FILE: &str = "pcache_state";
const MAGIC: &[u8; 8] = b"HAHPCACH";
const VERSION: u32 = 1;

/// Files written by the Java client. They are never read, only removed.
pub const LEGACY_JAVA_FILES: [&str; 3] = ["pcache_info", "pcache_ages", "pcache_lru"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistentState {
    pub cache_count: u64,
    pub cache_size: u64,
    pub lru_clear_pointer: u32,
    pub static_range_oldest: HashMap<String, i64>,
    pub lru_table: Vec<u16>,
}

pub fn state_path(data_dir: &Path) -> PathBuf {
    data_dir.join(STATE_FILE)
}

pub fn encode(state: &PersistentState) -> Vec<u8> {
    let n = state.static_range_oldest.len();
    let mut buf = Vec::with_capacity(36 + 12 * n + 2 * state.lru_table.len() + 20);
    buf.extend_from_slice(MAGIC);
    buf.extend_from_slice(&VERSION.to_le_bytes());
    buf.extend_from_slice(&state.cache_count.to_le_bytes());
    buf.extend_from_slice(&state.cache_size.to_le_bytes());
    buf.extend_from_slice(&state.lru_clear_pointer.to_le_bytes());
    buf.extend_from_slice(&(n as u32).to_le_bytes());

    let mut ranges: Vec<_> = state.static_range_oldest.iter().collect();
    ranges.sort();
    for (range, oldest) in ranges {
        let mut r = [b'0'; 4];
        r.copy_from_slice(&range.as_bytes()[..4]);
        buf.extend_from_slice(&r);
        buf.extend_from_slice(&oldest.to_le_bytes());
    }

    for v in &state.lru_table {
        buf.extend_from_slice(&v.to_le_bytes());
    }

    let digest = Sha1::digest(&buf);
    buf.extend_from_slice(&digest);
    buf
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

pub fn decode(bytes: &[u8], lru_len: usize) -> io::Result<PersistentState> {
    if bytes.len() < 36 + 20 {
        return Err(invalid("file too short"));
    }
    let (body, digest) = bytes.split_at(bytes.len() - 20);
    if Sha1::digest(body).as_slice() != digest {
        return Err(invalid("checksum mismatch"));
    }
    if &body[0..8] != MAGIC {
        return Err(invalid("bad magic"));
    }

    let u32_at = |o: usize| u32::from_le_bytes(body[o..o + 4].try_into().unwrap());
    let u64_at = |o: usize| u64::from_le_bytes(body[o..o + 8].try_into().unwrap());

    if u32_at(8) != VERSION {
        return Err(invalid("unsupported version"));
    }
    let cache_count = u64_at(12);
    let cache_size = u64_at(20);
    let lru_clear_pointer = u32_at(28);
    let n = u32_at(32) as usize;

    let expected = 36usize
        .checked_add(
            n.checked_mul(12)
                .ok_or_else(|| invalid("bad range count"))?,
        )
        .and_then(|x| x.checked_add(lru_len * 2))
        .ok_or_else(|| invalid("bad range count"))?;
    if body.len() != expected {
        return Err(invalid("unexpected length"));
    }
    if lru_clear_pointer as usize >= lru_len {
        return Err(invalid("lru_clear_pointer out of range"));
    }

    let mut static_range_oldest = HashMap::with_capacity(n);
    let mut o = 36;
    for _ in 0..n {
        let range = &body[o..o + 4];
        if !range.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(invalid("bad static range"));
        }
        let oldest = i64::from_le_bytes(body[o + 4..o + 12].try_into().unwrap());
        static_range_oldest.insert(String::from_utf8(range.to_vec()).unwrap(), oldest);
        o += 12;
    }

    let lru_table = body[o..]
        .chunks_exact(2)
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();

    Ok(PersistentState {
        cache_count,
        cache_size,
        lru_clear_pointer,
        static_range_oldest,
        lru_table,
    })
}

pub fn save(data_dir: &Path, state: &PersistentState) -> io::Result<()> {
    let path = state_path(data_dir);
    let tmp = path.with_extension("tmp");
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(&encode(state))?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &path)
}

pub fn load(data_dir: &Path, lru_len: usize) -> io::Result<PersistentState> {
    decode(&fs::read(state_path(data_dir))?, lru_len)
}

/// Removes the state file (and any leftover temp file and legacy Java files).
pub fn delete(data_dir: &Path) {
    let path = state_path(data_dir);
    let mut names: Vec<PathBuf> = vec![path.clone(), path.with_extension("tmp")];
    names.extend(LEGACY_JAVA_FILES.iter().map(|n| data_dir.join(n)));
    for p in names {
        if p.exists() {
            let _ = fs::remove_file(&p);
        }
    }
}

pub fn has_legacy_java_files(data_dir: &Path) -> bool {
    LEGACY_JAVA_FILES.iter().any(|n| data_dir.join(n).exists())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> PersistentState {
        let mut lru = vec![0u16; 64];
        lru[3] = 0x8001;
        lru[63] = 0xffff;
        PersistentState {
            cache_count: 42,
            cache_size: 123_456_789,
            lru_clear_pointer: 17,
            static_range_oldest: HashMap::from([
                ("abcd".to_string(), 1_700_000_000_000),
                ("0001".to_string(), -5),
            ]),
            lru_table: lru,
        }
    }

    #[test]
    fn roundtrip() {
        let s = sample();
        assert_eq!(decode(&encode(&s), 64).unwrap(), s);

        let dir = tempfile::tempdir().unwrap();
        save(dir.path(), &s).unwrap();
        assert_eq!(load(dir.path(), 64).unwrap(), s);
        delete(dir.path());
        assert!(!state_path(dir.path()).exists());
    }

    #[test]
    fn rejects_corruption() {
        let s = sample();
        let mut b = encode(&s);
        b[40] ^= 1;
        assert!(decode(&b, 64).is_err());

        let b = encode(&s);
        assert!(decode(&b[..b.len() - 1], 64).is_err());
        assert!(decode(&b, 32).is_err()); // wrong LRU size
        assert!(decode(b"garbage", 64).is_err());
    }
}
