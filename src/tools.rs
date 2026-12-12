//! Port of `hath.base.Tools`: small file and hashing helpers.

use std::collections::HashMap;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use sha1::{Digest, Sha1};

/// Makes sure `dir` exists as a directory. A plain file in its place is deleted first.
pub fn check_and_create_dir(dir: impl AsRef<Path>) -> io::Result<PathBuf> {
    let dir = dir.as_ref();

    if dir.is_file() {
        let _ = fs::remove_file(dir);
    }

    if !dir.is_dir() {
        fs::create_dir_all(dir).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "Could not create directory {}; check permissions and I/O errors.",
                    dir.display()
                ),
            )
        })?;
    }

    Ok(dir.to_path_buf())
}

/// Reads a whole file as text. Invalid UTF-8 is replaced rather than rejected.
pub fn get_string_file_contents(file: impl AsRef<Path>) -> io::Result<String> {
    let bytes = fs::read(file)?;
    Ok(match String::from_utf8(bytes) {
        Ok(s) => s,
        Err(e) => String::from_utf8_lossy(e.as_bytes()).into_owned(),
    })
}

/// Writes `content` to `file` as UTF-8, replacing what was there.
pub fn put_string_file_contents(file: impl AsRef<Path>, content: &str) -> io::Result<()> {
    fs::write(file, content)
}

/// Lists the entries of `dir` sorted by path, or `None` if it cannot be read.
pub fn list_sorted_files(dir: impl AsRef<Path>) -> Option<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .collect();
    files.sort();
    Some(files)
}

/// Parses `k1=v1;k2=v2` strings as sent by the server.
pub fn parse_additional(additional: &str) -> HashMap<String, String> {
    let mut table = HashMap::new();

    for kv_pair in additional.trim().split(';') {
        // you cannot get k=v with less than a three-characters string
        if kv_pair.chars().count() > 2 {
            match kv_pair.trim().split_once('=') {
                Some((k, v)) => {
                    table.insert(k.trim().to_string(), v.trim().to_string());
                }
                None => tracing::warn!("Invalid kvPair: {kv_pair}"),
            }
        }
    }

    table
}

/// Lower-case hex SHA-1 of the string's UTF-8 bytes.
pub fn sha1_hex(s: &str) -> String {
    binary_to_hex(&Sha1::digest(s.as_bytes()))
}

/// Lower-case hex SHA-1 of a file's contents, or `None` (with a warning) if it cannot be read.
pub fn sha1_hex_file(file: impl AsRef<Path>) -> Option<String> {
    let file = file.as_ref();
    let result = (|| -> io::Result<String> {
        let mut f = fs::File::open(file)?;
        let mut hasher = Sha1::new();
        let mut buf = vec![0u8; 65536];
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(binary_to_hex(&hasher.finalize()))
    })();

    match result {
        Ok(h) => Some(h),
        Err(e) => {
            tracing::warn!(
                "Failed to calculate SHA-1 hash of file {}: {}",
                file.display(),
                e
            );
            None
        }
    }
}

/// Lower-case hex encoding.
pub fn binary_to_hex(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(data.len() * 2);
    for b in data {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0xf) as usize] as char);
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_of_known_strings() {
        assert_eq!(sha1_hex(""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(sha1_hex("abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
    }

    #[test]
    fn sha1_of_file_matches_string() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("f");
        put_string_file_contents(&p, "abc").unwrap();
        assert_eq!(sha1_hex_file(&p).as_deref(), Some(sha1_hex("abc").as_str()));
        assert_eq!(sha1_hex_file(dir.path().join("missing")), None);
    }

    #[test]
    fn hex_pads_small_bytes() {
        assert_eq!(binary_to_hex(&[0x00, 0x0f, 0xa0, 0xff]), "000fa0ff");
    }

    #[test]
    fn parse_additional_matches_java() {
        let t = parse_additional(" a=1; bb = 2 ;x;;c=d=e; ");
        assert_eq!(t.get("a").map(String::as_str), Some("1"));
        assert_eq!(t.get("bb").map(String::as_str), Some("2"));
        assert_eq!(t.get("c").map(String::as_str), Some("d=e"));
        assert_eq!(t.len(), 3);
        assert!(parse_additional("").is_empty());
    }

    #[test]
    fn check_and_create_dir_replaces_file() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("sub");
        fs::write(&p, "x").unwrap();
        check_and_create_dir(&p).unwrap();
        assert!(p.is_dir());
        check_and_create_dir(p.join("a/b")).unwrap();
        assert!(p.join("a/b").is_dir());
    }

    #[test]
    fn sorted_listing() {
        let dir = tempfile::tempdir().unwrap();
        for n in ["c", "a", "b"] {
            fs::write(dir.path().join(n), "").unwrap();
        }
        let names: Vec<_> = list_sorted_files(dir.path())
            .unwrap()
            .iter()
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["a", "b", "c"]);
        assert!(list_sorted_files(dir.path().join("nope")).is_none());
    }
}
