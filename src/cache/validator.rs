//! Port of `hath.base.FileValidator`: reusable SHA-1 file checker.

use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use sha1::{Digest, Sha1};

use crate::tools::binary_to_hex as to_hex;

pub struct FileValidator {
    buffer: Vec<u8>,
}

impl Default for FileValidator {
    fn default() -> Self {
        Self::new()
    }
}

impl FileValidator {
    pub fn new() -> Self {
        FileValidator {
            buffer: vec![0u8; 65536],
        }
    }

    /// Returns whether the SHA-1 of the file at `path` equals `expected_sha1`
    /// (lowercase hex).
    pub fn validate_file(&mut self, path: &Path, expected_sha1: &str) -> io::Result<bool> {
        Ok(sha1_file_with(&mut self.buffer, path)? == expected_sha1)
    }
}

pub(crate) fn sha1_file_with(buffer: &mut [u8], path: &Path) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha1::new();
    loop {
        let n = match file.read(buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        hasher.update(&buffer[..n]);
    }
    Ok(to_hex(&hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_sha1() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("f");
        std::fs::write(&p, b"hello world").unwrap();
        let mut v = FileValidator::new();
        assert!(
            v.validate_file(&p, "2aae6c35c94fcfb415dbe95f408b9ce91ee846ed")
                .unwrap()
        );
        assert!(
            !v.validate_file(&p, "0000000000000000000000000000000000000000")
                .unwrap()
        );
        assert!(v.validate_file(&dir.path().join("missing"), "x").is_err());
    }
}
