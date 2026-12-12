//! Port of `hath.base.HVFile`: identifies a cached file by its fileid
//! (`<sha1>-<size>[-<xres>-<yres>]-<type>`).

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use super::validator::FileValidator;

const VALID_TYPES: [&str; 8] = ["jpg", "png", "gif", "mp4", "wbm", "wbp", "avf", "jxl"];

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HVFile {
    hash: String,
    size: u32,
    xres: u32,
    yres: u32,
    file_type: String,
}

impl HVFile {
    /// Path of this file inside the cache directory: `<cache>/<h0h1>/<h2h3>/<fileid>`.
    pub fn local_path(&self, cache_dir: &Path) -> PathBuf {
        cache_dir
            .join(&self.hash[0..2])
            .join(&self.hash[2..4])
            .join(self.fileid())
    }

    pub fn mime_type(&self) -> &'static str {
        match self.file_type.as_str() {
            "jpg" => "image/jpeg",
            "png" => "image/png",
            "gif" => "image/gif",
            "mp4" => "video/mp4",
            "wbm" => "video/webm",
            "wbp" => "image/webp",
            "avf" => "image/avif",
            "jxl" => "image/jxl",
            _ => "application/octet-stream",
        }
    }

    pub fn fileid(&self) -> String {
        if self.xres > 0 {
            format!(
                "{}-{}-{}-{}-{}",
                self.hash, self.size, self.xres, self.yres, self.file_type
            )
        } else {
            format!("{}-{}-{}", self.hash, self.size, self.file_type)
        }
    }

    pub fn hash(&self) -> &str {
        &self.hash
    }

    pub fn size(&self) -> u32 {
        self.size
    }

    pub fn file_type(&self) -> &str {
        &self.file_type
    }

    /// The four-hex-digit static range this file belongs to.
    pub fn static_range(&self) -> &str {
        &self.hash[0..4]
    }

    /// Equivalent to the two regular expressions in the Java version:
    /// `^[a-f0-9]{40}-[0-9]{1,10}-[0-9]{1,5}-[0-9]{1,5}-(type)$` or
    /// `^[a-f0-9]{40}-[0-9]{1,10}-(type)$`.
    pub fn is_valid_fileid(fileid: &str) -> bool {
        let parts: Vec<&str> = fileid.split('-').collect();
        let digits = |s: &str, max: usize| {
            !s.is_empty() && s.len() <= max && s.bytes().all(|b| b.is_ascii_digit())
        };
        let hash_ok =
            |s: &str| s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        let type_ok = |s: &str| VALID_TYPES.contains(&s);

        match parts.as_slice() {
            [h, size, t] => hash_ok(h) && digits(size, 10) && type_ok(t),
            [h, size, x, y, t] => {
                hash_ok(h) && digits(size, 10) && digits(x, 5) && digits(y, 5) && type_ok(t)
            }
            _ => false,
        }
    }

    pub fn from_fileid(fileid: &str) -> Option<HVFile> {
        if !Self::is_valid_fileid(fileid) {
            tracing::warn!("Invalid fileid \"{fileid}\"");
            return None;
        }

        let parts: Vec<&str> = fileid.split('-').collect();
        let parse = || -> Result<HVFile, std::num::ParseIntError> {
            // Java parses size with Integer.parseInt, which rejects values above i32::MAX.
            let size: i32 = parts[1].parse()?;
            let (xres, yres, file_type) = if parts.len() == 3 {
                (0, 0, parts[2])
            } else {
                (parts[2].parse()?, parts[3].parse()?, parts[4])
            };
            Ok(HVFile {
                hash: parts[0].to_string(),
                size: size as u32,
                xres,
                yres,
                file_type: file_type.to_string(),
            })
        };

        match parse() {
            Ok(f) => Some(f),
            Err(e) => {
                tracing::warn!("Failed to parse fileid \"{fileid}\" : {e}");
                None
            }
        }
    }

    /// Builds an `HVFile` from a file on disk, checking that its length matches the
    /// fileid and, if a validator is given, that its SHA-1 matches.
    pub fn from_file(path: &Path, validator: Option<&mut FileValidator>) -> Option<HVFile> {
        let meta = fs::metadata(path).ok()?;
        let fileid = path.file_name()?.to_str()?;
        let hv = Self::from_fileid(fileid)?;

        if meta.len() != hv.size as u64 {
            return None;
        }

        if let Some(v) = validator {
            match v.validate_file(path, &fileid[0..40]) {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => {
                    tracing::warn!(
                        "Warning: Encountered IO error computing the hash value of {}: {e}",
                        path.display()
                    );
                    return None;
                }
            }
        }

        Some(hv)
    }
}

impl fmt::Display for HVFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.fileid())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const H: &str = "0123456789abcdef0123456789abcdef01234567";

    #[test]
    fn parses_both_fileid_forms() {
        let a = HVFile::from_fileid(&format!("{H}-1234-jpg")).unwrap();
        assert_eq!(a.size(), 1234);
        assert_eq!(a.fileid(), format!("{H}-1234-jpg"));
        assert_eq!(a.mime_type(), "image/jpeg");
        assert_eq!(a.static_range(), "0123");

        let b = HVFile::from_fileid(&format!("{H}-99-800-600-wbp")).unwrap();
        assert_eq!(b.fileid(), format!("{H}-99-800-600-wbp"));
        assert_eq!(b.mime_type(), "image/webp");
        assert_eq!(
            b.local_path(Path::new("/c")),
            PathBuf::from(format!("/c/01/23/{H}-99-800-600-wbp"))
        );
    }

    #[test]
    fn rejects_invalid_fileids() {
        for bad in [
            format!("{H}-1234-bmp"),
            format!("{}-1234-jpg", H.to_uppercase()),
            format!("{H}-12345678901-jpg"),
            format!("{H}-1-123456-1-jpg"),
            format!("{H}--jpg"),
            format!("{H}-1-2-jpg"),
            format!("{H}-1-jpg-"),
            format!("{H}-9999999999-jpg"), // overflows i32 like Integer.parseInt
            "short-1-jpg".to_string(),
        ] {
            assert!(HVFile::from_fileid(&bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn from_file_checks_size_and_hash() {
        let dir = tempfile::tempdir().unwrap();
        let data = b"hello world";
        let sha = "2aae6c35c94fcfb415dbe95f408b9ce91ee846ed";
        let p = dir.path().join(format!("{sha}-{}-png", data.len()));
        fs::write(&p, data).unwrap();

        let mut v = FileValidator::new();
        assert!(HVFile::from_file(&p, Some(&mut v)).is_some());

        let wrong = dir.path().join(format!("{H}-{}-png", data.len()));
        fs::write(&wrong, data).unwrap();
        assert!(HVFile::from_file(&wrong, None).is_some());
        assert!(HVFile::from_file(&wrong, Some(&mut v)).is_none());

        let bad_size = dir.path().join(format!("{sha}-5-png"));
        fs::write(&bad_size, data).unwrap();
        assert!(HVFile::from_file(&bad_size, None).is_none());
    }
}
