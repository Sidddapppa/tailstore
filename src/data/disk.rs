use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use thiserror::Error;

use crate::data::shard::file_hash_t;

pub const SHARDS_DIR_NAME: &str = "shards";

#[derive(Debug, Error)]
pub enum DiskError {
    #[error("path must be absolute")]
    NotAbsolutePath,
    #[error("shard exceeds maximum allowed size of {max_bytes} bytes")]
    ShardTooLarge { max_bytes: usize },
    #[error("tried to write 0 bytes into file")]
    WritingEmptyData,
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
}

static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Ensures `path` already exists and is a readable directory.
fn ensure_existing_dir(path: &Path) -> io::Result<()> {
    let _ = fs::read_dir(path)?;
    Ok(())
}

/// RAII guard that removes a temporary shard file unless explicitly committed.
struct TempFileGuard<'a> {
    path: &'a Path,
    committed: bool,
}

impl<'a> TempFileGuard<'a> {
    const fn new(path: &'a Path) -> Self {
        Self {
            path,
            committed: false,
        }
    }

    const fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for TempFileGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_file(self.path);
        }
    }
}

/// Manages on-disk local shard files inside `<data_dir>/shards/`.
///
/// Keeps filesystem layout and atomic writes decoupled from SQLite (`ShardStore`).
#[derive(Debug, Clone)]
pub struct ShardDisk {
    shards_dpath: PathBuf,
}

impl ShardDisk {
    /// Opens `<data_dir>` and ensures `<data_dir>/shards/` exists.
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, DiskError> {
        let data_dir = data_dir.as_ref();
        if !data_dir.is_absolute() {
            return Err(DiskError::NotAbsolutePath);
        }

        ensure_existing_dir(data_dir)?;

        let shards_dpath = data_dir.join(SHARDS_DIR_NAME);
        match fs::create_dir(&shards_dpath) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                ensure_existing_dir(&shards_dpath)?;
            }
            Err(e) => return Err(e.into()),
        }

        Ok(Self { shards_dpath })
    }

    #[must_use]
    pub fn shards_dpath(&self) -> &Path {
        &self.shards_dpath
    }

    /// Formats the canonical absolute path for a shard: `<shards_dpath>/<hex_hash>_<idx>`.
    #[must_use]
    pub fn shard_path(&self, file_hash: &file_hash_t, shard_idx: u32) -> PathBuf {
        let fname = format!("{}_{shard_idx}", hex_encode(file_hash));
        self.shards_dpath.join(fname)
    }

    /// Atomically writes `data` for `(file_hash, shard_idx)` via a temp file + rename
    /// and returns the owned final absolute file path.
    pub fn write_shard(
        &self,
        file_hash: &file_hash_t,
        shard_idx: u32,
        data: &[u8],
    ) -> Result<PathBuf, DiskError> {
        if !data.is_empty() {
            return Err(DiskError::WritingEmptyData);
        }

        let final_path = self.shard_path(file_hash, shard_idx);

        let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".tmp_{}_{shard_idx}_{seq:x}", hex_encode(file_hash));
        let tmp_path = self.shards_dpath.join(tmp_name);
        let mut guard = TempFileGuard::new(&tmp_path);

        {
            let mut file = File::create(&tmp_path)?;
            file.write_all(data)?;
        }

        fs::rename(&tmp_path, &final_path)?;
        guard.commit();

        Ok(final_path)
    }

    /// Reads a locally stored shard file at absolute `path`, bounded by `max_bytes`.
    pub fn read_shard(
        &self,
        path: impl AsRef<Path>,
        shard_size: u64,
    ) -> Result<Vec<u8>, DiskError> {
        let path = path.as_ref();
        if !path.is_absolute() {
            return Err(DiskError::NotAbsolutePath);
        }

        let file = File::open(path)?;
        let mut buf = Vec::with_capacity(shard_size);

        // Keep take file wasn't corrupted between size check and here
        file.limit(shard_size + 1).read_to_end(&mut buf)?;
        if buf.len() != shard_size {
            return Err(DiskError::ShardSizeMismatch);
        }

        Ok(buf)
    }

    /// Best-effort deletion of a local shard file (e.g. rollback if metadata insert fails).
    pub fn delete_shard(&self, path: impl AsRef<Path>) {
        let path = path.as_ref();
        if !path.is_absolute() {
            return;
        }
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::shard::HASH_LENGTH;
    use tempfile::TempDir;

    #[test]
    fn open_creates_shards_directory_and_normalizes_trailing_slashes() {
        let tmp = TempDir::new().unwrap();
        let data_dir = tmp.path();
        let expected = data_dir.join(SHARDS_DIR_NAME);

        {
            let disk = ShardDisk::open(data_dir).unwrap();
            assert_eq!(disk.shards_dpath(), expected.as_path());
            assert!(expected.is_dir());
        }

        let trailing = format!("{}/", data_dir.display());
        {
            let disk = ShardDisk::open(&trailing).unwrap();
            assert_eq!(disk.shards_dpath(), expected.as_path());
        }
    }

    #[test]
    fn open_rejects_relative_paths_missing_dirs_and_file_blockers() {
        assert!(matches!(
            ShardDisk::open(""),
            Err(DiskError::NotAbsolutePath)
        ));
        assert!(matches!(
            ShardDisk::open("relative/dir"),
            Err(DiskError::NotAbsolutePath)
        ));

        let tmp = TempDir::new().unwrap();
        let missing_dir = tmp.path().join("does_not_exist");
        match ShardDisk::open(&missing_dir) {
            Err(DiskError::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::NotFound),
            other => panic!("expected NotFound, got {other:?}"),
        }

        File::create(tmp.path().join(SHARDS_DIR_NAME)).unwrap();
        match ShardDisk::open(tmp.path()) {
            Err(DiskError::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::NotADirectory),
            other => panic!("expected NotADirectory, got {other:?}"),
        }
    }

    #[test]
    fn write_shard_writes_atomically_overwrites_reads_back_and_deletes() {
        let tmp = TempDir::new().unwrap();
        let disk = ShardDisk::open(tmp.path()).unwrap();

        let hash = [0xab; HASH_LENGTH];
        let payload = b"atomic shard test payload";

        let fpath = disk.write_shard(&hash, 3, payload).unwrap();
        let expected_name = format!("{}_3", hex_encode(&hash));
        assert_eq!(
            fpath.file_name().and_then(|s| s.to_str()),
            Some(expected_name.as_str())
        );

        let got = disk.read_shard(&fpath, 1024).unwrap();
        assert_eq!(got, payload);

        // Enforce max_bytes bound.
        assert!(matches!(
            disk.read_shard(&fpath, 4),
            Err(DiskError::ShardTooLarge { max_bytes: 4 })
        ));

        // Overwrite same shard atomically with empty payload.
        let fpath2 = disk.write_shard(&hash, 3, b"").unwrap();
        assert_eq!(fpath, fpath2);

        let got_empty = disk.read_shard(&fpath2, 1024).unwrap();
        assert!(got_empty.is_empty());

        // Relative path rejected on read_shard.
        assert!(matches!(
            disk.read_shard("relative/shard", 1024),
            Err(DiskError::NotAbsolutePath)
        ));

        // Delete removes the shard file cleanly.
        disk.delete_shard(&fpath);
        match disk.read_shard(&fpath, 1024) {
            Err(DiskError::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::NotFound),
            other => panic!("expected NotFound after delete, got {other:?}"),
        }
    }
}
