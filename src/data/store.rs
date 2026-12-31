use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, OptionalExtension as _, TransactionBehavior, params};
use thiserror::Error;

use crate::data::shard::{file_hash_t, FileMetadata, ShardCounts};

const DB_FILE_NAME: &str = "store.db";

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("path must be absolute")]
    NotAbsolutePath,
    #[error("integer value out of SQLite signed 64-bit range")]
    IntegerOverflow,
    #[error("attempted to connect to database without initializing")]
    DBNotInitialized,
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
}

fn u64_to_sql(value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::IntegerOverflow)
}

fn sql_to_u64(col_idx: usize, value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(col_idx, value))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardKind {
    Local,
    Remote,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardLocation {
    pub idx: u32,
    pub uri: String,
    pub kind: ShardKind,
    pub remote_queue: bool,
}

/// Complete record for a file owned by this node: its metadata and all known shard locations
/// sorted by `idx` ascending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRecord {
    pub metadata: FileMetadata,
    pub shards: Vec<ShardLocation>,
}

/// Parameters for storing or updating a locally held shard entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalShard<'a> {
    pub file_hash: &'a file_hash_t,
    pub idx: u32,
    pub uri: &'a str,
    pub owned: bool,
    pub remote_queue_uri: &'a str,
    pub shard_size: u64,
}

const GET_FILE_METADATA_SQL: &str = r"
SELECT
    hash, key, file_path,
    original_size, shard_size,
    data_count, parity_count
FROM files
WHERE hash = ?1;
";

const GET_OWNED_SHARDS_SQL: &str = r"
SELECT idx, uri, 0 AS is_remote, remote_queue
FROM local_shards
WHERE file_hash = ?1 AND owned = 1
UNION ALL
SELECT idx, uri, 1 AS is_remote, 0 AS remote_queue
FROM remote_shards
WHERE file_hash = ?1
ORDER BY idx ASC;
";

const GET_UNOWNED_SHARDS_SQL: &str = r"
SELECT idx, uri, 0 AS is_remote, remote_queue
FROM local_shards
WHERE file_hash = ?1 AND owned = 0
ORDER BY idx ASC;
";

fn configure_connection(conn: &Connection) -> Result<(), StoreError> {
    // Set busy_timeout before running any SQL/PRAGMA statements so concurrent
    // connections wait instead of failing immediately with SQLITE_BUSY during open/WAL init.
    conn.busy_timeout(Duration::from_millis(5000))?;
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA synchronous = NORMAL;",
    )?;
    Ok(())
}

/// Persistent SQLite metadata store (`<data_dir>/store.db`).
#[derive(Debug, Clone)]
pub struct ShardStore {
    conn: Option<Connection>,
    db_path: PathBuf,
}

impl ShardStore {
    /// Opens or initializes `<data_dir>/store.db` in WAL mode and ensures all tables exist.
    ///
    /// Recommended writable directories for `data_dir`:
    /// - Linux:   `$XDG_DATA_HOME/<app>/` (fallback: `~/.local/share/<app>/`)
    /// - Windows: `%LOCALAPPDATA%\<app>\`
    /// - Android: `context.getFilesDir()` or `context.getDatabasePath(...)`
    /// - iOS:     `Application Support/<app>/`
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, StoreError> {
        let data_dir = data_dir.as_ref();
        if !data_dir.is_absolute() {
            return Err(StoreError::NotAbsolutePath);
        }

        // Verify `data_dir` exists and is a directory.
        let _ = fs::read_dir(data_dir)?;
        let db_path = data_dir.join(DB_FILE_NAME);

        let conn = Connection::open_with_flags(
            &db_path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;

        configure_connection(&conn)?;

        let _: String = conn.query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))?;

        conn.execute_batch(
            r"
            CREATE TABLE IF NOT EXISTS files (
                hash BLOB NOT NULL,
                key BLOB NOT NULL,
                file_path TEXT NOT NULL,
                original_size INTEGER NOT NULL,
                shard_size INTEGER NOT NULL,
                data_count INTEGER NOT NULL,
                parity_count INTEGER NOT NULL,
                created_at INTEGER NOT NULL DEFAULT (unixepoch()),
                PRIMARY KEY (hash)
            );

            CREATE TABLE IF NOT EXISTS local_shards (
                file_hash BLOB NOT NULL,
                idx INTEGER NOT NULL,
                uri TEXT NOT NULL,
                owned INTEGER NOT NULL CHECK (owned IN (0, 1)),
                remote_queue_uri TEXT CHECK,
                shard_size INTEGER NOT NULL,
                created_at INTEGER NOT NULL DEFAULT (unixepoch()),
                PRIMARY KEY (file_hash, idx)
            );

            CREATE TABLE IF NOT EXISTS remote_shards (
                file_hash BLOB NOT NULL,
                idx INTEGER NOT NULL,
                uri TEXT NOT NULL,
                created_at INTEGER NOT NULL DEFAULT (unixepoch()),
                PRIMARY KEY (file_hash, idx)
            );
            ",
        )?;

        Ok(Self { None, db_path })
    }

    #[must_use]
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Opens a new read-write connection to the initialized database.
    pub fn connect(&mut self) -> Result<ShardStore, StoreError> {
        if self.conn.is_none() {
            self.conn = Connection::open_with_flags(
                &self.db_path,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            configure_connection(&self.conn)?;
        } else {
            return Err(StoreError::DBNotInitialized);
        }
    }

    /// Inserts or updates a file metadata record.
    pub fn store_file(&mut self, metadata: &FileMetadata) -> Result<(), StoreError> {
        let original_size = u64_to_sql(metadata.original_size)?;
        let shard_size = u64_to_sql(metadata.shard_size)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            r"
            INSERT INTO files (
                hash, key, file_path,
                original_size, shard_size,
                data_count, parity_count
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(hash) DO UPDATE SET
                key = excluded.key,
                file_path = excluded.file_path,
                original_size = excluded.original_size,
                shard_size = excluded.shard_size,
                data_count = excluded.data_count,
                parity_count = excluded.parity_count;
            ",
            params![
                metadata.hash,
                metadata.key,
                metadata.file_uri,
                original_size,
                shard_size,
                metadata.shard_counts.data,
                metadata.shard_counts.parity,
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Inserts or updates a local shard record; if `shard.owned` is true, removes any
    /// matching row in `remote_shards`.
    pub fn store_local_shard(&mut self, shard: &LocalShard<'_>) -> Result<(), StoreError> {
        let shard_size = u64_to_sql(shard.shard_size)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            r"
            INSERT INTO local_shards (
                file_hash, idx, uri, owned, remote_queue, shard_size
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
            ON CONFLICT(file_hash, idx) DO UPDATE SET
                uri = excluded.uri,
                owned = excluded.owned,
                remote_queue = excluded.remote_queue,
                shard_size = excluded.shard_size;
            ",
            params![
                shard.file_hash,
                shard.idx,
                shard.uri,
                shard.owned,
                shard.remote_queue,
                shard_size,
            ],
        )?;

        if shard.owned {
            tx.execute(
                "DELETE FROM remote_shards WHERE file_hash = ?1 AND idx = ?2;",
                params![shard.file_hash, shard.idx],
            )?;
        }

        tx.commit()?;
        Ok(())
    }

    /// Inserts or updates a remote shard record and removes any corresponding `local_shards` row
    /// (promoting a previously queued local shard to remote).
    pub fn store_remote_shard(
        &mut self,
        file_hash: &file_hash_t,
        shard_idx: u32,
        uri: &str,
    ) -> Result<(), StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            r"
            INSERT INTO remote_shards (
                file_hash, idx, uri
            ) VALUES (?1, ?2, ?3)
            ON CONFLICT(file_hash, idx) DO UPDATE SET
                uri = excluded.uri;
            ",
            params![file_hash, shard_idx, uri],
        )?;

        // Promote out of local_shards if this shard was previously queued locally.
        tx.execute(
            "DELETE FROM local_shards WHERE file_hash = ?1 AND idx = ?2;",
            params![file_hash, shard_idx],
        )?;

        tx.commit()?;
        Ok(())
    }

    /// Returns the stored metadata and all owned shard locations (local + remote, sorted by `idx`
    /// ascending) for `hash`, or `None` if no `files` record exists for it.
    pub fn get_owned_file(&self, hash: &file_hash_t) -> Result<Option<FileRecord>, StoreError> {
        let metadata = self
            .conn
            .query_row(GET_FILE_METADATA_SQL, [hash], |row| {
                Ok(FileMetadata {
                    hash: row.get(0)?,
                    key: row.get(1)?,
                    file_uri: row.get(2)?,
                    original_size: sql_to_u64(3, row.get(3)?)?,
                    shard_size: sql_to_u64(4, row.get(4)?)?,
                    shard_counts: ShardCounts {
                        data: row.get(5)?,
                        parity: row.get(6)?,
                    },
                })
            })
            .optional()?;

        let Some(metadata) = metadata else {
            return Ok(None);
        };

        let mut stmt = self.conn.prepare(GET_OWNED_SHARDS_SQL)?;
        let shards = stmt
            .query_map(params![hash], map_shard_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        Ok(Some(FileRecord { metadata, shards }))
    }

    /// Returns all unowned local shard entries stored on behalf of peers for `hash`,
    /// sorted by `idx` ascending.
    pub fn get_unowned_shards(&self, hash: &file_hash_t) -> Result<Vec<ShardLocation>, StoreError> {
        let mut stmt = self.conn.prepare(GET_UNOWNED_SHARDS_SQL)?;
        let shards = stmt
            .query_map([hash], map_shard_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(shards)
    }

    /// Looks up the local URI for `(file_hash, idx)` in `local_shards`.
    pub fn get_shard_uri(
        &self,
        file_hash: &file_hash_t,
        idx: u32,
    ) -> Result<Option<String>, StoreError> {
        let uri = self
            .conn
            .query_row(
                "SELECT uri FROM local_shards WHERE file_hash = ?1 AND idx = ?2;",
                params![file_hash, idx],
                |row| row.get(0),
            )
            .optional()?;
        Ok(uri)
    }

    /// Computes total bytes currently stored locally by summing `shard_size` in `local_shards`.
    #[must_use]
    pub fn used_bytes(&self) -> u64 {
        self.conn
            .query_row(
                "SELECT COALESCE(SUM(shard_size), 0) FROM local_shards;",
                [],
                |row| sql_to_u64(0, row.get(0)?),
            )
            .unwrap_or(0)
    }

    /// Deletes `hash` indexed from `files`
    pub fn delete_file(&self, hash: &file_hash_t) -> Result<(), StoreError> {
        self.conn
            .execute("DELETE FROM files WHERE hash = ?1;", [hash])?;
        Ok(())
    }

    /// Deletes `(hash, idx)` indexed row from `local_shards`
    pub fn delete_local_shard(&self, hash: &file_hash_t, idx: u32) -> Result<(), StoreError> {
        self.conn.execute(
            "DELETE FROM local_shards WHERE file_hash = ?1 AND idx = ?2;",
            params![hash, idx],
        )?;
        Ok(())
    }

    /// Deletes `(hash, idx)` indexed row from `remote_shards`
    pub fn delete_remote_shard(&self, hash: &file_hash_t, idx: u32) -> Result<(), StoreError> {
        self.conn.execute(
            "DELETE FROM remote_shards WHERE file_hash = ?1 AND idx = ?2;",
            params![hash, idx],
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) const fn raw_conn(&self) -> &Connection {
        &self.conn
    }
}

fn map_shard_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ShardLocation> {
    let idx: u32 = row.get(0)?;
    let uri: String = row.get(1)?;
    let is_remote: bool = row.get(2)?;
    let remote_queue: bool = row.get(3)?;
    Ok(ShardLocation {
        idx,
        uri,
        kind: if is_remote {
            ShardKind::Remote
        } else {
            ShardKind::Local
        },
        remote_queue,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::disk::ShardDisk;
    use crate::data::shard::{self, HASH_LENGTH, KEY_LENGTH, ShardedFile, align_shard_size};
    use std::fs::File;
    use std::io::Write as _;
    use std::thread;
    use tempfile::TempDir;

    fn make_metadata(
        hash_seed: u8,
        key_seed: u8,
        file_path: &str,
        original_size: u64,
        shard_size: u64,
        data_count: u32,
        parity_count: u32,
    ) -> FileMetadata {
        let mut hash = [0u8; HASH_LENGTH];
        let mut key = [0u8; KEY_LENGTH];
        for (i, b) in hash.iter_mut().enumerate() {
            *b = hash_seed.wrapping_add(i as u8);
        }
        for (i, b) in key.iter_mut().enumerate() {
            *b = key_seed.wrapping_add(i as u8);
        }
        FileMetadata {
            file_uri: file_path.to_owned(),
            key,
            hash,
            original_size,
            shard_size,
            shard_counts: ShardCounts {
                data: data_count,
                parity: parity_count,
            },
        }
    }

    fn test_shard_size(file_size: u64, shard_counts: ShardCounts) -> u64 {
        let raw = if file_size == 0 {
            1
        } else {
            file_size.div_ceil(u64::from(shard_counts.data))
        };
        align_shard_size(raw)
    }

    fn test_persist_sharded_file(
        store_conn: &mut ShardStore,
        shard_disk: &ShardDisk,
        sharded: &ShardedFile,
        remote_queue: &[bool],
    ) {
        let all = sharded.all_shards();
        assert_eq!(all.len(), remote_queue.len());
        store_conn.store_file(sharded.metadata()).unwrap();

        for (shard_idx, shard_bytes) in all.enumerate() {
            let idx = u32::try_from(shard_idx).unwrap();
            let shard_fpath = shard_disk
                .write_shard(&sharded.metadata().hash, idx, shard_bytes)
                .unwrap();
            store_conn
                .store_local_shard(&LocalShard {
                    file_hash: &sharded.metadata().hash,
                    idx,
                    uri: shard_fpath.to_str().unwrap(),
                    owned: true,
                    remote_queue: remote_queue[shard_idx],
                    shard_size: shard_bytes.len() as u64,
                })
                .unwrap();
        }
    }

    #[test]
    fn open_configures_pragmas_and_enforces_schema() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();

        assert!(tmp.path().join(DB_FILE_NAME).is_file());

        let conn = store.connect().unwrap();
        let fk: i64 = conn
            .raw_conn()
            .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 1);

        let sync_mode: i64 = conn
            .raw_conn()
            .query_row("PRAGMA synchronous;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sync_mode, 1); // NORMAL == 1

        let journal_mode: String = conn
            .raw_conn()
            .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(journal_mode, "wal");

        // CHECK constraints reject owned/remote_queue outside {0, 1}.
        let dummy_hash = [0xaa_u8; HASH_LENGTH];
        let err1 = conn.raw_conn().execute(
            "INSERT INTO local_shards (file_hash, idx, uri, owned, remote_queue, shard_size) VALUES (?1, ?2, ?3, ?4, ?5, ?6);",
            params![dummy_hash, 0i64, "file:/shards/a_0.shard", 2i64, 0i64, 128i64],
        );
        assert!(err1.is_err());

        let err2 = conn.raw_conn().execute(
            "INSERT INTO local_shards (file_hash, idx, uri, owned, remote_queue, shard_size) VALUES (?1, ?2, ?3, ?4, ?5, ?6);",
            params![dummy_hash, 1i64, "file:/shards/a_1.shard", 1i64, 2i64, 128i64],
        );
        assert!(err2.is_err());
    }

    #[test]
    fn open_fails_when_data_dir_missing_file_or_relative() {
        assert!(matches!(
            ShardStore::open(""),
            Err(StoreError::NotAbsolutePath)
        ));
        assert!(matches!(
            ShardStore::open("relative/data_dir"),
            Err(StoreError::NotAbsolutePath)
        ));
        assert!(matches!(
            ShardStore::open("./data_dir"),
            Err(StoreError::NotAbsolutePath)
        ));

        let tmp = TempDir::new().unwrap();
        let missing = tmp.path().join("does_not_exist");
        match ShardStore::open(&missing) {
            Err(StoreError::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::NotFound),
            other => panic!("expected NotFound, got {other:?}"),
        }

        let file_path = tmp.path().join("not_a_dir");
        File::create(&file_path).unwrap();
        match ShardStore::open(&file_path) {
            Err(StoreError::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::NotADirectory),
            other => panic!("expected NotADirectory, got {other:?}"),
        }
    }

    #[test]
    fn open_and_connect_normalize_trailing_slashes() {
        let tmp = TempDir::new().unwrap();
        let trailing = format!("{}/", tmp.path().display());
        let store = ShardStore::open(&trailing).unwrap();
        let conn = store.connect().unwrap();
        assert_eq!(conn.used_bytes(), 0);
    }

    #[test]
    fn store_shard_and_get_records_sort_filter_and_return_metadata() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let meta = make_metadata(0x10, 0x20, "/data/photos/trip.jpg", 4096, 1024, 4, 2);

        assert_eq!(conn.get_owned_file(&meta.hash).unwrap(), None);

        conn.store_file(&meta).unwrap();

        conn.store_remote_shard(&meta.hash, 5, "100.64.0.5")
            .unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &meta.hash,
            idx: 1,
            uri: "/shards/queued_trip_1",
            owned: true,
            remote_queue: true,
            shard_size: 1024,
        })
        .unwrap();
        conn.store_remote_shard(&meta.hash, 3, "100.64.0.3")
            .unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &meta.hash,
            idx: 0,
            uri: "/shards/trip_0",
            owned: true,
            remote_queue: false,
            shard_size: 1024,
        })
        .unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &meta.hash,
            idx: 4,
            uri: "/shards/unowned_trip_4",
            owned: false,
            remote_queue: false,
            shard_size: 512,
        })
        .unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &meta.hash,
            idx: 2,
            uri: "/shards/unowned_trip_2",
            owned: false,
            remote_queue: true,
            shard_size: 512,
        })
        .unwrap();

        // Only local_shards count towards used_bytes (1024 + 1024 + 512 + 512 = 3072).
        assert_eq!(conn.used_bytes(), 3072);
        assert_eq!(
            conn.get_shard_uri(&meta.hash, 0).unwrap().as_deref(),
            Some("/shards/trip_0")
        );
        assert_eq!(conn.get_shard_uri(&meta.hash, 3).unwrap(), None);

        let record = conn.get_owned_file(&meta.hash).unwrap().unwrap();
        assert_eq!(record.metadata, meta);
        assert_eq!(
            record.shards,
            vec![
                ShardLocation {
                    idx: 0,
                    uri: "/shards/trip_0".into(),
                    kind: ShardKind::Local,
                    remote_queue: false,
                },
                ShardLocation {
                    idx: 1,
                    uri: "/shards/queued_trip_1".into(),
                    kind: ShardKind::Local,
                    remote_queue: true,
                },
                ShardLocation {
                    idx: 3,
                    uri: "100.64.0.3".into(),
                    kind: ShardKind::Remote,
                    remote_queue: false,
                },
                ShardLocation {
                    idx: 5,
                    uri: "100.64.0.5".into(),
                    kind: ShardKind::Remote,
                    remote_queue: false,
                },
            ]
        );

        let unowned = conn.get_unowned_shards(&meta.hash).unwrap();
        assert_eq!(
            unowned,
            vec![
                ShardLocation {
                    idx: 2,
                    uri: "/shards/unowned_trip_2".into(),
                    kind: ShardKind::Local,
                    remote_queue: true,
                },
                ShardLocation {
                    idx: 4,
                    uri: "/shards/unowned_trip_4".into(),
                    kind: ShardKind::Local,
                    remote_queue: false,
                },
            ]
        );
    }

    #[test]
    fn store_shard_upserts_and_promotes_to_remote() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let initial = make_metadata(0x30, 0x40, "/local/v1.bin", 1000, 256, 4, 2);
        conn.store_file(&initial).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &initial.hash,
            idx: 2,
            uri: "/shards/v1_2",
            owned: true,
            remote_queue: true,
            shard_size: 256,
        })
        .unwrap();
        assert_eq!(conn.used_bytes(), 256);

        let updated = make_metadata(0x30, 0x55, "/local/v2.bin", 2048, 512, 5, 3);
        conn.store_file(&updated).unwrap();
        conn.store_remote_shard(&updated.hash, 2, "100.64.0.2")
            .unwrap();
        assert_eq!(conn.used_bytes(), 0);

        let rec = conn.get_owned_file(&updated.hash).unwrap().unwrap();
        assert_eq!(rec.metadata, updated);
        assert_eq!(rec.shards.len(), 1);
        assert_eq!(rec.shards[0].idx, 2);
        assert_eq!(rec.shards[0].uri, "100.64.0.2");
        assert_eq!(rec.shards[0].kind, ShardKind::Remote);
        assert!(!rec.shards[0].remote_queue);
    }

    #[test]
    fn isolates_multiple_files_and_delete_file_only_removes_matching_hash() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let file_a = make_metadata(0x01, 0x11, "/files/a.dat", 500, 128, 4, 2);
        let file_b = make_metadata(0x02, 0x22, "/files/b.dat", 900, 300, 3, 1);

        conn.store_file(&file_a).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &file_a.hash,
            idx: 0,
            uri: "/shards/a_0",
            owned: true,
            remote_queue: false,
            shard_size: 128,
        })
        .unwrap();
        conn.store_remote_shard(&file_a.hash, 1, "100.64.1.1")
            .unwrap();
        conn.store_remote_shard(&file_a.hash, 4, "100.64.1.4")
            .unwrap();

        conn.store_file(&file_b).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &file_b.hash,
            idx: 0,
            uri: "/shards/b_0",
            owned: true,
            remote_queue: false,
            shard_size: 300,
        })
        .unwrap();
        conn.store_remote_shard(&file_b.hash, 2, "100.64.2.2")
            .unwrap();

        // Deleting a non-existent hash is a safe no-op.
        conn.delete_file(&[0xff; HASH_LENGTH]).unwrap();

        // Delete file_a and confirm file_b is unaffected.
        conn.delete_file(&file_a.hash).unwrap();
        assert_eq!(conn.get_owned_file(&file_a.hash).unwrap(), None);

        let b_after = conn.get_owned_file(&file_b.hash).unwrap().unwrap();
        assert_eq!(b_after.shards.len(), 2);
        assert_eq!(b_after.shards[0].uri, "/shards/b_0");
        assert_eq!(b_after.shards[1].uri, "100.64.2.2");

        // Deleting file_a again is idempotent, and re-storing works.
        conn.delete_file(&file_a.hash).unwrap();
        conn.store_file(&file_a).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &file_a.hash,
            idx: 3,
            uri: "/shards/a_3",
            owned: true,
            remote_queue: true,
            shard_size: 128,
        })
        .unwrap();

        let a_restored = conn.get_owned_file(&file_a.hash).unwrap().unwrap();
        assert_eq!(a_restored.shards.len(), 4);
        assert_eq!(a_restored.shards[0].uri, "/shards/a_0");
        assert_eq!(a_restored.shards[1].uri, "100.64.1.1");
        assert_eq!(a_restored.shards[2].uri, "/shards/a_3");
        assert_eq!(a_restored.shards[3].uri, "100.64.1.4");
    }

    #[test]
    fn delete_local_and_remote_shards() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let file = make_metadata(0x60, 0x70, "/del.bin", 512, 128, 2, 1);
        conn.store_file(&file).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &file.hash,
            idx: 0,
            uri: "/shards/d_0",
            owned: true,
            remote_queue: false,
            shard_size: 128,
        })
        .unwrap();
        conn.store_remote_shard(&file.hash, 1, "100.64.0.1")
            .unwrap();

        conn.delete_local_shard(&file.hash, 0).unwrap();
        assert_eq!(conn.used_bytes(), 0);
        let rec = conn.get_owned_file(&file.hash).unwrap().unwrap();
        assert_eq!(rec.shards.len(), 1);
        assert_eq!(rec.shards[0].idx, 1);

        conn.delete_remote_shard(&file.hash, 1).unwrap();
        let rec = conn.get_owned_file(&file.hash).unwrap().unwrap();
        assert!(rec.shards.is_empty());
    }

    #[test]
    fn persists_data_across_reopen() {
        let tmp = TempDir::new().unwrap();
        let file = make_metadata(0x70, 0x80, "/data/archive.tar", 8192, 2048, 4, 2);

        {
            let store = ShardStore::open(tmp.path()).unwrap();
            let mut conn = store.connect().unwrap();
            conn.store_file(&file).unwrap();
            conn.store_local_shard(&LocalShard {
                file_hash: &file.hash,
                idx: 0,
                uri: "/shards/archive_0",
                owned: true,
                remote_queue: true,
                shard_size: 2048,
            })
            .unwrap();
            conn.store_remote_shard(&file.hash, 3, "100.64.0.1")
                .unwrap();
        }

        {
            let reopened = ShardStore::open(tmp.path()).unwrap();
            let conn = reopened.connect().unwrap();
            let record = conn.get_owned_file(&file.hash).unwrap().unwrap();
            assert_eq!(record.metadata.file_uri, file.file_uri);
            assert_eq!(record.shards.len(), 2);
            assert_eq!(record.shards[0].idx, 0);
            assert_eq!(record.shards[0].uri, "/shards/archive_0");
            assert!(record.shards[0].remote_queue);
            assert_eq!(record.shards[1].idx, 3);
            assert_eq!(record.shards[1].uri, "100.64.0.1");
            assert!(!record.shards[1].remote_queue);
        }
    }

    #[test]
    fn integrates_end_to_end_with_sharded_file_and_disk() {
        let tmp = TempDir::new().unwrap();
        let payload = b"Verify exact shard bytes written to disk and reconstructed! 9876543210";
        let file_path = tmp.path().join("disk_check.bin");
        File::create(&file_path)
            .unwrap()
            .write_all(payload)
            .unwrap();

        let shard_counts = ShardCounts { data: 4, parity: 2 };
        let sharded = ShardedFile::from_file(
            &file_path,
            shard_counts,
            test_shard_size(payload.len() as u64, shard_counts),
        )
        .unwrap();

        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();
        let shard_disk = ShardDisk::open(tmp.path()).unwrap();

        let remote_queue = [false, true, false, true, false, true];
        test_persist_sharded_file(&mut conn, &shard_disk, &sharded, &remote_queue);

        let record = conn
            .get_owned_file(&sharded.metadata().hash)
            .unwrap()
            .unwrap();
        assert_eq!(&record.metadata, sharded.metadata());
        assert_eq!(record.shards.len(), 6);

        let mut disk_shards = Vec::with_capacity(6);
        for (idx, s) in record.shards.iter().enumerate() {
            let idx_u32 = u32::try_from(idx).unwrap();
            assert_eq!(s.idx, idx_u32);
            assert_eq!(s.remote_queue, remote_queue[idx]);
            let expected_path = shard_disk.shard_path(&sharded.metadata().hash, idx_u32);
            assert_eq!(Path::new(&s.uri), expected_path.as_path());
            let bytes = fs::read(&s.uri).unwrap();
            assert_eq!(bytes, sharded.shard(idx).unwrap());
            disk_shards.push(bytes);
        }

        let data_received = [
            None,
            Some(disk_shards[1].as_slice()),
            None,
            Some(disk_shards[3].as_slice()),
        ];
        let parity_received = [
            Some(disk_shards[4].as_slice()),
            Some(disk_shards[5].as_slice()),
        ];

        let recovered =
            shard::reconstruct(&data_received, &parity_received, &record.metadata).unwrap();
        assert_eq!(recovered, payload);

        conn.delete_file(&sharded.metadata().hash).unwrap();
        assert_eq!(conn.get_owned_file(&sharded.metadata().hash).unwrap(), None);
    }

    #[test]
    fn unowned_shards_without_files_row_and_empty_shard_slice() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let remote_hash = [0xde; HASH_LENGTH];
        conn.store_local_shard(&LocalShard {
            file_hash: &remote_hash,
            idx: 0,
            uri: "/shards/remote_0",
            owned: false,
            remote_queue: false,
            shard_size: 64,
        })
        .unwrap();

        assert_eq!(conn.get_owned_file(&remote_hash).unwrap(), None);
        let unowned = conn.get_unowned_shards(&remote_hash).unwrap();
        assert_eq!(unowned.len(), 1);
        assert_eq!(unowned[0].uri, "/shards/remote_0");

        let no_shards = make_metadata(0x46, 0x56, "/no_shards.bin", 123, 64, 2, 1);
        conn.store_file(&no_shards).unwrap();
        let rec = conn.get_owned_file(&no_shards.hash).unwrap().unwrap();
        assert_eq!(rec.metadata, no_shards);
        assert!(rec.shards.is_empty());
    }

    #[test]
    fn upsert_preserves_sibling_shards() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let file = make_metadata(0x47, 0x57, "/siblings.bin", 1024, 256, 4, 2);
        conn.store_file(&file).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &file.hash,
            idx: 0,
            uri: "/shards/s_0",
            owned: true,
            remote_queue: false,
            shard_size: 256,
        })
        .unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &file.hash,
            idx: 1,
            uri: "/shards/s_1_queued",
            owned: true,
            remote_queue: true,
            shard_size: 256,
        })
        .unwrap();
        conn.store_remote_shard(&file.hash, 2, "100.64.0.2")
            .unwrap();

        conn.store_remote_shard(&file.hash, 1, "100.64.0.9")
            .unwrap();

        let rec = conn.get_owned_file(&file.hash).unwrap().unwrap();
        assert_eq!(rec.shards.len(), 3);
        assert_eq!(rec.shards[0].uri, "/shards/s_0");
        assert!(!rec.shards[0].remote_queue);
        assert_eq!(rec.shards[1].uri, "100.64.0.9");
        assert!(!rec.shards[1].remote_queue);
        assert_eq!(rec.shards[2].uri, "100.64.0.2");
        assert!(!rec.shards[2].remote_queue);
    }

    #[test]
    fn stores_and_retrieves_empty_original_file_end_to_end() {
        let tmp = TempDir::new().unwrap();
        let file_path = tmp.path().join("empty.bin");
        File::create(&file_path).unwrap();

        let shard_counts = ShardCounts { data: 4, parity: 2 };
        let sharded =
            ShardedFile::from_file(&file_path, shard_counts, test_shard_size(0, shard_counts))
                .unwrap();

        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();
        let shard_disk = ShardDisk::open(tmp.path()).unwrap();

        test_persist_sharded_file(&mut conn, &shard_disk, &sharded, &[false; 6]);

        let rec = conn
            .get_owned_file(&sharded.metadata().hash)
            .unwrap()
            .unwrap();
        assert_eq!(rec.metadata.original_size, 0);
        assert_eq!(rec.shards.len(), 6);

        let disk_shards: Vec<Vec<u8>> = rec
            .shards
            .iter()
            .map(|s| fs::read(&s.uri).unwrap())
            .collect();
        let data_received = [
            Some(disk_shards[0].as_slice()),
            None,
            Some(disk_shards[2].as_slice()),
            None,
        ];
        let parity_received = [
            Some(disk_shards[4].as_slice()),
            Some(disk_shards[5].as_slice()),
        ];

        let recovered =
            shard::reconstruct(&data_received, &parity_received, &rec.metadata).unwrap();
        assert!(recovered.is_empty());
    }

    #[test]
    fn handles_hashes_and_keys_with_embedded_null_bytes() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let mut hash_a = [0u8; HASH_LENGTH];
        hash_a[1] = 0x41;
        hash_a[3] = 0x11;
        let mut hash_b = hash_a;
        hash_b[3] = 0x22;

        let mut key_a = [0u8; KEY_LENGTH];
        key_a[4] = 0x7f;
        key_a[KEY_LENGTH - 1] = 0xee;
        let mut key_b = key_a;
        key_b[KEY_LENGTH - 1] = 0xdd;

        let meta_a = FileMetadata {
            file_uri: String::new(),
            key: key_a,
            hash: hash_a,
            original_size: 100,
            shard_size: 50,
            shard_counts: ShardCounts { data: 2, parity: 1 },
        };
        let meta_b = FileMetadata {
            file_uri: String::new(),
            key: key_b,
            hash: hash_b,
            original_size: 200,
            shard_size: 100,
            shard_counts: ShardCounts { data: 2, parity: 1 },
        };

        conn.store_file(&meta_a).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &hash_a,
            idx: 0,
            uri: "/shards/null_a",
            owned: true,
            remote_queue: false,
            shard_size: 50,
        })
        .unwrap();
        conn.store_file(&meta_b).unwrap();
        conn.store_local_shard(&LocalShard {
            file_hash: &hash_b,
            idx: 0,
            uri: "/shards/null_b",
            owned: true,
            remote_queue: true,
            shard_size: 100,
        })
        .unwrap();

        let rec_a = conn.get_owned_file(&hash_a).unwrap().unwrap();
        assert_eq!(rec_a.metadata.hash, hash_a);
        assert_eq!(rec_a.metadata.key, key_a);
        assert_eq!(rec_a.shards[0].uri, "/shards/null_a");

        let rec_b = conn.get_owned_file(&hash_b).unwrap().unwrap();
        assert_eq!(rec_b.metadata.hash, hash_b);
        assert_eq!(rec_b.metadata.key, key_b);
        assert_eq!(rec_b.shards[0].uri, "/shards/null_b");
    }

    #[test]
    fn handles_boundary_metadata_sizes_and_special_character_uris() {
        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();
        let mut conn = store.connect().unwrap();

        let max_i64_u64 = i64::MAX as u64;
        let file = make_metadata(
            0x48,
            0x58,
            "/boundary.bin",
            max_i64_u64,
            max_i64_u64 - 1,
            u32::MAX,
            u32::MAX - 1,
        );
        conn.store_file(&file).unwrap();

        let special_uris = [
            "100.64.0.10",
            "/path with spaces/日本語_shard",
            "/it's a shard; DROP TABLE files;--",
        ];
        for (idx, uri) in special_uris.iter().enumerate() {
            let idx_u32 = u32::try_from(idx).unwrap();
            if idx == 0 {
                conn.store_remote_shard(&file.hash, idx_u32, uri).unwrap();
            } else {
                conn.store_local_shard(&LocalShard {
                    file_hash: &file.hash,
                    idx: idx_u32,
                    uri,
                    owned: true,
                    remote_queue: idx % 2 == 0,
                    shard_size: 1024,
                })
                .unwrap();
            }
        }

        let rec = conn.get_owned_file(&file.hash).unwrap().unwrap();
        assert_eq!(rec.metadata.original_size, max_i64_u64);
        assert_eq!(rec.metadata.shard_size, max_i64_u64 - 1);
        assert_eq!(rec.metadata.shard_counts.data, u32::MAX);
        assert_eq!(rec.metadata.shard_counts.parity, u32::MAX - 1);
        assert_eq!(rec.shards.len(), special_uris.len());
        for (expected, actual) in special_uris.iter().zip(rec.shards.iter()) {
            assert_eq!(actual.uri, *expected);
        }
    }

    fn verify_store_and_reconstruct_file(
        tmp: &TempDir,
        shard_store: &mut ShardStore,
        shard_disk: &ShardDisk,
        filename: &str,
        payload: &[u8],
        data_count: u32,
        parity_count: u32,
    ) -> file_hash_t {
        let file_path = tmp.path().join(filename);
        {
            let mut f = File::create(&file_path).unwrap();
            if !payload.is_empty() {
                f.write_all(payload).unwrap();
            }
        }

        let shard_counts = ShardCounts {
            data: data_count,
            parity: parity_count,
        };
        let sharded = ShardedFile::from_file(
            &file_path,
            shard_counts,
            test_shard_size(payload.len() as u64, shard_counts),
        )
        .unwrap();

        let total_shards = (data_count + parity_count) as usize;
        let remote_queue: Vec<bool> = (0..total_shards).map(|idx| idx % 2 == 0).collect();
        test_persist_sharded_file(shard_store, shard_disk, &sharded, &remote_queue);

        let record = shard_store
            .get_owned_file(&sharded.metadata().hash)
            .unwrap()
            .unwrap();
        assert_eq!(&record.metadata, sharded.metadata());
        assert_eq!(record.shards.len(), total_shards);

        let disk_shards: Vec<Vec<u8>> = record
            .shards
            .iter()
            .enumerate()
            .map(|(idx, s)| {
                assert_eq!(s.idx, u32::try_from(idx).unwrap());
                assert_eq!(s.remote_queue, remote_queue[idx]);
                let bytes = fs::read(&s.uri).unwrap();
                assert_eq!(bytes, sharded.shard(idx).unwrap());
                bytes
            })
            .collect();

        // 1) Reconstruct using all data shards.
        let data_all: Vec<Option<&[u8]>> = (0..data_count as usize)
            .map(|i| Some(disk_shards[i].as_slice()))
            .collect();
        let parity_none = vec![None; parity_count as usize];
        let recovered_direct =
            shard::reconstruct(&data_all, &parity_none, &record.metadata).unwrap();
        assert_eq!(recovered_direct, payload);

        // 2) Drop up to `min(data_count, parity_count)` data shards and reconstruct via parity.
        let drop_count = data_count.min(parity_count) as usize;
        let data_dropped: Vec<Option<&[u8]>> = (0..data_count as usize)
            .map(|i| {
                if i < drop_count {
                    None
                } else {
                    Some(disk_shards[i].as_slice())
                }
            })
            .collect();
        let parity_all: Vec<Option<&[u8]>> = (0..parity_count as usize)
            .map(|i| Some(disk_shards[data_count as usize + i].as_slice()))
            .collect();
        let recovered_parity =
            shard::reconstruct(&data_dropped, &parity_all, &record.metadata).unwrap();
        assert_eq!(recovered_parity, payload);

        sharded.metadata().hash
    }

    #[test]
    fn stores_and_reconstructs_diverse_file_types_and_persists_across_restart() {
        let tmp = TempDir::new().unwrap();

        let png_bytes: [u8; 67] = [
            0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48,
            0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00,
            0x00, 0x1f, 0x15, 0xc4, 0x89, 0x00, 0x00, 0x00, 0x0a, 0x49, 0x44, 0x41, 0x54, 0x78,
            0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00,
            0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
        ];

        let mut mp4_payload = vec![0u8; 25_003];
        let mp4_header = [
            0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', b'i', b's', b'o', b'm', 0x00, 0x00,
            0x02, 0x00, b'i', b's', b'o', b'm', b'i', b's', b'o', b'2',
        ];
        mp4_payload[..mp4_header.len()].copy_from_slice(&mp4_header);
        for (i, b) in mp4_payload[mp4_header.len()..].iter_mut().enumerate() {
            *b = (i.wrapping_mul(131).wrapping_add(17)) as u8;
        }

        let txt_payload =
            "Hello Tailstore!\r\nUTF-8 test: café, naïve, 日本語, 🚀✨\nLine 3 with tabs:\tvalue\n"
                .as_bytes();
        let json_payload =
            br#"{"name":"tailstore","version":1,"enabled":true,"peers":["node-a","node-b"]}"#;

        let (mp4_hash, txt_hash, json_hash);
        {
            let store = ShardStore::open(tmp.path()).unwrap();
            let mut conn = store.connect().unwrap();
            let shard_disk = ShardDisk::open(tmp.path()).unwrap();

            verify_store_and_reconstruct_file(
                &tmp,
                &mut conn,
                &shard_disk,
                "pixel.png",
                &png_bytes,
                4,
                2,
            );
            mp4_hash = verify_store_and_reconstruct_file(
                &tmp,
                &mut conn,
                &shard_disk,
                "clip.mp4",
                &mp4_payload,
                6,
                3,
            );
            txt_hash = verify_store_and_reconstruct_file(
                &tmp,
                &mut conn,
                &shard_disk,
                "notes.txt",
                txt_payload,
                4,
                2,
            );
            json_hash = verify_store_and_reconstruct_file(
                &tmp,
                &mut conn,
                &shard_disk,
                "state.json",
                json_payload,
                4,
                2,
            );
        }

        // Reopen store and verify isolation and persistence.
        {
            let reopened = ShardStore::open(tmp.path()).unwrap();
            let conn = reopened.connect().unwrap();
            conn.delete_file(&txt_hash).unwrap();
            assert_eq!(conn.get_owned_file(&txt_hash).unwrap(), None);

            for (hash, expected) in [
                (mp4_hash, mp4_payload.as_slice()),
                (json_hash, json_payload.as_slice()),
            ] {
                let rec = conn.get_owned_file(&hash).unwrap().unwrap();
                let data_count = rec.metadata.shard_counts.data as usize;
                let parity_count = rec.metadata.shard_counts.parity as usize;
                let disk_shards: Vec<Vec<u8>> = rec
                    .shards
                    .iter()
                    .map(|s| fs::read(&s.uri).unwrap())
                    .collect();

                let drop_count = data_count.min(parity_count);
                let data_received: Vec<Option<&[u8]>> = (0..data_count)
                    .map(|i| {
                        if i < drop_count {
                            None
                        } else {
                            Some(disk_shards[i].as_slice())
                        }
                    })
                    .collect();
                let parity_received: Vec<Option<&[u8]>> = (0..parity_count)
                    .map(|i| Some(disk_shards[data_count + i].as_slice()))
                    .collect();

                let recovered =
                    shard::reconstruct(&data_received, &parity_received, &rec.metadata).unwrap();
                assert_eq!(recovered, expected);
            }
        }
    }

    #[test]
    fn store_shard_is_safe_under_concurrent_writers() {
        const NUM_SHARDS: usize = 16;

        let tmp = TempDir::new().unwrap();
        let store = ShardStore::open(tmp.path()).unwrap();

        let meta = make_metadata(0x5a, 0x33, "/tmp/concurrent.bin", 4096, 512, 12, 4);
        {
            let mut conn = store.connect().unwrap();
            conn.store_file(&meta).unwrap();
        }

        let uris: Vec<String> = (0..NUM_SHARDS)
            .map(|i| format!("100.64.0.{}", i + 1))
            .collect();

        thread::scope(|s| {
            for (i, uri) in uris.iter().enumerate() {
                let store = &store;
                let hash = &meta.hash;
                let idx = u32::try_from(i).unwrap();
                s.spawn(move || {
                    let mut conn = store.connect().unwrap();
                    if i % 3 == 0 {
                        conn.store_local_shard(&LocalShard {
                            file_hash: hash,
                            idx,
                            uri,
                            owned: true,
                            remote_queue: true,
                            shard_size: 512,
                        })
                        .unwrap();
                    } else {
                        conn.store_remote_shard(hash, idx, uri).unwrap();
                    }
                });
            }
        });

        let conn = store.connect().unwrap();
        let record = conn.get_owned_file(&meta.hash).unwrap().unwrap();
        assert_eq!(record.shards.len(), NUM_SHARDS);
        for (i, entry) in record.shards.iter().enumerate() {
            assert_eq!(entry.idx, u32::try_from(i).unwrap());
            assert_eq!(entry.uri, uris[i]);
            assert_eq!(entry.remote_queue, i % 3 == 0);
        }
    }
}
