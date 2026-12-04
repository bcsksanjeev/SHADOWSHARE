use std::path::Path;
use std::sync::Mutex;

use rusqlite::{Connection, params};

use super::state::{TransferDirection, TransferRecord, TransferStatus, VerificationStatus};

/// Lightweight local SQLite store for transfer metadata & completed history.
/// Never stores private keys, credentials, or file contents.
pub struct TransferHistoryStore {
    conn: Mutex<Connection>,
    status_label: String,
}

impl TransferHistoryStore {
    pub fn open(db_path: &Path) -> Result<Self, String> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Failed to create SQLite directory: {e}"))?;
        }
        let conn = Connection::open(db_path)
            .map_err(|e| format!("Failed to open transfer history SQLite DB: {e}"))?;
        let store = Self {
            conn: Mutex::new(conn),
            status_label: format!("SQLite Ready ({})", db_path.display()),
        };
        store.init_schema()?;
        store.mark_interrupted_on_startup()?;
        Ok(store)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self, String> {
        let conn = Connection::open_in_memory()
            .map_err(|e| format!("Failed to open in-memory SQLite DB: {e}"))?;
        let store = Self {
            conn: Mutex::new(conn),
            status_label: "SQLite In-Memory (Test)".to_string(),
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn status_label(&self) -> &str {
        &self.status_label
    }

    fn init_schema(&self) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Transfer SQLite lock poisoned.".to_string())?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS transfer_history (
                transfer_id TEXT PRIMARY KEY,
                direction TEXT NOT NULL,
                peer_id TEXT NOT NULL,
                file_name TEXT NOT NULL,
                file_size INTEGER NOT NULL,
                file_type TEXT NOT NULL,
                bytes_transferred INTEGER NOT NULL,
                sha256 TEXT,
                verification_status TEXT NOT NULL,
                status TEXT NOT NULL,
                destination_path TEXT,
                error_reason TEXT,
                created_at_ms INTEGER NOT NULL,
                completed_at_ms INTEGER
            );",
        )
        .map_err(|e| format!("Failed to initialize SQLite schema: {e}"))
    }

    /// Any non-terminal transfer left behind from a previous app crash/exit
    /// is marked Failed on startup so stale active entries do not linger.
    fn mark_interrupted_on_startup(&self) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Transfer SQLite lock poisoned.".to_string())?;
        conn.execute(
            "UPDATE transfer_history
             SET status = 'Failed',
                 error_reason = COALESCE(error_reason, 'Application exited before transfer completed.')
             WHERE status IN ('PendingApproval', 'Transferring', 'Verifying')",
            [],
        )
        .map_err(|e| format!("Failed to recover interrupted transfers: {e}"))?;
        Ok(())
    }

    pub fn upsert_record(&self, record: &TransferRecord) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Transfer SQLite lock poisoned.".to_string())?;
        conn.execute(
            "INSERT INTO transfer_history (
                transfer_id, direction, peer_id, file_name, file_size, file_type,
                bytes_transferred, sha256, verification_status, status,
                destination_path, error_reason, created_at_ms, completed_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
             ON CONFLICT(transfer_id) DO UPDATE SET
                bytes_transferred = excluded.bytes_transferred,
                sha256 = excluded.sha256,
                verification_status = excluded.verification_status,
                status = excluded.status,
                destination_path = excluded.destination_path,
                error_reason = excluded.error_reason,
                completed_at_ms = excluded.completed_at_ms",
            params![
                record.transfer_id,
                record.direction.as_str(),
                record.peer_id,
                record.file_name,
                record.file_size as i64,
                record.file_type,
                record.bytes_transferred as i64,
                record.sha256,
                record.verification_status.as_str(),
                record.status.as_str(),
                record.destination_path,
                record.error_reason,
                record.created_at_ms as i64,
                record.completed_at_ms.map(|v| v as i64),
            ],
        )
        .map_err(|e| format!("Failed to persist transfer record: {e}"))?;
        Ok(())
    }

    pub fn list_records(&self, limit: usize) -> Result<Vec<TransferRecord>, String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Transfer SQLite lock poisoned.".to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT transfer_id, direction, peer_id, file_name, file_size, file_type,
                        bytes_transferred, sha256, verification_status, status,
                        destination_path, error_reason, created_at_ms, completed_at_ms
                 FROM transfer_history
                 ORDER BY created_at_ms DESC
                 LIMIT ?1",
            )
            .map_err(|e| format!("Failed to prepare SQLite query: {e}"))?;

        let rows = stmt
            .query_map(params![limit as i64], |row| {
                let dir_str: String = row.get(1)?;
                let ver_str: String = row.get(8)?;
                let status_str: String = row.get(9)?;
                let file_size_i: i64 = row.get(4)?;
                let bytes_i: i64 = row.get(6)?;
                let created_i: i64 = row.get(12)?;
                let completed_i: Option<i64> = row.get(13)?;

                Ok(TransferRecord {
                    transfer_id: row.get(0)?,
                    direction: TransferDirection::from_db_str(&dir_str),
                    peer_id: row.get(2)?,
                    file_name: row.get(3)?,
                    file_size: file_size_i.max(0) as u64,
                    file_type: row.get(5)?,
                    bytes_transferred: bytes_i.max(0) as u64,
                    speed_bytes_per_sec: 0,
                    eta_seconds: None,
                    sha256: row.get(7)?,
                    verification_status: VerificationStatus::from_db_str(&ver_str),
                    status: TransferStatus::from_db_str(&status_str),
                    destination_path: row.get(10)?,
                    error_reason: row.get(11)?,
                    created_at_ms: created_i.max(0) as u64,
                    completed_at_ms: completed_i.map(|v| v.max(0) as u64),
                })
            })
            .map_err(|e| format!("Failed to query transfer history: {e}"))?;

        let mut records = Vec::new();
        for row in rows {
            records.push(row.map_err(|e| format!("Failed to read SQLite row: {e}"))?);
        }
        Ok(records)
    }

    /// Removes only terminal historical records (`Completed`, `Rejected`, `Cancelled`, `Failed`)
    /// optionally bounded by `cutoff_ms` (`COALESCE(completed_at_ms, created_at_ms) >= cutoff_ms`).
    /// Never removes active/pending records and never touches files on disk.
    pub fn clear_terminal_records(&self, cutoff_ms: Option<u64>) -> Result<usize, String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Transfer SQLite lock poisoned.".to_string())?;
        let deleted = match cutoff_ms {
            Some(cutoff) => conn.execute(
                "DELETE FROM transfer_history
                 WHERE status IN ('Completed', 'Rejected', 'Cancelled', 'Failed')
                   AND COALESCE(completed_at_ms, created_at_ms) >= ?1",
                params![cutoff as i64],
            ),
            None => conn.execute(
                "DELETE FROM transfer_history
                 WHERE status IN ('Completed', 'Rejected', 'Cancelled', 'Failed')",
                [],
            ),
        }
        .map_err(|e| format!("Failed to clear transfer history: {e}"))?;
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_store_persists_and_recovers_records() {
        let store = TransferHistoryStore::open_in_memory().unwrap();
        let rec = TransferRecord {
            transfer_id: "tx-100".to_string(),
            direction: TransferDirection::Inbound,
            peer_id: "12D3KooWTestPeer".to_string(),
            file_name: "demo.bin".to_string(),
            file_size: 4096,
            file_type: "BIN File".to_string(),
            bytes_transferred: 4096,
            speed_bytes_per_sec: 0,
            eta_seconds: None,
            sha256: Some("a".repeat(64)),
            verification_status: VerificationStatus::Verified,
            status: TransferStatus::Completed,
            destination_path: Some("/tmp/demo.bin".to_string()),
            error_reason: None,
            created_at_ms: 1000,
            completed_at_ms: Some(2000),
        };
        store.upsert_record(&rec).unwrap();

        let listed = store.list_records(20).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].transfer_id, "tx-100");
        assert_eq!(listed[0].verification_status, VerificationStatus::Verified);
        assert_eq!(listed[0].status, TransferStatus::Completed);
    }

    #[test]
    fn clear_history_preserves_active_records_and_files() {
        let temp_dir = std::env::temp_dir().join(format!(
            "shadowshare-hist-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&temp_dir).unwrap();
        let saved_file = temp_dir.join("kept_file.bin");
        std::fs::write(&saved_file, b"important user payload").unwrap();

        let store = TransferHistoryStore::open_in_memory().unwrap();
        let mk = |id: &str, status: TransferStatus, ts: u64, dest: Option<String>| TransferRecord {
            transfer_id: id.to_string(),
            direction: TransferDirection::Inbound,
            peer_id: "12D3KooWTestPeer".to_string(),
            file_name: format!("{id}.bin"),
            file_size: 1024,
            file_type: "BIN File".to_string(),
            bytes_transferred: 512,
            speed_bytes_per_sec: 0,
            eta_seconds: None,
            sha256: None,
            verification_status: VerificationStatus::Pending,
            status,
            destination_path: dest,
            error_reason: None,
            created_at_ms: ts,
            completed_at_ms: if status.is_terminal() { Some(ts) } else { None },
        };

        store
            .upsert_record(&mk("tx-old", TransferStatus::Completed, 1_000, None))
            .unwrap();
        store
            .upsert_record(&mk(
                "tx-recent",
                TransferStatus::Completed,
                10_000,
                Some(saved_file.to_string_lossy().to_string()),
            ))
            .unwrap();
        store
            .upsert_record(&mk("tx-active", TransferStatus::Transferring, 12_000, None))
            .unwrap();

        // Clear only records since ts 5_000 -> removes tx-recent, keeps tx-old and tx-active
        let removed_recent = store.clear_terminal_records(Some(5_000)).unwrap();
        assert_eq!(removed_recent, 1);
        let remaining = store.list_records(20).unwrap();
        assert_eq!(remaining.len(), 2);
        assert!(remaining.iter().any(|r| r.transfer_id == "tx-old"));
        assert!(remaining.iter().any(|r| r.transfer_id == "tx-active"));
        assert!(
            saved_file.exists(),
            "Downloaded file on disk must NEVER be deleted"
        );

        // Clear all terminal history -> removes tx-old, still preserves tx-active
        let removed_all = store.clear_terminal_records(None).unwrap();
        assert_eq!(removed_all, 1);
        let after_all = store.list_records(20).unwrap();
        assert_eq!(after_all.len(), 1);
        assert_eq!(after_all[0].transfer_id, "tx-active");
        assert!(
            saved_file.exists(),
            "Downloaded file on disk must NEVER be deleted"
        );

        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
