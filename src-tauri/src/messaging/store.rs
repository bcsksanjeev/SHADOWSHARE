use std::path::Path;
use std::sync::Mutex;

use rusqlite::{Connection, OptionalExtension, params};

use super::state::{
    ContactStatus, DirectMessageRecord, MessageDeliveryStatus, MessageDirection,
    StoredContactRecord,
};

#[derive(Debug)]
pub struct MessageStore {
    conn: Mutex<Connection>,
    status_label: String,
}

impl MessageStore {
    pub fn open(db_path: &Path) -> Result<Self, String> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Failed to create messaging DB directory: {e}"))?;
        }
        let conn = Connection::open(db_path)
            .map_err(|e| format!("Failed to open SQLite messaging DB: {e}"))?;
        let store = Self {
            conn: Mutex::new(conn),
            status_label: format!("SQLite active ({})", db_path.display()),
        };
        store.init_schema()?;
        store.mark_in_flight_failed_on_startup()?;
        Ok(store)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self, String> {
        let conn = Connection::open_in_memory()
            .map_err(|e| format!("Failed to open in-memory messaging DB: {e}"))?;
        let store = Self {
            conn: Mutex::new(conn),
            status_label: "SQLite in-memory test DB".to_string(),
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
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS contacts (
                peer_id TEXT PRIMARY KEY,
                display_name TEXT,
                request_id TEXT,
                status TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                last_message_at_ms INTEGER,
                unread_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS direct_messages (
                message_id TEXT PRIMARY KEY,
                peer_id TEXT NOT NULL,
                direction TEXT NOT NULL,
                body TEXT NOT NULL,
                sent_at_ms INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                delivery_status TEXT NOT NULL,
                error_reason TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_direct_messages_peer_order
                ON direct_messages (peer_id, sent_at_ms ASC, seq ASC);
            ",
        )
        .map_err(|e| format!("Failed to initialize messaging schema: {e}"))?;
        Ok(())
    }

    fn mark_in_flight_failed_on_startup(&self) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        conn.execute(
            "
            UPDATE direct_messages
            SET delivery_status = ?1,
                error_reason = COALESCE(error_reason, ?2)
            WHERE delivery_status = ?3
            ",
            params![
                MessageDeliveryStatus::Failed.as_str(),
                "Application restarted before direct peer delivery acknowledgement.",
                MessageDeliveryStatus::Sending.as_str(),
            ],
        )
        .map_err(|e| format!("Failed to reconcile interrupted messages on startup: {e}"))?;
        Ok(())
    }

    pub fn upsert_contact(&self, contact: &StoredContactRecord) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        conn.execute(
            "
            INSERT INTO contacts (
                peer_id, display_name, request_id, status,
                created_at_ms, updated_at_ms, last_message_at_ms, unread_count
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
            ON CONFLICT(peer_id) DO UPDATE SET
                display_name = COALESCE(excluded.display_name, contacts.display_name),
                request_id = COALESCE(excluded.request_id, contacts.request_id),
                status = excluded.status,
                updated_at_ms = excluded.updated_at_ms,
                last_message_at_ms = COALESCE(excluded.last_message_at_ms, contacts.last_message_at_ms),
                unread_count = excluded.unread_count
            ",
            params![
                contact.peer_id,
                contact.display_name,
                contact.request_id,
                contact.status.as_str(),
                contact.created_at_ms as i64,
                contact.updated_at_ms as i64,
                contact.last_message_at_ms.map(|v| v as i64),
                contact.unread_count as i64,
            ],
        )
        .map_err(|e| format!("Failed to persist contact: {e}"))?;
        Ok(())
    }

    pub fn set_contact_unread(&self, peer_id: &str, unread_count: u32) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        conn.execute(
            "UPDATE contacts SET unread_count = ?1 WHERE peer_id = ?2",
            params![unread_count as i64, peer_id],
        )
        .map_err(|e| format!("Failed to update unread count: {e}"))?;
        Ok(())
    }

    pub fn delete_contact(&self, peer_id: &str, delete_messages: bool) -> Result<(), String> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        let tx = conn
            .transaction()
            .map_err(|e| format!("Failed to start contact removal transaction: {e}"))?;
        tx.execute("DELETE FROM contacts WHERE peer_id = ?1", params![peer_id])
            .map_err(|e| format!("Failed to remove contact: {e}"))?;
        if delete_messages {
            tx.execute(
                "DELETE FROM direct_messages WHERE peer_id = ?1",
                params![peer_id],
            )
            .map_err(|e| format!("Failed to remove peer messages: {e}"))?;
        }
        tx.commit()
            .map_err(|e| format!("Failed to commit contact removal: {e}"))?;
        Ok(())
    }

    pub fn list_contacts(&self) -> Result<Vec<StoredContactRecord>, String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        let mut stmt = conn
            .prepare(
                "
                SELECT peer_id, display_name, request_id, status,
                       created_at_ms, updated_at_ms, last_message_at_ms, unread_count
                FROM contacts
                ORDER BY COALESCE(last_message_at_ms, updated_at_ms) DESC, peer_id ASC
                ",
            )
            .map_err(|e| format!("Failed to prepare contact query: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                let status_str: String = row.get(3)?;
                let last_msg: Option<i64> = row.get(6)?;
                let unread: i64 = row.get(7)?;
                Ok(StoredContactRecord {
                    peer_id: row.get(0)?,
                    display_name: row.get(1)?,
                    request_id: row.get(2)?,
                    status: ContactStatus::from_str_lossy(&status_str),
                    created_at_ms: row.get::<_, i64>(4)?.max(0) as u64,
                    updated_at_ms: row.get::<_, i64>(5)?.max(0) as u64,
                    last_message_at_ms: last_msg.map(|v| v.max(0) as u64),
                    unread_count: unread.max(0) as u32,
                })
            })
            .map_err(|e| format!("Failed to query contacts: {e}"))?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("Failed to decode contact row: {e}"))?);
        }
        Ok(out)
    }

    /// Inserts a direct message if its `message_id` has not already been seen.
    /// Returns `Ok(true)` when newly inserted, or `Ok(false)` when ignored as duplicate.
    pub fn insert_message_if_absent(&self, msg: &DirectMessageRecord) -> Result<bool, String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        let affected = conn
            .execute(
                "
                INSERT OR IGNORE INTO direct_messages (
                    message_id, peer_id, direction, body,
                    sent_at_ms, seq, delivery_status, error_reason
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ",
                params![
                    msg.message_id,
                    msg.peer_id,
                    msg.direction.as_str(),
                    msg.body,
                    msg.sent_at_ms as i64,
                    msg.seq as i64,
                    msg.delivery_status.as_str(),
                    msg.error_reason,
                ],
            )
            .map_err(|e| format!("Failed to persist direct message: {e}"))?;
        Ok(affected > 0)
    }

    pub fn update_message_status(
        &self,
        message_id: &str,
        status: MessageDeliveryStatus,
        error_reason: Option<&str>,
    ) -> Result<(), String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        conn.execute(
            "
            UPDATE direct_messages
            SET delivery_status = ?1, error_reason = ?2
            WHERE message_id = ?3
            ",
            params![status.as_str(), error_reason, message_id],
        )
        .map_err(|e| format!("Failed to update direct message delivery status: {e}"))?;
        Ok(())
    }

    pub fn list_all_messages(&self) -> Result<Vec<DirectMessageRecord>, String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        let mut stmt = conn
            .prepare(
                "
                SELECT message_id, peer_id, direction, body,
                       sent_at_ms, seq, delivery_status, error_reason
                FROM direct_messages
                ORDER BY sent_at_ms ASC, seq ASC, message_id ASC
                ",
            )
            .map_err(|e| format!("Failed to prepare message query: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                let dir_str: String = row.get(2)?;
                let status_str: String = row.get(6)?;
                Ok(DirectMessageRecord {
                    message_id: row.get(0)?,
                    peer_id: row.get(1)?,
                    direction: MessageDirection::from_str_lossy(&dir_str),
                    body: row.get(3)?,
                    sent_at_ms: row.get::<_, i64>(4)?.max(0) as u64,
                    seq: row.get::<_, i64>(5)?.max(0) as u64,
                    delivery_status: MessageDeliveryStatus::from_str_lossy(&status_str),
                    error_reason: row.get(7)?,
                })
            })
            .map_err(|e| format!("Failed to query direct messages: {e}"))?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("Failed to decode direct message row: {e}"))?);
        }
        Ok(out)
    }

    pub fn max_seq(&self) -> Result<u64, String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "Messaging DB mutex poisoned.".to_string())?;
        let max_val: Option<i64> = conn
            .query_row("SELECT MAX(seq) FROM direct_messages", [], |row| row.get(0))
            .optional()
            .map_err(|e| format!("Failed to query max seq: {e}"))?
            .flatten();
        Ok(max_val.unwrap_or(0).max(0) as u64)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::messaging::registry::MessagingRegistry;
    use crate::messaging::state::{ContactStatus, StoredContactRecord};
    use crate::network::behaviour::DirectMessageAck;

    use super::*;

    #[test]
    fn sqlite_ordering_and_duplicate_message_id_protection() {
        let store = Arc::new(MessageStore::open_in_memory().expect("in-memory SQLite"));
        let mut reg = MessagingRegistry::default();
        reg.configure_store(Arc::clone(&store))
            .expect("configure store");

        let peer = "12D3KooWRemoteAcceptedPeer";
        reg.upsert_contact(StoredContactRecord {
            peer_id: peer.to_string(),
            display_name: Some("Bob".to_string()),
            request_id: Some("creq-1".to_string()),
            status: ContactStatus::Accepted,
            created_at_ms: 1000,
            updated_at_ms: 1000,
            last_message_at_ms: None,
            unread_count: 0,
        });

        // Insert out-of-order timestamps + same-timestamp sequential messages
        assert!(matches!(
            reg.receive_text_message(peer, "m-2000", "second-ts", 2000, 2100),
            DirectMessageAck::Accepted { .. }
        ));
        assert!(matches!(
            reg.receive_text_message(peer, "m-1000-a", "first-ts-a", 1000, 2101),
            DirectMessageAck::Accepted { .. }
        ));
        assert!(matches!(
            reg.receive_text_message(peer, "m-1000-b", "first-ts-b", 1000, 2102),
            DirectMessageAck::Accepted { .. }
        ));

        // Duplicate delivery of m-1000-a must NOT duplicate or increment unread count
        assert!(matches!(
            reg.receive_text_message(peer, "m-1000-a", "first-ts-a", 1000, 2200),
            DirectMessageAck::Accepted { .. }
        ));

        let loaded = store.list_all_messages().expect("list SQLite messages");
        let ids: Vec<&str> = loaded.iter().map(|m| m.message_id.as_str()).collect();
        assert_eq!(ids, vec!["m-1000-a", "m-1000-b", "m-2000"]);

        let contacts = store.list_contacts().expect("list contacts");
        assert_eq!(contacts.len(), 1);
        assert_eq!(
            contacts[0].unread_count, 3,
            "duplicate message delivery must not double-increment unread count"
        );
    }

    #[test]
    fn sqlite_startup_reconciles_interrupted_sending_to_failed() {
        let dir = std::env::temp_dir().join(format!(
            "shadowshare_msg_reconcile_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db_path = dir.join("shadowshare_messages.db");
        {
            let store = MessageStore::open(&db_path).expect("open db");
            let inserted = store
                .insert_message_if_absent(&DirectMessageRecord {
                    message_id: "dm-inflight-1".to_string(),
                    peer_id: "12D3KooWPeerX".to_string(),
                    direction: MessageDirection::Outbound,
                    body: "hello".to_string(),
                    sent_at_ms: 5000,
                    seq: 1,
                    delivery_status: MessageDeliveryStatus::Sending,
                    error_reason: None,
                })
                .expect("insert inflight");
            assert!(inserted);
        }

        // Reopen DB on simulated app restart
        let reopened = MessageStore::open(&db_path).expect("reopen db");
        let msgs = reopened.list_all_messages().expect("list");
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].delivery_status, MessageDeliveryStatus::Failed);
        assert!(msgs[0].error_reason.is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
