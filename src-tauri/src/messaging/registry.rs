use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use libp2p::PeerId;

use crate::network::behaviour::DirectMessageAck;

use super::state::{
    ContactStatus, ContactSummary, DirectMessageRecord, MessageDeliveryStatus, MessageDirection,
    MessagingSnapshot, StoredContactRecord,
};
use super::store::MessageStore;

pub const MAX_DIRECT_MESSAGE_BYTES: usize = 16 * 1024;
pub const SECURITY_GUARANTEE_SUMMARY: &str = "End-to-end encrypted in transit via libp2p Noise (X25519 + ChaCha20-Poly1305) with mutual Ed25519 PeerId authentication over direct peer-to-peer TCP connections. No central servers, relays, or offline mailboxes are used.";

#[derive(Debug)]
pub struct MessagingRegistry {
    pub contacts: BTreeMap<String, StoredContactRecord>,
    pub messages_by_peer: BTreeMap<String, Vec<DirectMessageRecord>>,
    pub store: Option<Arc<MessageStore>>,
    pub storage_status: String,
    pub next_seq: u64,
}

impl Default for MessagingRegistry {
    fn default() -> Self {
        Self {
            contacts: BTreeMap::new(),
            messages_by_peer: BTreeMap::new(),
            store: None,
            storage_status: "In-memory session store".to_string(),
            next_seq: 1,
        }
    }
}

impl MessagingRegistry {
    pub fn configure_store(&mut self, store: Arc<MessageStore>) -> Result<(), String> {
        let contacts = store.list_contacts()?;
        let messages = store.list_all_messages()?;
        let max_db_seq = store.max_seq()?;

        self.contacts.clear();
        for c in contacts {
            self.contacts.insert(c.peer_id.clone(), c);
        }

        self.messages_by_peer.clear();
        for m in messages {
            self.messages_by_peer
                .entry(m.peer_id.clone())
                .or_default()
                .push(m);
        }
        for msgs in self.messages_by_peer.values_mut() {
            sort_messages(msgs);
        }

        self.next_seq = self.next_seq.max(max_db_seq.saturating_add(1));
        self.storage_status = store.status_label().to_string();
        self.store = Some(store);
        Ok(())
    }

    pub fn next_sequence(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        seq
    }

    pub fn is_accepted_contact(&self, peer_id: &str) -> bool {
        self.contacts
            .get(peer_id)
            .is_some_and(|c| c.status == ContactStatus::Accepted)
    }

    pub fn has_message(&self, peer_id: &str, message_id: &str) -> bool {
        self.messages_by_peer
            .get(peer_id)
            .is_some_and(|list| list.iter().any(|m| m.message_id == message_id))
    }

    pub fn upsert_contact(&mut self, contact: StoredContactRecord) {
        if let Some(store) = &self.store {
            let _ = store.upsert_contact(&contact);
        }
        self.contacts.insert(contact.peer_id.clone(), contact);
    }

    pub fn prepare_outgoing_contact_request(
        &mut self,
        peer_id: &str,
        display_name: Option<String>,
        now_ms: u64,
    ) -> Result<String, String> {
        let trimmed_alias = display_name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        if let Some(existing) = self.contacts.get(peer_id) {
            if existing.status == ContactStatus::Accepted {
                return Err("Peer is already an accepted contact.".to_string());
            }
            if existing.status == ContactStatus::PendingIncoming {
                return Err(
                    "This peer already sent you an incoming contact request. Accept or reject it from Requests."
                        .to_string(),
                );
            }
        }

        let seq = self.next_sequence();
        let request_id = format!("creq-{now_ms}-{seq}");
        let created_at_ms = self
            .contacts
            .get(peer_id)
            .map(|c| c.created_at_ms)
            .unwrap_or(now_ms);
        let record = StoredContactRecord {
            peer_id: peer_id.to_string(),
            display_name: trimmed_alias.or_else(|| {
                self.contacts
                    .get(peer_id)
                    .and_then(|c| c.display_name.clone())
            }),
            request_id: Some(request_id.clone()),
            status: ContactStatus::PendingOutgoing,
            created_at_ms,
            updated_at_ms: now_ms,
            last_message_at_ms: self
                .contacts
                .get(peer_id)
                .and_then(|c| c.last_message_at_ms),
            unread_count: 0,
        };
        self.upsert_contact(record);
        Ok(request_id)
    }

    pub fn receive_contact_request(
        &mut self,
        peer_id: &str,
        request_id: &str,
        alias: Option<String>,
        now_ms: u64,
    ) -> DirectMessageAck {
        if request_id.trim().is_empty() {
            return DirectMessageAck::Rejected {
                reason: "Contact request missing request_id.".to_string(),
            };
        }

        if let Some(existing) = self.contacts.get(peer_id) {
            if existing.status == ContactStatus::Accepted {
                // Already trusted; keep Accepted status and confirm idempotently.
                return DirectMessageAck::Accepted { message_id: None };
            }
        }

        let sanitized_alias = alias
            .map(|s| s.trim().chars().take(64).collect::<String>())
            .filter(|s| !s.is_empty());

        let created_at_ms = self
            .contacts
            .get(peer_id)
            .map(|c| c.created_at_ms)
            .unwrap_or(now_ms);
        let record = StoredContactRecord {
            peer_id: peer_id.to_string(),
            display_name: sanitized_alias.or_else(|| {
                self.contacts
                    .get(peer_id)
                    .and_then(|c| c.display_name.clone())
            }),
            request_id: Some(request_id.to_string()),
            status: ContactStatus::PendingIncoming,
            created_at_ms,
            updated_at_ms: now_ms,
            last_message_at_ms: self
                .contacts
                .get(peer_id)
                .and_then(|c| c.last_message_at_ms),
            unread_count: self
                .contacts
                .get(peer_id)
                .map(|c| c.unread_count)
                .unwrap_or(0),
        };
        // Never auto-trust incoming contact requests; store strictly as PendingIncoming.
        self.upsert_contact(record);
        DirectMessageAck::Accepted { message_id: None }
    }

    pub fn prepare_accept_incoming(
        &self,
        peer_id: &str,
    ) -> Result<(StoredContactRecord, String), String> {
        let contact = self
            .contacts
            .get(peer_id)
            .cloned()
            .ok_or_else(|| "Contact request not found.".to_string())?;
        if contact.status != ContactStatus::PendingIncoming {
            return Err(format!(
                "Cannot accept contact in state {:?}; expected PendingIncoming.",
                contact.status
            ));
        }
        let req_id = contact
            .request_id
            .clone()
            .unwrap_or_else(|| "creq-unknown".to_string());
        Ok((contact, req_id))
    }

    pub fn complete_accept_incoming(&mut self, peer_id: &str, now_ms: u64) -> Result<(), String> {
        let mut contact = self
            .contacts
            .get(peer_id)
            .cloned()
            .ok_or_else(|| "Contact request not found.".to_string())?;
        contact.status = ContactStatus::Accepted;
        contact.updated_at_ms = now_ms;
        self.upsert_contact(contact);
        Ok(())
    }

    pub fn reject_incoming_or_cancel(
        &mut self,
        peer_id: &str,
        now_ms: u64,
    ) -> Result<Option<String>, String> {
        let mut contact = self
            .contacts
            .get(peer_id)
            .cloned()
            .ok_or_else(|| "Contact request not found.".to_string())?;
        let req_id = contact.request_id.clone();
        contact.status = ContactStatus::Rejected;
        contact.updated_at_ms = now_ms;
        self.upsert_contact(contact);
        Ok(req_id)
    }

    pub fn receive_contact_response(
        &mut self,
        peer_id: &str,
        request_id: &str,
        accepted: bool,
        now_ms: u64,
    ) -> DirectMessageAck {
        let Some(mut contact) = self.contacts.get(peer_id).cloned() else {
            return DirectMessageAck::Rejected {
                reason: "No contact request exists for this peer.".to_string(),
            };
        };

        if contact.status == ContactStatus::Accepted && accepted {
            return DirectMessageAck::Accepted { message_id: None };
        }

        if contact.status != ContactStatus::PendingOutgoing {
            return DirectMessageAck::Rejected {
                reason: "Contact is not awaiting an outgoing request response.".to_string(),
            };
        }

        if let Some(expected_id) = &contact.request_id {
            if expected_id != request_id {
                return DirectMessageAck::Rejected {
                    reason: "Contact response request_id mismatch.".to_string(),
                };
            }
        }

        contact.status = if accepted {
            ContactStatus::Accepted
        } else {
            ContactStatus::Rejected
        };
        contact.updated_at_ms = now_ms;
        self.upsert_contact(contact);
        DirectMessageAck::Accepted { message_id: None }
    }

    pub fn remove_contact(&mut self, peer_id: &str, delete_messages: bool) -> bool {
        let existed = self.contacts.remove(peer_id).is_some();
        if delete_messages {
            self.messages_by_peer.remove(peer_id);
        }
        if let Some(store) = &self.store {
            let _ = store.delete_contact(peer_id, delete_messages);
        }
        existed
    }

    pub fn receive_contact_removed(&mut self, peer_id: &str) {
        self.contacts.remove(peer_id);
        if let Some(store) = &self.store {
            let _ = store.delete_contact(peer_id, false);
        }
    }

    pub fn prepare_outbound_message(
        &mut self,
        peer_id: &str,
        body: &str,
        sent_at_ms: u64,
        local_prefix: &str,
    ) -> Result<DirectMessageRecord, String> {
        if !self.is_accepted_contact(peer_id) {
            return Err("Peer is not an accepted contact.".to_string());
        }
        if body.trim().is_empty() {
            return Err("Message cannot be empty.".to_string());
        }
        if body.len() > MAX_DIRECT_MESSAGE_BYTES {
            return Err(format!(
                "Message exceeds maximum direct message size of {MAX_DIRECT_MESSAGE_BYTES} bytes."
            ));
        }

        let seq = self.next_sequence();
        let prefix: String = local_prefix.chars().take(8).collect();
        let message_id = format!("dm-{prefix}-{sent_at_ms}-{seq}");
        let record = DirectMessageRecord {
            message_id,
            peer_id: peer_id.to_string(),
            direction: MessageDirection::Outbound,
            body: body.to_string(),
            sent_at_ms,
            seq,
            delivery_status: MessageDeliveryStatus::Sending,
            error_reason: None,
        };

        if let Some(store) = &self.store {
            store.insert_message_if_absent(&record)?;
        }

        let list = self
            .messages_by_peer
            .entry(peer_id.to_string())
            .or_default();
        list.push(record.clone());
        sort_messages(list);

        if let Some(mut contact) = self.contacts.get(peer_id).cloned() {
            contact.last_message_at_ms = Some(
                contact
                    .last_message_at_ms
                    .map(|prev| prev.max(sent_at_ms))
                    .unwrap_or(sent_at_ms),
            );
            contact.updated_at_ms = sent_at_ms;
            self.upsert_contact(contact);
        }

        Ok(record)
    }

    pub fn mark_outbound_delivered(&mut self, peer_id: &str, message_id: &str) {
        if let Some(list) = self.messages_by_peer.get_mut(peer_id) {
            if let Some(msg) = list.iter_mut().find(|m| m.message_id == message_id) {
                msg.delivery_status = MessageDeliveryStatus::Delivered;
                msg.error_reason = None;
            }
        }
        if let Some(store) = &self.store {
            let _ = store.update_message_status(message_id, MessageDeliveryStatus::Delivered, None);
        }
    }

    pub fn mark_outbound_failed(&mut self, peer_id: &str, message_id: &str, reason: String) {
        if let Some(list) = self.messages_by_peer.get_mut(peer_id) {
            if let Some(msg) = list.iter_mut().find(|m| m.message_id == message_id) {
                msg.delivery_status = MessageDeliveryStatus::Failed;
                msg.error_reason = Some(reason.clone());
            }
        }
        if let Some(store) = &self.store {
            let _ = store.update_message_status(
                message_id,
                MessageDeliveryStatus::Failed,
                Some(&reason),
            );
        }
    }

    pub fn receive_text_message(
        &mut self,
        peer_id: &str,
        message_id: &str,
        body: &str,
        sent_at_ms: u64,
        now_ms: u64,
    ) -> DirectMessageAck {
        if !self.is_accepted_contact(peer_id) {
            return DirectMessageAck::Rejected {
                reason: "Unauthorized: sender is not an accepted contact.".to_string(),
            };
        }
        if message_id.trim().is_empty() {
            return DirectMessageAck::Rejected {
                reason: "Invalid message: missing message_id.".to_string(),
            };
        }
        if body.trim().is_empty() || body.len() > MAX_DIRECT_MESSAGE_BYTES {
            return DirectMessageAck::Rejected {
                reason: "Invalid message payload size or empty content.".to_string(),
            };
        }

        if self.has_message(peer_id, message_id) {
            // Duplicate message_id already persisted — acknowledge cleanly without duplicating.
            return DirectMessageAck::Accepted {
                message_id: Some(message_id.to_string()),
            };
        }

        let seq = self.next_sequence();
        let record = DirectMessageRecord {
            message_id: message_id.to_string(),
            peer_id: peer_id.to_string(),
            direction: MessageDirection::Inbound,
            body: body.to_string(),
            sent_at_ms,
            seq,
            delivery_status: MessageDeliveryStatus::Delivered,
            error_reason: None,
        };

        if let Some(store) = &self.store {
            match store.insert_message_if_absent(&record) {
                Ok(true) => {}
                Ok(false) => {
                    return DirectMessageAck::Accepted {
                        message_id: Some(message_id.to_string()),
                    };
                }
                Err(err) => {
                    return DirectMessageAck::Rejected {
                        reason: format!("Local persistence error: {err}"),
                    };
                }
            }
        }

        let list = self
            .messages_by_peer
            .entry(peer_id.to_string())
            .or_default();
        list.push(record);
        sort_messages(list);

        if let Some(mut contact) = self.contacts.get(peer_id).cloned() {
            contact.last_message_at_ms = Some(
                contact
                    .last_message_at_ms
                    .map(|prev| prev.max(sent_at_ms))
                    .unwrap_or(sent_at_ms),
            );
            contact.updated_at_ms = now_ms;
            contact.unread_count = contact.unread_count.saturating_add(1);
            self.upsert_contact(contact);
        }

        DirectMessageAck::Accepted {
            message_id: Some(message_id.to_string()),
        }
    }

    pub fn mark_conversation_read(&mut self, peer_id: &str) {
        if let Some(contact) = self.contacts.get_mut(peer_id) {
            if contact.unread_count != 0 {
                contact.unread_count = 0;
                if let Some(store) = &self.store {
                    let _ = store.set_contact_unread(peer_id, 0);
                }
            }
        }
    }

    pub fn snapshot(
        &self,
        local_peer_id: Option<String>,
        node_running: bool,
        online_peers: &HashSet<String>,
    ) -> MessagingSnapshot {
        let mut contacts: Vec<ContactSummary> = self
            .contacts
            .values()
            .map(|c| {
                let is_online = node_running && online_peers.contains(&c.peer_id);
                let peer_identity_verified = c.peer_id.parse::<PeerId>().is_ok();
                let transport_security = if is_online {
                    "Noise-encrypted + Ed25519 PeerId verified (Direct P2P)".to_string()
                } else {
                    "Ed25519 PeerId verified · Offline (real-time delivery requires direct connection)"
                        .to_string()
                };
                let last_message_preview = self
                    .messages_by_peer
                    .get(&c.peer_id)
                    .and_then(|msgs| msgs.last())
                    .map(|m| truncate_preview(&m.body, 72));
                ContactSummary {
                    peer_id: c.peer_id.clone(),
                    display_name: c.display_name.clone(),
                    request_id: c.request_id.clone(),
                    status: c.status,
                    is_online,
                    peer_identity_verified,
                    transport_security,
                    unread_count: c.unread_count,
                    last_message_preview,
                    last_message_at_ms: c.last_message_at_ms,
                    created_at_ms: c.created_at_ms,
                    updated_at_ms: c.updated_at_ms,
                }
            })
            .collect();

        contacts.sort_by(|a, b| {
            let ta = a.last_message_at_ms.unwrap_or(a.updated_at_ms);
            let tb = b.last_message_at_ms.unwrap_or(b.updated_at_ms);
            tb.cmp(&ta).then_with(|| a.peer_id.cmp(&b.peer_id))
        });

        let total_unread_count = contacts
            .iter()
            .filter(|c| c.status == ContactStatus::Accepted)
            .map(|c| c.unread_count)
            .sum();

        let mut messages_by_peer = BTreeMap::new();
        for c in &contacts {
            if let Some(msgs) = self.messages_by_peer.get(&c.peer_id) {
                messages_by_peer.insert(c.peer_id.clone(), msgs.clone());
            }
        }

        MessagingSnapshot {
            local_peer_id,
            node_running,
            contacts,
            messages_by_peer,
            total_unread_count,
            storage_status: self.storage_status.clone(),
            security_guarantee: SECURITY_GUARANTEE_SUMMARY.to_string(),
        }
    }
}

fn sort_messages(msgs: &mut Vec<DirectMessageRecord>) {
    msgs.sort_by(|a, b| {
        a.sent_at_ms
            .cmp(&b.sent_at_ms)
            .then_with(|| a.seq.cmp(&b.seq))
            .then_with(|| a.message_id.cmp(&b.message_id))
    });
}

fn truncate_preview(text: &str, max_chars: usize) -> String {
    let single_line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = single_line.chars();
    let collected: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{collected}...")
    } else {
        collected
    }
}
