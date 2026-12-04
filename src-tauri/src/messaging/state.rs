use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::network::state::{InfrastructurePeerStatus, PeerDiscoverySource};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContactStatus {
    PendingOutgoing,
    PendingIncoming,
    Accepted,
    Rejected,
}

impl ContactStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PendingOutgoing => "PendingOutgoing",
            Self::PendingIncoming => "PendingIncoming",
            Self::Accepted => "Accepted",
            Self::Rejected => "Rejected",
        }
    }

    pub fn from_str_lossy(raw: &str) -> Self {
        match raw {
            "PendingOutgoing" => Self::PendingOutgoing,
            "PendingIncoming" => Self::PendingIncoming,
            "Accepted" => Self::Accepted,
            "Rejected" => Self::Rejected,
            _ => Self::Rejected,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageDirection {
    Outbound,
    Inbound,
}

impl MessageDirection {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Outbound => "Outbound",
            Self::Inbound => "Inbound",
        }
    }

    pub fn from_str_lossy(raw: &str) -> Self {
        match raw {
            "Outbound" => Self::Outbound,
            _ => Self::Inbound,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageDeliveryStatus {
    Sending,
    Delivered,
    Failed,
}

impl MessageDeliveryStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sending => "Sending",
            Self::Delivered => "Delivered",
            Self::Failed => "Failed",
        }
    }

    pub fn from_str_lossy(raw: &str) -> Self {
        match raw {
            "Sending" => Self::Sending,
            "Delivered" => Self::Delivered,
            _ => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredContactRecord {
    pub peer_id: String,
    pub display_name: Option<String>,
    pub request_id: Option<String>,
    pub status: ContactStatus,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub last_message_at_ms: Option<u64>,
    pub unread_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContactSummary {
    pub peer_id: String,
    pub display_name: Option<String>,
    pub request_id: Option<String>,
    pub status: ContactStatus,
    pub is_online: bool,
    pub peer_identity_verified: bool,
    pub transport_security: String,
    pub unread_count: u32,
    pub last_message_preview: Option<String>,
    pub last_message_at_ms: Option<u64>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectMessageRecord {
    pub message_id: String,
    pub peer_id: String,
    pub direction: MessageDirection,
    pub body: String,
    pub sent_at_ms: u64,
    pub seq: u64,
    pub delivery_status: MessageDeliveryStatus,
    pub error_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessagingSnapshot {
    pub local_peer_id: Option<String>,
    pub node_running: bool,
    pub contacts: Vec<ContactSummary>,
    pub messages_by_peer: BTreeMap<String, Vec<DirectMessageRecord>>,
    pub total_unread_count: u32,
    pub storage_status: String,
    pub security_guarantee: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GlobalPeerPresenceStatus {
    Online,
    Connecting,
    Connected,
    Unreachable,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalOnlinePeerInfo {
    pub peer_id: String,
    pub display_label: String,
    pub status: GlobalPeerPresenceStatus,
    pub contact_status: Option<ContactStatus>,
    pub discovery_source: PeerDiscoverySource,
    pub first_seen_at_ms: u64,
    pub last_seen_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub reachable_via_direct_addr: bool,
    pub nat_signaling_available: bool,
    pub status_detail: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalPresenceSnapshot {
    pub local_peer_id: Option<String>,
    pub node_running: bool,
    pub local_presence_active: bool,
    pub auto_presence_error: Option<String>,
    pub bootstrap_connected_count: usize,
    pub bootstrap_configured_count: usize,
    pub bootstrap_peers: Vec<InfrastructurePeerStatus>,
    pub online_user_count: usize,
    pub peers: Vec<GlobalOnlinePeerInfo>,
    pub nat_limitation_note: String,
}
