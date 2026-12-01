use serde::Serialize;

pub const MAX_LIFECYCLE_LOG_ENTRIES: usize = 60;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionLifecycleLog {
    pub timestamp_ms: u64,
    pub local_peer_id: String,
    pub remote_peer_id: Option<String>,
    pub connection_id: Option<String>,
    pub event_type: String,
    pub connection_state: String,
    pub request_id: Option<String>,
    pub approval_deadline_ms: Option<u64>,
    pub reason: Option<String>,
    pub initiator: Option<String>,
}

impl ConnectionLifecycleLog {
    pub fn emit_to_stderr(&self) {
        eprintln!(
            "[SHADOWSHARE-NET] ts={} event={} state={} local_peer={} remote_peer={} conn={} req={} deadline={} initiator={} reason={}",
            self.timestamp_ms,
            self.event_type,
            self.connection_state,
            self.local_peer_id,
            self.remote_peer_id.as_deref().unwrap_or("-"),
            self.connection_id.as_deref().unwrap_or("-"),
            self.request_id.as_deref().unwrap_or("-"),
            self.approval_deadline_ms
                .map(|d| d.to_string())
                .unwrap_or_else(|| "-".to_string()),
            self.initiator.as_deref().unwrap_or("-"),
            self.reason.as_deref().unwrap_or("-"),
        );
    }
}
