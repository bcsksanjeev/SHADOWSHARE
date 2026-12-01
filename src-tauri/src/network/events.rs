use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use libp2p::{Multiaddr, PeerId, swarm::DialError};

use super::logging::{ConnectionLifecycleLog, MAX_LIFECYCLE_LOG_ENTRIES};
use super::state::{
    ConnectedPeerInfo, DiscoveredPeerInfo, PeerConnectionAttemptInfo, PeerConnectionState,
    PendingConnectionRequest,
};

#[derive(Debug, Clone)]
pub struct ActivePeerConnection {
    pub peer_id: String,
    pub address: String,
    pub connection_ids: Vec<String>,
    pub connected_at: Instant,
    pub connected_at_ms: u64,
}

#[derive(Debug, Clone)]
pub struct PendingInboundRecord {
    pub request_id: String,
    pub peer_id: String,
    pub connection_id: String,
    pub remote_address: String,
    pub received_at_ms: u64,
    pub expires_at_ms: u64,
    pub expires_at: Instant,
}

#[derive(Debug, Clone, Default)]
pub struct RemoteDiscoveryState {
    pub last_active_generation: Option<u64>,
    pub withdrawn_generation: Option<u64>,
    pub withdrawn_at: Option<Instant>,
}

#[derive(Debug)]
pub struct RuntimeTelemetry {
    pub listening_addresses: Vec<String>,
    pub discovered_peers: BTreeMap<String, DiscoveredPeerInfo>,
    pub discovered_addr_deadlines: BTreeMap<(String, String), Instant>,
    pub local_discovery_active: bool,
    pub local_discovery_generation: u64,
    pub remote_discovery_states: BTreeMap<String, RemoteDiscoveryState>,
    pub withdrawal_suppression_window: Duration,
    pub status_version: u64,
    /// Only connections that have completed Noise authentication AND explicit user approval.
    pub active_connections: BTreeMap<String, ActivePeerConnection>,
    /// Tracks remote addresses of Noise-authenticated connections awaiting approval.
    pub unapproved_connections: BTreeMap<String, (String, String)>,
    /// Pending incoming approval requests keyed by `request_id`.
    pub pending_requests: BTreeMap<String, PendingInboundRecord>,
    pub connection_states: BTreeMap<String, PeerConnectionAttemptInfo>,
    pub recent_events: VecDeque<ConnectionLifecycleLog>,
    pub last_error: Option<String>,
    pub discovery_error: Option<String>,
}

impl Default for RuntimeTelemetry {
    fn default() -> Self {
        Self {
            listening_addresses: Vec::new(),
            discovered_peers: BTreeMap::new(),
            discovered_addr_deadlines: BTreeMap::new(),
            local_discovery_active: false,
            local_discovery_generation: 0,
            remote_discovery_states: BTreeMap::new(),
            withdrawal_suppression_window: Duration::from_secs(5),
            status_version: 0,
            active_connections: BTreeMap::new(),
            unapproved_connections: BTreeMap::new(),
            pending_requests: BTreeMap::new(),
            connection_states: BTreeMap::new(),
            recent_events: VecDeque::new(),
            last_error: None,
            discovery_error: None,
        }
    }
}

impl RuntimeTelemetry {
    pub fn bump_status_version(&mut self) -> u64 {
        self.status_version = self.status_version.saturating_add(1);
        self.status_version
    }

    pub fn push_lifecycle_log(&mut self, entry: ConnectionLifecycleLog) {
        entry.emit_to_stderr();
        if self.recent_events.len() >= MAX_LIFECYCLE_LOG_ENTRIES {
            self.recent_events.pop_front();
        }
        self.recent_events.push_back(entry);
    }

    fn log_discovery_event(
        &mut self,
        timestamp_ms: u64,
        local_peer_id: &str,
        event_type: &str,
        connection_state: &str,
        remote_peer_id: Option<String>,
        remote_address: Option<String>,
        discovery_generation: Option<u64>,
        reason: String,
        initiator: &str,
    ) {
        self.push_lifecycle_log(ConnectionLifecycleLog {
            timestamp_ms,
            local_peer_id: local_peer_id.to_string(),
            remote_peer_id,
            connection_id: None,
            remote_address,
            discovery_generation,
            event_type: event_type.to_string(),
            connection_state: connection_state.to_string(),
            request_id: None,
            approval_deadline_ms: None,
            reason: Some(reason),
            initiator: Some(initiator.to_string()),
        });
    }

    pub fn set_local_discovery_started(
        &mut self,
        local_peer_id: &str,
        generation: u64,
        now_ms: u64,
        reason: &str,
    ) {
        self.local_discovery_active = true;
        self.local_discovery_generation = generation;
        self.discovery_error = None;
        self.bump_status_version();
        self.log_discovery_event(
            now_ms,
            local_peer_id,
            "DiscoveryStarted",
            "Active",
            None,
            None,
            Some(generation),
            reason.to_string(),
            "local",
        );
    }

    pub fn set_local_discovery_stopped(
        &mut self,
        local_peer_id: &str,
        generation: u64,
        now_ms: u64,
        reason: &str,
    ) {
        self.local_discovery_active = false;
        self.local_discovery_generation = generation;
        self.discovery_error = None;
        let cleared_peers: Vec<String> = self.discovered_peers.keys().cloned().collect();
        self.discovered_peers.clear();
        self.discovered_addr_deadlines.clear();
        self.bump_status_version();

        for peer_id in cleared_peers {
            self.log_discovery_event(
                now_ms,
                local_peer_id,
                "DiscoveredPeerRemoved",
                "Inactive",
                Some(peer_id),
                None,
                Some(generation),
                "Cleared on local discovery stop".to_string(),
                "local",
            );
        }

        self.log_discovery_event(
            now_ms,
            local_peer_id,
            "DiscoveryStopped",
            "Inactive",
            None,
            None,
            Some(generation),
            reason.to_string(),
            "local",
        );
    }

    /// Convenience helper preserving earlier callers & tests without explicit generation tracking.
    #[cfg(test)]
    pub fn record_discovered_peers<I>(
        &mut self,
        entries: I,
        local_peer_id: Option<&str>,
        now_ms: u64,
        ttl: Duration,
    ) where
        I: IntoIterator<Item = (PeerId, Multiaddr)>,
    {
        let _ = self.record_discovered_peers_with_generation(
            entries,
            local_peer_id,
            Instant::now(),
            now_ms,
            ttl,
            None,
            false,
        );
    }

    /// Generation-aware, anti-resurrection recording of discovered `(PeerId, Multiaddr)` entries.
    #[allow(clippy::too_many_arguments)]
    pub fn record_discovered_peers_with_generation<I>(
        &mut self,
        entries: I,
        local_peer_id: Option<&str>,
        now: Instant,
        now_ms: u64,
        ttl: Duration,
        remote_generation: Option<u64>,
        require_local_active: bool,
    ) -> usize
    where
        I: IntoIterator<Item = (PeerId, Multiaddr)>,
    {
        let local_label = local_peer_id.unwrap_or("local");

        if require_local_active && !self.local_discovery_active {
            for (peer_id, addr) in entries {
                let peer_str = peer_id.to_string();
                if local_peer_id == Some(peer_str.as_str()) {
                    continue;
                }
                self.log_discovery_event(
                    now_ms,
                    local_label,
                    "StaleDiscoveryEventIgnored",
                    "Inactive",
                    Some(peer_str),
                    Some(addr.to_string()),
                    remote_generation.or(Some(self.local_discovery_generation)),
                    "Ignored mDNS announcement while local discovery is inactive".to_string(),
                    "remote",
                );
            }
            return 0;
        }

        let deadline = now + ttl;
        let mut accepted = 0usize;

        for (peer_id, addr) in entries {
            let peer_str = peer_id.to_string();
            if local_peer_id == Some(peer_str.as_str()) {
                continue;
            }
            let addr_str = addr.to_string();

            if let Some(state) = self.remote_discovery_states.get(&peer_str) {
                if let Some(disc_gen) = remote_generation {
                    if let Some(wg) = state.withdrawn_generation {
                        if disc_gen <= wg {
                            self.log_discovery_event(
                                now_ms,
                                local_label,
                                "StaleDiscoveryEventIgnored",
                                "Withdrawn",
                                Some(peer_str),
                                Some(addr_str),
                                Some(disc_gen),
                                format!(
                                    "Ignored stale discovery generation {disc_gen} <= withdrawn generation {wg}"
                                ),
                                "remote",
                            );
                            continue;
                        }
                    }
                    if let Some(ag) = state.last_active_generation {
                        if disc_gen < ag {
                            self.log_discovery_event(
                                now_ms,
                                local_label,
                                "StaleDiscoveryEventIgnored",
                                "StaleGeneration",
                                Some(peer_str),
                                Some(addr_str),
                                Some(disc_gen),
                                format!(
                                    "Ignored out-of-order discovery generation {disc_gen} < active generation {ag}"
                                ),
                                "remote",
                            );
                            continue;
                        }
                    }
                } else if let Some(withdrawn_at) = state.withdrawn_at {
                    if now.saturating_duration_since(withdrawn_at)
                        < self.withdrawal_suppression_window
                    {
                        self.log_discovery_event(
                            now_ms,
                            local_label,
                            "StaleDiscoveryEventIgnored",
                            "Withdrawn",
                            Some(peer_str),
                            Some(addr_str),
                            state.withdrawn_generation,
                            "Ignored untagged announcement within post-withdrawal suppression window"
                                .to_string(),
                            "remote",
                        );
                        continue;
                    }
                }
            }

            let state_entry = self
                .remote_discovery_states
                .entry(peer_str.clone())
                .or_default();
            if let Some(disc_gen) = remote_generation {
                state_entry.last_active_generation = Some(
                    state_entry
                        .last_active_generation
                        .map_or(disc_gen, |cur| cur.max(disc_gen)),
                );
                if state_entry
                    .withdrawn_generation
                    .is_some_and(|wg| disc_gen > wg)
                {
                    state_entry.withdrawn_generation = None;
                    state_entry.withdrawn_at = None;
                }
            } else if state_entry.withdrawn_at.is_some_and(|wat| {
                now.saturating_duration_since(wat) >= self.withdrawal_suppression_window
            }) {
                state_entry.withdrawn_at = None;
                state_entry.withdrawn_generation = None;
            }

            let is_connected = self.active_connections.contains_key(&peer_str);
            self.discovered_addr_deadlines
                .insert((peer_str.clone(), addr_str.clone()), deadline);

            let is_new_peer = !self.discovered_peers.contains_key(&peer_str);
            let record = self
                .discovered_peers
                .entry(peer_str.clone())
                .or_insert_with(|| DiscoveredPeerInfo {
                    peer_id: peer_str.clone(),
                    addresses: Vec::new(),
                    first_discovered_at_ms: now_ms,
                    last_discovered_at_ms: now_ms,
                    is_connected,
                });

            let is_new_addr = !record.addresses.contains(&addr_str);
            if is_new_addr {
                record.addresses.push(addr_str.clone());
            }
            record.last_discovered_at_ms = now_ms;
            record.is_connected = is_connected;

            if is_new_peer {
                self.log_discovery_event(
                    now_ms,
                    local_label,
                    "MdnsPeerDiscovered",
                    "Discovered",
                    Some(peer_str.clone()),
                    Some(addr_str.clone()),
                    remote_generation,
                    "Discovered remote peer via local mDNS".to_string(),
                    "remote",
                );
            }
            if is_new_addr {
                self.log_discovery_event(
                    now_ms,
                    local_label,
                    "MdnsAddressDiscovered",
                    "Discovered",
                    Some(peer_str),
                    Some(addr_str),
                    remote_generation,
                    "Recorded advertised LAN address for discovered peer".to_string(),
                    "remote",
                );
                self.bump_status_version();
            }
            accepted += 1;
        }

        accepted
    }

    /// Removes expired `(PeerId, Multiaddr)` entries from mDNS without touching active connections.
    pub fn expire_discovered_peers_logged<I>(
        &mut self,
        entries: I,
        local_peer_id: Option<&str>,
        now_ms: u64,
    ) where
        I: IntoIterator<Item = (PeerId, Multiaddr)>,
    {
        let local_label = local_peer_id.unwrap_or("local");
        for (peer_id, addr) in entries {
            let peer_str = peer_id.to_string();
            let addr_str = addr.to_string();
            let existed = self
                .discovered_addr_deadlines
                .remove(&(peer_str.clone(), addr_str.clone()))
                .is_some();

            let mut removed_addr = false;
            let remove_peer = if let Some(record) = self.discovered_peers.get_mut(&peer_str) {
                let before = record.addresses.len();
                record.addresses.retain(|a| a != &addr_str);
                removed_addr = record.addresses.len() < before;
                record.addresses.is_empty()
            } else {
                false
            };

            if existed || removed_addr {
                self.log_discovery_event(
                    now_ms,
                    local_label,
                    "MdnsAddressExpired",
                    if remove_peer { "Removed" } else { "Discovered" },
                    Some(peer_str.clone()),
                    Some(addr_str),
                    self.remote_discovery_states
                        .get(&peer_str)
                        .and_then(|s| s.last_active_generation),
                    "mDNS address TTL elapsed".to_string(),
                    "system",
                );
                self.bump_status_version();
            }

            if remove_peer {
                self.discovered_peers.remove(&peer_str);
                self.log_discovery_event(
                    now_ms,
                    local_label,
                    "DiscoveredPeerRemoved",
                    "Expired",
                    Some(peer_str),
                    None,
                    None,
                    "Removed discovered peer after all advertised addresses expired".to_string(),
                    "system",
                );
                self.bump_status_version();
            }
        }
    }

    /// Idempotent withdrawal of a remote peer (supports withdrawal arriving BEFORE or AFTER mDNS registration).
    #[allow(clippy::too_many_arguments)]
    pub fn withdraw_discovered_peer(
        &mut self,
        peer_id: &str,
        local_peer_id: Option<&str>,
        remote_generation: Option<u64>,
        reason: &str,
        now: Instant,
        now_ms: u64,
    ) -> bool {
        let local_label = local_peer_id.unwrap_or("local");
        if let Some(disc_gen) = remote_generation {
            if let Some(existing) = self.remote_discovery_states.get(peer_id) {
                if let Some(active_gen) = existing.last_active_generation {
                    if disc_gen < active_gen {
                        self.log_discovery_event(
                            now_ms,
                            local_label,
                            "StaleDiscoveryEventIgnored",
                            "Discovered",
                            Some(peer_id.to_string()),
                            None,
                            Some(disc_gen),
                            format!(
                                "Ignored stale withdrawal generation {disc_gen} < active generation {active_gen}"
                            ),
                            "remote",
                        );
                        return false;
                    }
                }
            }
        }

        let state = self
            .remote_discovery_states
            .entry(peer_id.to_string())
            .or_default();
        let effective_gen = remote_generation.or(state.last_active_generation);
        if let Some(g) = effective_gen {
            state.withdrawn_generation =
                Some(state.withdrawn_generation.map_or(g, |cur| cur.max(g)));
        }
        state.withdrawn_at = Some(now);

        self.log_discovery_event(
            now_ms,
            local_label,
            "DiscoveryWithdrawalReceived",
            "Withdrawn",
            Some(peer_id.to_string()),
            None,
            effective_gen,
            reason.to_string(),
            "remote",
        );

        let removed = self.remove_discovered_peer(peer_id);
        if removed {
            self.log_discovery_event(
                now_ms,
                local_label,
                "DiscoveredPeerRemoved",
                "Withdrawn",
                Some(peer_id.to_string()),
                None,
                effective_gen,
                reason.to_string(),
                "remote",
            );
        }
        removed
    }

    /// Immediately removes a peer from `discovered_peers` (e.g. on mDNS withdrawal),
    /// while leaving any approved `active_connections` untouched.
    pub fn remove_discovered_peer(&mut self, peer_id: &str) -> bool {
        self.discovered_addr_deadlines
            .retain(|(p, _), _| p != peer_id);
        let removed = self.discovered_peers.remove(peer_id).is_some();
        if removed {
            self.bump_status_version();
        }
        removed
    }

    /// Fallback expiration sweep ensuring stale mDNS entries cannot survive indefinitely.
    #[cfg(test)]
    pub fn expire_stale_discovered_peers(&mut self, now: Instant) -> Vec<String> {
        self.expire_stale_discovered_peers_logged(now, None, current_epoch_ms())
    }

    pub fn expire_stale_discovered_peers_logged(
        &mut self,
        now: Instant,
        local_peer_id: Option<&str>,
        now_ms: u64,
    ) -> Vec<String> {
        let local_label = local_peer_id.unwrap_or("local");
        let expired_pairs: Vec<(String, String)> = self
            .discovered_addr_deadlines
            .iter()
            .filter(|(_, deadline)| now >= **deadline)
            .map(|(k, _)| k.clone())
            .collect();

        let mut removed_peers = Vec::new();
        for (peer_str, addr_str) in expired_pairs {
            self.discovered_addr_deadlines
                .remove(&(peer_str.clone(), addr_str.clone()));
            let remove_peer = if let Some(record) = self.discovered_peers.get_mut(&peer_str) {
                record.addresses.retain(|a| a != &addr_str);
                record.addresses.is_empty()
            } else {
                false
            };
            self.log_discovery_event(
                now_ms,
                local_label,
                "MdnsAddressExpired",
                if remove_peer { "Expired" } else { "Discovered" },
                Some(peer_str.clone()),
                Some(addr_str),
                self.remote_discovery_states
                    .get(&peer_str)
                    .and_then(|s| s.last_active_generation),
                "Address expiration sweep elapsed without refresh".to_string(),
                "system",
            );
            self.bump_status_version();
            if remove_peer {
                self.discovered_peers.remove(&peer_str);
                removed_peers.push(peer_str.clone());
                self.log_discovery_event(
                    now_ms,
                    local_label,
                    "DiscoveredPeerRemoved",
                    "Expired",
                    Some(peer_str),
                    None,
                    None,
                    "All advertised LAN addresses expired".to_string(),
                    "system",
                );
                self.bump_status_version();
            }
        }
        removed_peers
    }

    pub fn mark_connecting(&mut self, peer_id: &str, address: Option<String>, now_ms: u64) {
        self.connection_states.insert(
            peer_id.to_string(),
            PeerConnectionAttemptInfo {
                peer_id: peer_id.to_string(),
                address,
                state: PeerConnectionState::Connecting,
                last_error: None,
                updated_at_ms: now_ms,
            },
        );
    }

    pub fn mark_pending_approval(&mut self, peer_id: &str, address: Option<String>, now_ms: u64) {
        self.connection_states.insert(
            peer_id.to_string(),
            PeerConnectionAttemptInfo {
                peer_id: peer_id.to_string(),
                address,
                state: PeerConnectionState::PendingApproval,
                last_error: None,
                updated_at_ms: now_ms,
            },
        );
    }

    pub fn record_approved_connection(
        &mut self,
        peer_id: &str,
        connection_id: &str,
        address: String,
        now_ms: u64,
    ) {
        self.unapproved_connections.remove(connection_id);

        let entry = self
            .active_connections
            .entry(peer_id.to_string())
            .or_insert_with(|| ActivePeerConnection {
                peer_id: peer_id.to_string(),
                address: address.clone(),
                connection_ids: Vec::new(),
                connected_at: Instant::now(),
                connected_at_ms: now_ms,
            });

        if !entry.connection_ids.iter().any(|id| id == connection_id) {
            entry.connection_ids.push(connection_id.to_string());
        }
        entry.address = address.clone();

        if let Some(discovered) = self.discovered_peers.get_mut(peer_id) {
            discovered.is_connected = true;
        }

        self.connection_states.insert(
            peer_id.to_string(),
            PeerConnectionAttemptInfo {
                peer_id: peer_id.to_string(),
                address: Some(address),
                state: PeerConnectionState::Connected,
                last_error: None,
                updated_at_ms: now_ms,
            },
        );
        self.bump_status_version();
    }

    pub fn record_connection_closed(
        &mut self,
        peer_id: &str,
        connection_id: &str,
        remaining_established: usize,
        reason: Option<String>,
        now_ms: u64,
    ) {
        self.unapproved_connections.remove(connection_id);
        let removed_pending = self
            .pending_requests
            .values()
            .any(|req| req.connection_id == connection_id);
        self.pending_requests
            .retain(|_, req| req.connection_id != connection_id);

        let should_remove_active = if let Some(entry) = self.active_connections.get_mut(peer_id) {
            let had_matching_conn = entry.connection_ids.iter().any(|id| id == connection_id);
            entry.connection_ids.retain(|id| id != connection_id);
            had_matching_conn && (entry.connection_ids.is_empty() || remaining_established == 0)
        } else {
            false
        };

        if should_remove_active {
            let last_addr = self.active_connections.remove(peer_id).map(|c| c.address);

            if let Some(discovered) = self.discovered_peers.get_mut(peer_id) {
                discovered.is_connected = false;
            }

            let existing_addr = last_addr.or_else(|| {
                self.connection_states
                    .get(peer_id)
                    .and_then(|s| s.address.clone())
            });

            self.connection_states.insert(
                peer_id.to_string(),
                PeerConnectionAttemptInfo {
                    peer_id: peer_id.to_string(),
                    address: existing_addr,
                    state: PeerConnectionState::Disconnected,
                    last_error: reason,
                    updated_at_ms: now_ms,
                },
            );
            self.bump_status_version();
        } else if removed_pending && !self.active_connections.contains_key(peer_id) {
            let existing_addr = self
                .connection_states
                .get(peer_id)
                .and_then(|s| s.address.clone());
            let should_update = self.connection_states.get(peer_id).is_none_or(|s| {
                !matches!(
                    s.state,
                    PeerConnectionState::Rejected | PeerConnectionState::Failed
                )
            });
            if should_update {
                self.connection_states.insert(
                    peer_id.to_string(),
                    PeerConnectionAttemptInfo {
                        peer_id: peer_id.to_string(),
                        address: existing_addr,
                        state: PeerConnectionState::Disconnected,
                        last_error: reason.or_else(|| {
                            Some("Remote peer disconnected before approval.".to_string())
                        }),
                        updated_at_ms: now_ms,
                    },
                );
                self.bump_status_version();
            }
        }
    }

    pub fn record_connection_rejected(&mut self, peer_id: &str, reason: String, now_ms: u64) {
        if let Some(discovered) = self.discovered_peers.get_mut(peer_id) {
            discovered.is_connected = self.active_connections.contains_key(peer_id);
        }

        let existing_addr = self
            .connection_states
            .get(peer_id)
            .and_then(|s| s.address.clone());

        self.connection_states.insert(
            peer_id.to_string(),
            PeerConnectionAttemptInfo {
                peer_id: peer_id.to_string(),
                address: existing_addr,
                state: PeerConnectionState::Rejected,
                last_error: Some(reason),
                updated_at_ms: now_ms,
            },
        );
        self.bump_status_version();
    }

    pub fn record_connection_failed(&mut self, peer_id: &str, error_msg: String, now_ms: u64) {
        if let Some(discovered) = self.discovered_peers.get_mut(peer_id) {
            discovered.is_connected = self.active_connections.contains_key(peer_id);
        }

        let existing_addr = self
            .connection_states
            .get(peer_id)
            .and_then(|s| s.address.clone());

        self.connection_states.insert(
            peer_id.to_string(),
            PeerConnectionAttemptInfo {
                peer_id: peer_id.to_string(),
                address: existing_addr,
                state: PeerConnectionState::Failed,
                last_error: Some(error_msg),
                updated_at_ms: now_ms,
            },
        );
        self.bump_status_version();
    }

    pub fn connected_peer_details(&self) -> Vec<ConnectedPeerInfo> {
        self.active_connections
            .values()
            .map(|conn| ConnectedPeerInfo {
                peer_id: conn.peer_id.clone(),
                address: conn.address.clone(),
                connection_ids: conn.connection_ids.clone(),
                connected_at_ms: conn.connected_at_ms,
                duration_seconds: conn.connected_at.elapsed().as_secs(),
                state: PeerConnectionState::Connected,
            })
            .collect()
    }

    pub fn pending_request_snapshots(&self) -> Vec<PendingConnectionRequest> {
        let now = Instant::now();
        self.pending_requests
            .values()
            .map(|req| {
                let remaining_seconds = req.expires_at.saturating_duration_since(now).as_secs();
                PendingConnectionRequest {
                    request_id: req.request_id.clone(),
                    peer_id: req.peer_id.clone(),
                    connection_id: req.connection_id.clone(),
                    remote_address: req.remote_address.clone(),
                    authentication_status: "Noise Authenticated".to_string(),
                    received_at_ms: req.received_at_ms,
                    expires_at_ms: req.expires_at_ms,
                    remaining_seconds,
                }
            })
            .collect()
    }
}

pub fn verify_expected_peer_id(expected: &PeerId, actual: &PeerId) -> Result<(), String> {
    if expected == actual {
        Ok(())
    } else {
        Err(format!(
            "Remote Noise identity mismatch: expected {expected}, got {actual}."
        ))
    }
}

pub fn format_dial_error(err: &DialError, expected_peer: Option<&PeerId>) -> String {
    match err {
        DialError::WrongPeerId { obtained, .. } => match expected_peer {
            Some(expected) => {
                format!("Remote Noise identity mismatch: expected {expected}, got {obtained}.")
            }
            None => format!("Remote Noise identity mismatch: got {obtained}."),
        },
        DialError::DialPeerConditionFalse(_) => {
            "Connection attempt already in progress or peer is already connected.".to_string()
        }
        DialError::NoAddresses => {
            "No valid dialable addresses available for this peer.".to_string()
        }
        other => format!("Connection attempt failed: {other}"),
    }
}

pub fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_peer() -> PeerId {
        PeerId::random()
    }

    #[test]
    fn record_discovered_peers_deduplicates_peers_and_addresses() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let addr1: Multiaddr = "/ip4/192.168.1.42/tcp/51000".parse().unwrap();
        let addr2: Multiaddr = "/ip4/192.168.1.42/tcp/51001".parse().unwrap();

        telemetry.record_discovered_peers(
            vec![(peer, addr1.clone()), (peer, addr1.clone())],
            None,
            1000,
            Duration::from_secs(18),
        );
        telemetry.record_discovered_peers(
            vec![(peer, addr2.clone())],
            None,
            2000,
            Duration::from_secs(18),
        );

        assert_eq!(telemetry.discovered_peers.len(), 1);
        let entry = telemetry.discovered_peers.get(&peer.to_string()).unwrap();
        assert_eq!(entry.addresses.len(), 2);
        assert_eq!(entry.first_discovered_at_ms, 1000);
        assert_eq!(entry.last_discovered_at_ms, 2000);
        assert!(!entry.is_connected);
    }

    #[test]
    fn record_discovered_peers_ignores_local_peer_id() {
        let mut telemetry = RuntimeTelemetry::default();
        let local = sample_peer();
        let addr: Multiaddr = "/ip4/192.168.1.10/tcp/40000".parse().unwrap();

        telemetry.record_discovered_peers(
            vec![(local, addr)],
            Some(&local.to_string()),
            1000,
            Duration::from_secs(18),
        );
        assert!(telemetry.discovered_peers.is_empty());
    }

    #[test]
    fn expire_discovered_peers_and_ttl_sweep_preserve_active_connections() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let peer_str = peer.to_string();
        let addr: Multiaddr = "/ip4/192.168.1.42/tcp/51000".parse().unwrap();

        telemetry.record_approved_connection(&peer_str, "conn-1", addr.to_string(), 1000);
        telemetry.record_discovered_peers(
            vec![(peer, addr.clone())],
            None,
            1000,
            Duration::from_millis(50),
        );
        assert_eq!(telemetry.discovered_peers.len(), 1);

        let removed =
            telemetry.expire_stale_discovered_peers(Instant::now() + Duration::from_millis(100));
        assert_eq!(removed, vec![peer_str.clone()]);
        assert!(telemetry.discovered_peers.is_empty());
        // Approved connection must remain alive!
        assert!(telemetry.active_connections.contains_key(&peer_str));
    }

    #[test]
    fn removing_discovered_peer_does_not_disconnect_approved_peer() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let peer_str = peer.to_string();
        let addr: Multiaddr = "/ip4/192.168.1.42/tcp/51000".parse().unwrap();

        telemetry.record_approved_connection(&peer_str, "conn-1", addr.to_string(), 1000);
        telemetry.record_discovered_peers(vec![(peer, addr)], None, 1000, Duration::from_secs(18));

        assert!(telemetry.remove_discovered_peer(&peer_str));
        assert!(telemetry.discovered_peers.is_empty());
        assert_eq!(telemetry.active_connections.len(), 1);
    }

    #[test]
    fn connection_close_removes_only_matching_connection_id_and_preserves_other_active() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let peer_str = peer.to_string();
        let addr: Multiaddr = "/ip4/192.168.1.50/tcp/55000".parse().unwrap();

        telemetry.record_discovered_peers(
            vec![(peer, addr.clone())],
            None,
            1000,
            Duration::from_secs(18),
        );
        telemetry.record_approved_connection(&peer_str, "conn-1", addr.to_string(), 1200);
        telemetry.record_approved_connection(&peer_str, "conn-2", addr.to_string(), 1300);

        telemetry.record_connection_closed(&peer_str, "conn-unknown", 1, None, 1350);
        assert_eq!(
            telemetry
                .active_connections
                .get(&peer_str)
                .unwrap()
                .connection_ids,
            vec!["conn-1", "conn-2"]
        );

        telemetry.record_connection_closed(&peer_str, "conn-1", 1, None, 1400);
        assert_eq!(telemetry.active_connections.len(), 1);

        telemetry.record_connection_closed(
            &peer_str,
            "conn-2",
            0,
            Some("Remote peer disconnected.".to_string()),
            1500,
        );
        assert!(telemetry.active_connections.is_empty());
        assert_eq!(
            telemetry.connection_states.get(&peer_str).unwrap().state,
            PeerConnectionState::Disconnected
        );
    }

    #[test]
    fn verify_expected_peer_id_rejects_mismatch() {
        let expected = sample_peer();
        let actual = sample_peer();
        assert!(verify_expected_peer_id(&expected, &expected).is_ok());
        assert!(
            verify_expected_peer_id(&expected, &actual)
                .unwrap_err()
                .contains("Remote Noise identity mismatch")
        );
    }

    #[test]
    fn partial_address_expiration_keeps_peer_until_all_addresses_expire() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let peer_str = peer.to_string();
        let addr1: Multiaddr = "/ip4/192.168.1.40/tcp/4001".parse().unwrap();
        let addr2: Multiaddr = "/ip4/10.0.0.40/tcp/4001".parse().unwrap();
        let t0 = Instant::now();

        telemetry.set_local_discovery_started("local", 1, 1000, "started");
        telemetry.record_discovered_peers_with_generation(
            vec![(peer, addr1.clone())],
            Some("local"),
            t0,
            1000,
            Duration::from_secs(10),
            Some(10),
            true,
        );
        telemetry.record_discovered_peers_with_generation(
            vec![(peer, addr2.clone())],
            Some("local"),
            t0 + Duration::from_secs(6),
            7000,
            Duration::from_secs(10),
            Some(10),
            true,
        );
        assert_eq!(
            telemetry
                .discovered_peers
                .get(&peer_str)
                .unwrap()
                .addresses
                .len(),
            2
        );

        // At t0 + 11s: addr1 expires, addr2 remains valid until t0 + 16s
        let removed_early = telemetry.expire_stale_discovered_peers_logged(
            t0 + Duration::from_secs(11),
            Some("local"),
            12000,
        );
        assert!(removed_early.is_empty());
        let entry = telemetry.discovered_peers.get(&peer_str).unwrap();
        assert_eq!(entry.addresses, vec![addr2.to_string()]);
        assert_eq!(telemetry.discovered_addr_deadlines.len(), 1);

        // At t0 + 17s: addr2 also expires -> peer completely removed
        let removed_final = telemetry.expire_stale_discovered_peers_logged(
            t0 + Duration::from_secs(17),
            Some("local"),
            18000,
        );
        assert_eq!(removed_final, vec![peer_str.clone()]);
        assert!(!telemetry.discovered_peers.contains_key(&peer_str));
        assert!(telemetry.discovered_addr_deadlines.is_empty());
    }

    #[test]
    fn withdrawal_before_and_after_registration_blocks_stale_resurrection_and_allows_fresh_gen() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer_a = sample_peer();
        let peer_b = sample_peer();
        let peer_a_str = peer_a.to_string();
        let peer_b_str = peer_b.to_string();
        let addr_a: Multiaddr = "/ip4/192.168.1.15/tcp/42000".parse().unwrap();
        let addr_b: Multiaddr = "/ip4/192.168.1.16/tcp/42001".parse().unwrap();
        let t0 = Instant::now();

        telemetry.set_local_discovery_started("local", 1, 1000, "started");

        // 1. Peer A withdraws BEFORE Peer A registration arrives
        let pre_removed = telemetry.withdraw_discovered_peer(
            &peer_a_str,
            Some("local"),
            Some(5),
            "Pre-registration withdrawal",
            t0,
            1000,
        );
        assert!(!pre_removed);

        // Delayed gen-5 announcement for Peer A must NOT register Peer A
        let count = telemetry.record_discovered_peers_with_generation(
            vec![(peer_a, addr_a.clone())],
            Some("local"),
            t0 + Duration::from_millis(50),
            1050,
            Duration::from_secs(15),
            Some(5),
            true,
        );
        assert_eq!(count, 0);
        assert!(!telemetry.discovered_peers.contains_key(&peer_a_str));
        assert!(
            telemetry
                .recent_events
                .iter()
                .any(|e| e.event_type == "StaleDiscoveryEventIgnored"
                    && e.remote_peer_id.as_deref() == Some(peer_a_str.as_str()))
        );

        // 2. Peer B registers cleanly on gen 7, and also receives fresh Peer A on gen 6 (>5)
        telemetry.record_discovered_peers_with_generation(
            vec![(peer_b, addr_b.clone())],
            Some("local"),
            t0 + Duration::from_millis(100),
            1100,
            Duration::from_secs(15),
            Some(7),
            true,
        );
        telemetry.record_discovered_peers_with_generation(
            vec![(peer_a, addr_a.clone())],
            Some("local"),
            t0 + Duration::from_millis(100),
            1100,
            Duration::from_secs(15),
            Some(6),
            true,
        );
        assert_eq!(telemetry.discovered_peers.len(), 2);

        // 3. Peer A withdraws gen 6 -> removed while Peer B stays discovered
        assert!(telemetry.withdraw_discovered_peer(
            &peer_a_str,
            Some("local"),
            Some(6),
            "Peer A stopped discovery",
            t0 + Duration::from_millis(200),
            1200,
        ));
        assert!(!telemetry.discovered_peers.contains_key(&peer_a_str));
        assert!(telemetry.discovered_peers.contains_key(&peer_b_str));

        // 4. Duplicate withdrawal for Peer A is harmless and idempotent
        assert!(!telemetry.withdraw_discovered_peer(
            &peer_a_str,
            Some("local"),
            Some(6),
            "Duplicate withdrawal",
            t0 + Duration::from_millis(210),
            1210,
        ));
        assert!(telemetry.discovered_peers.contains_key(&peer_b_str));

        // 5. Stale gen-6 announcement cannot resurrect Peer A
        let stale_retry = telemetry.record_discovered_peers_with_generation(
            vec![(peer_a, addr_a)],
            Some("local"),
            t0 + Duration::from_millis(300),
            1300,
            Duration::from_secs(15),
            Some(6),
            true,
        );
        assert_eq!(stale_retry, 0);
        assert!(!telemetry.discovered_peers.contains_key(&peer_a_str));
    }
}
