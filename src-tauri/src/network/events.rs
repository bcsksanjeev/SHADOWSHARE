use std::collections::{BTreeMap, VecDeque};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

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

#[derive(Debug, Default)]
pub struct RuntimeTelemetry {
    pub listening_addresses: Vec<String>,
    pub discovered_peers: BTreeMap<String, DiscoveredPeerInfo>,
    /// Only connections that have completed Noise authentication AND explicit user approval.
    pub active_connections: BTreeMap<String, ActivePeerConnection>,
    /// Tracks remote addresses of Noise-authenticated connections awaiting approval.
    pub unapproved_connections: BTreeMap<String, (String, String)>, // connection_id -> (peer_id, remote_addr)
    /// Pending incoming approval requests keyed by `request_id`.
    pub pending_requests: BTreeMap<String, PendingInboundRecord>,
    pub connection_states: BTreeMap<String, PeerConnectionAttemptInfo>,
    pub recent_events: VecDeque<ConnectionLifecycleLog>,
    pub last_error: Option<String>,
    pub discovery_error: Option<String>,
}

impl RuntimeTelemetry {
    pub fn push_lifecycle_log(&mut self, entry: ConnectionLifecycleLog) {
        entry.emit_to_stderr();
        if self.recent_events.len() >= MAX_LIFECYCLE_LOG_ENTRIES {
            self.recent_events.pop_front();
        }
        self.recent_events.push_back(entry);
    }

    /// Records newly discovered `(PeerId, Multiaddr)` pairs from mDNS.
    pub fn record_discovered_peers<I>(
        &mut self,
        entries: I,
        local_peer_id: Option<&str>,
        now_ms: u64,
    ) where
        I: IntoIterator<Item = (PeerId, Multiaddr)>,
    {
        for (peer_id, addr) in entries {
            let peer_str = peer_id.to_string();
            if local_peer_id == Some(peer_str.as_str()) {
                continue;
            }
            let addr_str = addr.to_string();
            let is_connected = self.active_connections.contains_key(&peer_str);

            let record = self
                .discovered_peers
                .entry(peer_str.clone())
                .or_insert_with(|| DiscoveredPeerInfo {
                    peer_id: peer_str,
                    addresses: Vec::new(),
                    first_discovered_at_ms: now_ms,
                    last_discovered_at_ms: now_ms,
                    is_connected,
                });

            if !record.addresses.contains(&addr_str) {
                record.addresses.push(addr_str);
            }
            record.last_discovered_at_ms = now_ms;
            record.is_connected = is_connected;
        }
    }

    /// Removes expired `(PeerId, Multiaddr)` entries from mDNS.
    pub fn expire_discovered_peers<I>(&mut self, entries: I)
    where
        I: IntoIterator<Item = (PeerId, Multiaddr)>,
    {
        for (peer_id, addr) in entries {
            let peer_str = peer_id.to_string();
            let addr_str = addr.to_string();
            let remove_peer = if let Some(record) = self.discovered_peers.get_mut(&peer_str) {
                record.addresses.retain(|a| a != &addr_str);
                record.addresses.is_empty()
            } else {
                false
            };

            if remove_peer {
                self.discovered_peers.remove(&peer_str);
            }
        }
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
    }

    /// Processes a connection close for a specific `connection_id`.
    /// Only removes the active peer when the matching `connection_id` was the last
    /// remaining active connection for that peer. Preserves a meaningful disconnect reason.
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

/// Verifies that the Noise-authenticated remote Peer ID matches the expected Peer ID.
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
    use std::time::Duration;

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
        );
        telemetry.record_discovered_peers(vec![(peer, addr2.clone())], None, 2000);

        assert_eq!(telemetry.discovered_peers.len(), 1);
        let entry = telemetry.discovered_peers.get(&peer.to_string()).unwrap();
        assert_eq!(entry.addresses.len(), 2);
        assert_eq!(entry.first_discovered_at_ms, 1000);
        assert_eq!(entry.last_discovered_at_ms, 2000);
        assert!(!entry.is_connected);
        assert!(telemetry.active_connections.is_empty());
    }

    #[test]
    fn record_discovered_peers_ignores_local_peer_id() {
        let mut telemetry = RuntimeTelemetry::default();
        let local = sample_peer();
        let addr: Multiaddr = "/ip4/192.168.1.10/tcp/40000".parse().unwrap();

        telemetry.record_discovered_peers(vec![(local, addr)], Some(&local.to_string()), 1000);
        assert!(telemetry.discovered_peers.is_empty());
    }

    #[test]
    fn expire_discovered_peers_removes_expired_addresses_and_empty_peers() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let addr1: Multiaddr = "/ip4/192.168.1.42/tcp/51000".parse().unwrap();
        let addr2: Multiaddr = "/ip4/192.168.1.42/tcp/51001".parse().unwrap();

        telemetry.record_discovered_peers(
            vec![(peer, addr1.clone()), (peer, addr2.clone())],
            None,
            1000,
        );
        telemetry.expire_discovered_peers(vec![(peer, addr1)]);

        assert_eq!(telemetry.discovered_peers.len(), 1);
        assert_eq!(
            telemetry
                .discovered_peers
                .get(&peer.to_string())
                .unwrap()
                .addresses,
            vec!["/ip4/192.168.1.42/tcp/51001".to_string()]
        );

        telemetry.expire_discovered_peers(vec![(peer, addr2)]);
        assert!(telemetry.discovered_peers.is_empty());
    }

    #[test]
    fn connection_close_removes_only_matching_connection_id_and_preserves_other_active() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let peer_str = peer.to_string();
        let addr: Multiaddr = "/ip4/192.168.1.50/tcp/55000".parse().unwrap();

        telemetry.record_discovered_peers(vec![(peer, addr.clone())], None, 1000);
        telemetry.record_approved_connection(&peer_str, "conn-1", addr.to_string(), 1200);
        telemetry.record_approved_connection(&peer_str, "conn-2", addr.to_string(), 1300);

        let details = telemetry.connected_peer_details();
        assert_eq!(details.len(), 1);
        assert_eq!(details[0].connection_ids, vec!["conn-1", "conn-2"]);

        // Closing an unrelated/unknown connection ID must NOT remove conn-1 or conn-2
        telemetry.record_connection_closed(
            &peer_str,
            "conn-unknown",
            1,
            Some("Unrelated".to_string()),
            1350,
        );
        assert_eq!(
            telemetry
                .active_connections
                .get(&peer_str)
                .unwrap()
                .connection_ids,
            vec!["conn-1", "conn-2"]
        );

        // Closing conn-1 leaves conn-2 active
        telemetry.record_connection_closed(
            &peer_str,
            "conn-1",
            1,
            Some("Substream closed".to_string()),
            1400,
        );
        assert_eq!(telemetry.active_connections.len(), 1);
        assert_eq!(
            telemetry
                .active_connections
                .get(&peer_str)
                .unwrap()
                .connection_ids,
            vec!["conn-2"]
        );

        // Closing conn-2 transitions to Disconnected and records reason
        telemetry.record_connection_closed(
            &peer_str,
            "conn-2",
            0,
            Some("Remote peer disconnected.".to_string()),
            1500,
        );
        assert!(telemetry.active_connections.is_empty());
        assert!(
            !telemetry
                .discovered_peers
                .get(&peer_str)
                .unwrap()
                .is_connected
        );
        let state = telemetry.connection_states.get(&peer_str).unwrap();
        assert_eq!(state.state, PeerConnectionState::Disconnected);
        assert_eq!(
            state.last_error.as_deref(),
            Some("Remote peer disconnected.")
        );
    }

    #[test]
    fn verify_expected_peer_id_rejects_mismatch() {
        let expected = sample_peer();
        let actual = sample_peer();

        assert!(verify_expected_peer_id(&expected, &expected).is_ok());
        let err = verify_expected_peer_id(&expected, &actual).unwrap_err();
        assert!(err.contains("Remote Noise identity mismatch"));
        assert!(err.contains(&expected.to_string()));
        assert!(err.contains(&actual.to_string()));
    }

    #[test]
    fn connection_failure_and_rejection_record_distinct_states() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer_a = sample_peer().to_string();
        let peer_b = sample_peer().to_string();

        telemetry.mark_connecting(&peer_a, None, 1000);
        telemetry.record_connection_failed(&peer_a, "Connection refused".to_string(), 1200);
        assert_eq!(
            telemetry.connection_states.get(&peer_a).unwrap().state,
            PeerConnectionState::Failed
        );

        telemetry.mark_pending_approval(&peer_b, None, 1000);
        telemetry.record_connection_rejected(&peer_b, "Rejected by user".to_string(), 1200);
        assert_eq!(
            telemetry.connection_states.get(&peer_b).unwrap().state,
            PeerConnectionState::Rejected
        );
        assert!(telemetry.active_connections.is_empty());
    }

    #[test]
    fn closing_unapproved_connection_clears_pending_request_with_reason() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer().to_string();
        let now = Instant::now();

        telemetry.mark_pending_approval(
            &peer,
            Some("/ip4/192.168.1.6/tcp/42943".to_string()),
            1000,
        );
        telemetry.pending_requests.insert(
            "req-1".to_string(),
            PendingInboundRecord {
                request_id: "req-1".to_string(),
                peer_id: peer.clone(),
                connection_id: "conn-99".to_string(),
                remote_address: "/ip4/192.168.1.6/tcp/42943".to_string(),
                received_at_ms: 1000,
                expires_at_ms: 31000,
                expires_at: now + Duration::from_secs(30),
            },
        );

        telemetry.record_connection_closed(
            &peer,
            "conn-99",
            0,
            Some("Remote peer disconnected before approval.".to_string()),
            2000,
        );
        assert!(telemetry.pending_requests.is_empty());
        assert_eq!(
            telemetry
                .connection_states
                .get(&peer)
                .unwrap()
                .last_error
                .as_deref(),
            Some("Remote peer disconnected before approval.")
        );
    }
}
