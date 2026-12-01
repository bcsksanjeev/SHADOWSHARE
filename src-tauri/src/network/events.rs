use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use libp2p::{
    Multiaddr, PeerId, mdns,
    swarm::{DialError, SwarmEvent},
};
use tokio::sync::oneshot;

use super::behaviour::ShadowBehaviourEvent;
use super::state::{
    ConnectedPeerInfo, DiscoveredPeerInfo, PeerConnectionAttemptInfo, PeerConnectionState,
};

#[derive(Debug, Clone)]
pub struct ActivePeerConnection {
    pub peer_id: String,
    pub address: String,
    pub connection_ids: Vec<String>,
    pub connected_at: Instant,
    pub connected_at_ms: u64,
}

#[derive(Debug, Default)]
pub struct RuntimeTelemetry {
    pub listening_addresses: Vec<String>,
    pub discovered_peers: BTreeMap<String, DiscoveredPeerInfo>,
    pub active_connections: BTreeMap<String, ActivePeerConnection>,
    pub connection_states: BTreeMap<String, PeerConnectionAttemptInfo>,
    pub last_error: Option<String>,
    pub discovery_error: Option<String>,
}

impl RuntimeTelemetry {
    /// Records newly discovered `(PeerId, Multiaddr)` pairs from mDNS.
    /// Deduplicates Peer IDs and multiaddresses, ignores `local_peer_id`,
    /// and never marks a discovered peer as connected.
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
    /// Removes the peer entirely once all of its addresses have expired.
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

    pub fn record_connection_established(
        &mut self,
        peer_id: &str,
        connection_id: &str,
        address: String,
        now_ms: u64,
    ) {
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

    pub fn record_connection_closed(
        &mut self,
        peer_id: &str,
        connection_id: &str,
        remaining_established: usize,
        now_ms: u64,
    ) {
        let should_remove = if let Some(entry) = self.active_connections.get_mut(peer_id) {
            entry.connection_ids.retain(|id| id != connection_id);
            remaining_established == 0 || entry.connection_ids.is_empty()
        } else {
            remaining_established == 0
        };

        if should_remove {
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
                    last_error: None,
                    updated_at_ms: now_ms,
                },
            );
        }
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
        other => format!("Connection failed: {other}"),
    }
}

pub fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Processes Swarm events, updating live telemetry, mDNS discovered peers,
/// authenticated connections, and pending dial replies.
pub fn handle_swarm_event(
    event: SwarmEvent<ShadowBehaviourEvent>,
    local_peer_id: &str,
    telemetry: &Arc<Mutex<RuntimeTelemetry>>,
    ready_tx: &mut Option<oneshot::Sender<Result<String, String>>>,
    pending_dials: &mut HashMap<PeerId, oneshot::Sender<Result<(), String>>>,
) {
    match event {
        SwarmEvent::NewListenAddr { address, .. } => {
            let addr_str = address.to_string();
            if let Ok(mut guard) = telemetry.lock() {
                if !guard.listening_addresses.contains(&addr_str) {
                    guard.listening_addresses.push(addr_str.clone());
                }
                guard.last_error = None;
            }
            if let Some(tx) = ready_tx.take() {
                let _ = tx.send(Ok(addr_str));
            }
        }
        SwarmEvent::ExpiredListenAddr { address, .. } => {
            let addr_str = address.to_string();
            if let Ok(mut guard) = telemetry.lock() {
                guard.listening_addresses.retain(|a| a != &addr_str);
            }
        }
        SwarmEvent::ListenerError { error, .. } => {
            let err_msg = error.to_string();
            if let Ok(mut guard) = telemetry.lock() {
                guard.last_error = Some(err_msg.clone());
            }
            if let Some(tx) = ready_tx.take() {
                let _ = tx.send(Err(err_msg));
            }
        }
        SwarmEvent::ListenerClosed { reason, .. } => {
            if let Err(err) = reason {
                let err_msg = err.to_string();
                if let Ok(mut guard) = telemetry.lock() {
                    guard.last_error = Some(err_msg.clone());
                }
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err(err_msg));
                }
            }
        }
        SwarmEvent::ConnectionEstablished {
            peer_id,
            connection_id,
            endpoint,
            ..
        } => {
            let now_ms = current_epoch_ms();
            let remote_addr = endpoint.get_remote_address().to_string();
            if let Ok(mut guard) = telemetry.lock() {
                guard.record_connection_established(
                    &peer_id.to_string(),
                    &connection_id.to_string(),
                    remote_addr,
                    now_ms,
                );
            }
            if let Some(tx) = pending_dials.remove(&peer_id) {
                let verified = verify_expected_peer_id(&peer_id, &peer_id);
                let _ = tx.send(verified);
            }
        }
        SwarmEvent::ConnectionClosed {
            peer_id,
            connection_id,
            num_established,
            ..
        } => {
            let now_ms = current_epoch_ms();
            if let Ok(mut guard) = telemetry.lock() {
                guard.record_connection_closed(
                    &peer_id.to_string(),
                    &connection_id.to_string(),
                    num_established as usize,
                    now_ms,
                );
            }
        }
        SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
            let now_ms = current_epoch_ms();
            let msg = format_dial_error(&error, peer_id.as_ref());
            if let Some(pid) = peer_id {
                if let Ok(mut guard) = telemetry.lock() {
                    guard.record_connection_failed(&pid.to_string(), msg.clone(), now_ms);
                }
                if let Some(tx) = pending_dials.remove(&pid) {
                    let _ = tx.send(Err(msg));
                }
            }
        }
        SwarmEvent::Behaviour(ShadowBehaviourEvent::Mdns(mdns::Event::Discovered(list))) => {
            let now_ms = current_epoch_ms();
            if let Ok(mut guard) = telemetry.lock() {
                guard.record_discovered_peers(list, Some(local_peer_id), now_ms);
                guard.discovery_error = None;
            }
        }
        SwarmEvent::Behaviour(ShadowBehaviourEvent::Mdns(mdns::Event::Expired(list))) => {
            if let Ok(mut guard) = telemetry.lock() {
                guard.expire_discovered_peers(list);
            }
        }
        SwarmEvent::Behaviour(ShadowBehaviourEvent::Identify(_))
        | SwarmEvent::Behaviour(ShadowBehaviourEvent::Ping(_))
        | _ => {}
    }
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
    fn connection_state_transitions_and_multiple_connections_do_not_duplicate() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer = sample_peer();
        let peer_str = peer.to_string();
        let addr: Multiaddr = "/ip4/192.168.1.50/tcp/55000".parse().unwrap();

        telemetry.record_discovered_peers(vec![(peer, addr.clone())], None, 1000);
        telemetry.mark_connecting(&peer_str, Some(addr.to_string()), 1100);
        assert_eq!(
            telemetry.connection_states.get(&peer_str).unwrap().state,
            PeerConnectionState::Connecting
        );

        // Two simultaneous connections for the same peer should produce 1 ConnectedPeerInfo entry
        telemetry.record_connection_established(&peer_str, "conn-1", addr.to_string(), 1200);
        telemetry.record_connection_established(&peer_str, "conn-2", addr.to_string(), 1300);

        let details = telemetry.connected_peer_details();
        assert_eq!(details.len(), 1);
        assert_eq!(details[0].connection_ids, vec!["conn-1", "conn-2"]);
        assert!(
            telemetry
                .discovered_peers
                .get(&peer_str)
                .unwrap()
                .is_connected
        );
        assert_eq!(
            telemetry.connection_states.get(&peer_str).unwrap().state,
            PeerConnectionState::Connected
        );

        // Closing the first connection leaves the second active
        telemetry.record_connection_closed(&peer_str, "conn-1", 1, 1400);
        assert_eq!(telemetry.active_connections.len(), 1);
        assert_eq!(
            telemetry.connection_states.get(&peer_str).unwrap().state,
            PeerConnectionState::Connected
        );

        // Closing the last connection transitions cleanly to Disconnected
        telemetry.record_connection_closed(&peer_str, "conn-2", 0, 1500);
        assert!(telemetry.active_connections.is_empty());
        assert!(
            !telemetry
                .discovered_peers
                .get(&peer_str)
                .unwrap()
                .is_connected
        );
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
        let err = verify_expected_peer_id(&expected, &actual).unwrap_err();
        assert!(err.contains("Remote Noise identity mismatch"));
        assert!(err.contains(&expected.to_string()));
        assert!(err.contains(&actual.to_string()));
    }

    #[test]
    fn connection_failure_records_failed_state_and_error() {
        let mut telemetry = RuntimeTelemetry::default();
        let peer_str = sample_peer().to_string();

        telemetry.mark_connecting(
            &peer_str,
            Some("/ip4/192.168.1.99/tcp/55555".to_string()),
            1000,
        );
        telemetry.record_connection_failed(&peer_str, "Connection refused".to_string(), 1200);

        let state = telemetry.connection_states.get(&peer_str).unwrap();
        assert_eq!(state.state, PeerConnectionState::Failed);
        assert_eq!(state.last_error.as_deref(), Some("Connection refused"));
        assert!(telemetry.active_connections.is_empty());
    }
}
