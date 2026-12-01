use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use libp2p::{mdns, swarm::SwarmEvent, Multiaddr, PeerId};
use tokio::sync::oneshot;

use super::behaviour::ShadowBehaviourEvent;
use super::state::DiscoveredPeerInfo;

#[derive(Debug, Default)]
pub struct RuntimeTelemetry {
    pub listening_addresses: Vec<String>,
    pub discovered_peers: BTreeMap<String, DiscoveredPeerInfo>,
    pub connected_peers: usize,
    pub last_error: Option<String>,
    pub discovery_error: Option<String>,
}

impl RuntimeTelemetry {
    /// Records newly discovered `(PeerId, Multiaddr)` pairs from mDNS.
    /// Deduplicates Peer IDs and multiaddresses, ignores `local_peer_id`,
    /// and never marks a discovered peer as connected.
    pub fn record_discovered_peers<I>(&mut self, entries: I, local_peer_id: Option<&str>, now_ms: u64)
    where
        I: IntoIterator<Item = (PeerId, Multiaddr)>,
    {
        for (peer_id, addr) in entries {
            let peer_str = peer_id.to_string();
            if local_peer_id == Some(peer_str.as_str()) {
                continue;
            }
            let addr_str = addr.to_string();

            let record = self
                .discovered_peers
                .entry(peer_str.clone())
                .or_insert_with(|| DiscoveredPeerInfo {
                    peer_id: peer_str,
                    addresses: Vec::new(),
                    first_discovered_at_ms: now_ms,
                    last_discovered_at_ms: now_ms,
                    is_connected: false,
                });

            if !record.addresses.contains(&addr_str) {
                record.addresses.push(addr_str);
            }
            record.last_discovered_at_ms = now_ms;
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
}

pub fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Processes Swarm events, updating live telemetry, mDNS discovered peers,
/// and notifying startup readiness when the first listening address is bound.
pub fn handle_swarm_event(
    event: SwarmEvent<ShadowBehaviourEvent>,
    local_peer_id: &str,
    telemetry: &Arc<Mutex<RuntimeTelemetry>>,
    ready_tx: &mut Option<oneshot::Sender<Result<String, String>>>,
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
        SwarmEvent::ConnectionEstablished { .. } => {
            if let Ok(mut guard) = telemetry.lock() {
                guard.connected_peers = guard.connected_peers.saturating_add(1);
            }
        }
        SwarmEvent::ConnectionClosed { .. } => {
            if let Ok(mut guard) = telemetry.lock() {
                guard.connected_peers = guard.connected_peers.saturating_sub(1);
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
        assert_eq!(telemetry.connected_peers, 0);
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

        telemetry.record_discovered_peers(vec![(peer, addr1.clone()), (peer, addr2.clone())], None, 1000);
        telemetry.expire_discovered_peers(vec![(peer, addr1)]);

        assert_eq!(telemetry.discovered_peers.len(), 1);
        assert_eq!(
            telemetry.discovered_peers.get(&peer.to_string()).unwrap().addresses,
            vec!["/ip4/192.168.1.42/tcp/51001".to_string()]
        );

        telemetry.expire_discovered_peers(vec![(peer, addr2)]);
        assert!(telemetry.discovered_peers.is_empty());
    }
}
