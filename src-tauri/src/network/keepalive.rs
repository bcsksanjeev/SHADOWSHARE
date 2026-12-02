#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::{HashSet, VecDeque},
    convert::Infallible,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

#[cfg(test)]
use libp2p::multiaddr::Protocol;
use libp2p::{
    Multiaddr, PeerId,
    core::{Endpoint, transport::PortUse, upgrade::DeniedUpgrade},
    swarm::{
        ConnectionDenied, ConnectionHandler, ConnectionHandlerEvent, ConnectionId, FromSwarm,
        NetworkBehaviour, NotifyHandler, StreamUpgradeError, SubstreamProtocol, THandler,
        THandlerInEvent, THandlerOutEvent, ToSwarm,
        handler::{
            ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
        },
    },
};

/// Keeps approved peer connections and active infrastructure (relay/bootstrap) links alive
/// while leaving unapproved/pending connections subject to Swarm idle timeout.
pub struct ApprovedKeepAliveBehaviour {
    approved_peers: Arc<Mutex<HashSet<PeerId>>>,
    infrastructure_peers: Arc<Mutex<HashSet<PeerId>>>,
    pending_events: VecDeque<ToSwarm<Infallible, bool>>,
    #[cfg(test)]
    simulate_symmetric_nat: Arc<AtomicBool>,
}

impl Default for ApprovedKeepAliveBehaviour {
    fn default() -> Self {
        Self::new()
    }
}

impl ApprovedKeepAliveBehaviour {
    pub fn new() -> Self {
        Self {
            approved_peers: Arc::new(Mutex::new(HashSet::new())),
            infrastructure_peers: Arc::new(Mutex::new(HashSet::new())),
            pending_events: VecDeque::new(),
            #[cfg(test)]
            simulate_symmetric_nat: Arc::new(AtomicBool::new(false)),
        }
    }

    #[cfg(test)]
    pub fn set_simulate_symmetric_nat(&mut self, enabled: bool) {
        self.simulate_symmetric_nat
            .store(enabled, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn is_relayed_addr(addr: &Multiaddr) -> bool {
        addr.iter()
            .any(|proto| matches!(proto, Protocol::P2pCircuit))
    }

    #[cfg(test)]
    fn should_block_pending_inbound(
        &self,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> bool {
        self.simulate_symmetric_nat.load(Ordering::Relaxed)
            && !Self::is_relayed_addr(local_addr)
            && !Self::is_relayed_addr(remote_addr)
    }

    #[cfg(test)]
    fn should_block_pending_outbound(
        &self,
        maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr],
    ) -> bool {
        if !self.simulate_symmetric_nat.load(Ordering::Relaxed) {
            return false;
        }
        if let Some(peer_id) = maybe_peer {
            let is_infra = self
                .infrastructure_peers
                .lock()
                .map(|set| set.contains(&peer_id))
                .unwrap_or(false);
            if is_infra {
                return false;
            }
        }
        !addresses.iter().any(Self::is_relayed_addr)
    }

    pub fn set_approved(&mut self, peer_id: PeerId, approved: bool) {
        if let Ok(mut set) = self.approved_peers.lock() {
            if approved {
                set.insert(peer_id);
            } else {
                set.remove(&peer_id);
            }
        }
        let effective = self.is_kept_alive(&peer_id);
        self.pending_events.push_back(ToSwarm::NotifyHandler {
            peer_id,
            handler: NotifyHandler::Any,
            event: effective,
        });
    }

    pub fn set_infrastructure(&mut self, peer_id: PeerId, active: bool) {
        if let Ok(mut set) = self.infrastructure_peers.lock() {
            if active {
                set.insert(peer_id);
            } else {
                set.remove(&peer_id);
            }
        }
        let effective = self.is_kept_alive(&peer_id);
        self.pending_events.push_back(ToSwarm::NotifyHandler {
            peer_id,
            handler: NotifyHandler::Any,
            event: effective,
        });
    }

    fn is_kept_alive(&self, peer_id: &PeerId) -> bool {
        self.approved_peers
            .lock()
            .map(|set| set.contains(peer_id))
            .unwrap_or(false)
            || self
                .infrastructure_peers
                .lock()
                .map(|set| set.contains(peer_id))
                .unwrap_or(false)
    }
}

impl NetworkBehaviour for ApprovedKeepAliveBehaviour {
    type ConnectionHandler = KeepAliveHandler;
    type ToSwarm = Infallible;

    fn handle_pending_inbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        let _ = (local_addr, remote_addr);
        #[cfg(test)]
        if self.should_block_pending_inbound(local_addr, remote_addr) {
            return Err(ConnectionDenied::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "Simulated symmetric NAT blocks inbound direct TCP connection",
            )));
        }
        Ok(())
    }

    fn handle_pending_outbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr],
        _effective_role: Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        let _ = (maybe_peer, addresses);
        #[cfg(test)]
        if self.should_block_pending_outbound(maybe_peer, addresses) {
            return Err(ConnectionDenied::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "Simulated symmetric NAT blocks outbound direct TCP connection",
            )));
        }
        Ok(vec![])
    }

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(KeepAliveHandler {
            peer_id: peer,
            keep_alive: self.is_kept_alive(&peer),
            approved_peers: Arc::clone(&self.approved_peers),
            infrastructure_peers: Arc::clone(&self.infrastructure_peers),
        })
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(KeepAliveHandler {
            peer_id: peer,
            keep_alive: self.is_kept_alive(&peer),
            approved_peers: Arc::clone(&self.approved_peers),
            infrastructure_peers: Arc::clone(&self.infrastructure_peers),
        })
    }

    fn on_connection_handler_event(
        &mut self,
        _: PeerId,
        _: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        match event {}
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Poll::Ready(ev);
        }
        Poll::Pending
    }

    fn on_swarm_event(&mut self, _event: FromSwarm) {}
}

#[derive(Clone)]
pub struct KeepAliveHandler {
    peer_id: PeerId,
    keep_alive: bool,
    approved_peers: Arc<Mutex<HashSet<PeerId>>>,
    infrastructure_peers: Arc<Mutex<HashSet<PeerId>>>,
}

impl ConnectionHandler for KeepAliveHandler {
    type FromBehaviour = bool;
    type ToBehaviour = Infallible;
    type InboundProtocol = DeniedUpgrade;
    type OutboundProtocol = DeniedUpgrade;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = ();

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol> {
        SubstreamProtocol::new(DeniedUpgrade, ())
    }

    fn on_behaviour_event(&mut self, keep_alive: Self::FromBehaviour) {
        self.keep_alive = keep_alive;
    }

    fn connection_keep_alive(&self) -> bool {
        self.keep_alive
            || self
                .approved_peers
                .lock()
                .map(|set| set.contains(&self.peer_id))
                .unwrap_or(false)
            || self
                .infrastructure_peers
                .lock()
                .map(|set| set.contains(&self.peer_id))
                .unwrap_or(false)
    }

    fn poll(
        &mut self,
        _: &mut Context<'_>,
    ) -> Poll<ConnectionHandlerEvent<Self::OutboundProtocol, (), Self::ToBehaviour>> {
        Poll::Pending
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<Self::InboundProtocol, Self::OutboundProtocol>,
    ) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol, ..
            }) => match protocol {},
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol, ..
            }) => match protocol {},
            ConnectionEvent::DialUpgradeError(DialUpgradeError { info: _, error }) => match error {
                StreamUpgradeError::Timeout => unreachable!(),
                StreamUpgradeError::Apply(e) => match e {},
                StreamUpgradeError::NegotiationFailed | StreamUpgradeError::Io(_) => {
                    unreachable!("Denied upgrade does not support any protocols")
                }
            },
            ConnectionEvent::AddressChange(_)
            | ConnectionEvent::ListenUpgradeError(_)
            | ConnectionEvent::LocalProtocolsChange(_)
            | ConnectionEvent::RemoteProtocolsChange(_)
            | _ => {}
        }
    }
}
