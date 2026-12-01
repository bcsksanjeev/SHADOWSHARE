use std::{
    collections::{HashSet, VecDeque},
    convert::Infallible,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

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

/// Keeps approved peer connections alive (`connection_keep_alive() == true`)
/// while leaving unapproved/pending connections subject to Swarm idle timeout.
pub struct ApprovedKeepAliveBehaviour {
    approved_peers: Arc<Mutex<HashSet<PeerId>>>,
    pending_events: VecDeque<ToSwarm<Infallible, bool>>,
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
            pending_events: VecDeque::new(),
        }
    }

    pub fn set_approved(&mut self, peer_id: PeerId, approved: bool) {
        if let Ok(mut set) = self.approved_peers.lock() {
            if approved {
                set.insert(peer_id);
            } else {
                set.remove(&peer_id);
            }
        }
        self.pending_events.push_back(ToSwarm::NotifyHandler {
            peer_id,
            handler: NotifyHandler::Any,
            event: approved,
        });
    }

    fn is_approved(&self, peer_id: &PeerId) -> bool {
        self.approved_peers
            .lock()
            .map(|set| set.contains(peer_id))
            .unwrap_or(false)
    }
}

impl NetworkBehaviour for ApprovedKeepAliveBehaviour {
    type ConnectionHandler = KeepAliveHandler;
    type ToSwarm = Infallible;

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(KeepAliveHandler {
            peer_id: peer,
            approved: self.is_approved(&peer),
            approved_peers: Arc::clone(&self.approved_peers),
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
            approved: self.is_approved(&peer),
            approved_peers: Arc::clone(&self.approved_peers),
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
    approved: bool,
    approved_peers: Arc<Mutex<HashSet<PeerId>>>,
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

    fn on_behaviour_event(&mut self, approved: Self::FromBehaviour) {
        self.approved = approved;
    }

    fn connection_keep_alive(&self) -> bool {
        self.approved
            || self
                .approved_peers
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
