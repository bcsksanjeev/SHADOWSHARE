use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::{Ready, ready},
    io,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use libp2p::{
    Multiaddr, PeerId,
    core::{
        Endpoint, InboundUpgrade, OutboundUpgrade, UpgradeInfo, multiaddr::Protocol,
        transport::PortUse,
    },
    swarm::{
        ConnectionDenied, ConnectionHandler, ConnectionHandlerEvent, ConnectionId, FromSwarm,
        NetworkBehaviour, NotifyHandler, Stream, StreamProtocol, StreamUpgradeError,
        SubstreamProtocol, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm,
        behaviour::ConnectionClosed,
        handler::{
            ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
        },
    },
};

pub const FILE_STREAM_PROTOCOL: &str = "/shadowshare/file-stream/1.0.0";

fn is_relayed_multiaddr(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| matches!(p, Protocol::P2pCircuit))
}

#[derive(Debug, Clone)]
pub struct DirectFileStreamUpgrade {
    allow_protocol: bool,
}

impl UpgradeInfo for DirectFileStreamUpgrade {
    type Info = StreamProtocol;
    type InfoIter = std::option::IntoIter<Self::Info>;

    fn protocol_info(&self) -> Self::InfoIter {
        if self.allow_protocol {
            Some(StreamProtocol::new(FILE_STREAM_PROTOCOL)).into_iter()
        } else {
            None.into_iter()
        }
    }
}

impl InboundUpgrade<Stream> for DirectFileStreamUpgrade {
    type Output = Stream;
    type Error = io::Error;
    type Future = Ready<Result<Self::Output, Self::Error>>;

    fn upgrade_inbound(self, socket: Stream, _: Self::Info) -> Self::Future {
        if self.allow_protocol {
            ready(Ok(socket))
        } else {
            ready(Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "File transfer streams are forbidden on relayed connections.",
            )))
        }
    }
}

impl OutboundUpgrade<Stream> for DirectFileStreamUpgrade {
    type Output = Stream;
    type Error = io::Error;
    type Future = Ready<Result<Self::Output, Self::Error>>;

    fn upgrade_outbound(self, socket: Stream, _: Self::Info) -> Self::Future {
        if self.allow_protocol {
            ready(Ok(socket))
        } else {
            ready(Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "File transfer streams are forbidden on relayed connections.",
            )))
        }
    }
}

#[derive(Debug)]
pub enum FileStreamEvent {
    InboundStream {
        peer_id: PeerId,
        stream: Stream,
    },
    OutboundStream {
        peer_id: PeerId,
        transfer_id: String,
        stream: Stream,
    },
    OutboundStreamError {
        transfer_id: String,
        error: String,
    },
}

/// Manages opening and accepting raw Yamux substreams for bounded chunked file transfers.
/// Security gate: ONLY opens or accepts substreams for explicitly approved peers over
/// genuinely DIRECT connections (never over `/p2p-circuit` signaling links).
pub struct FileStreamBehaviour {
    approved_peers: Arc<Mutex<HashSet<PeerId>>>,
    direct_connections: HashMap<PeerId, Vec<ConnectionId>>,
    relayed_connections: HashSet<ConnectionId>,
    pending_events: VecDeque<ToSwarm<FileStreamEvent, String>>,
}

impl Default for FileStreamBehaviour {
    fn default() -> Self {
        Self::new()
    }
}

impl FileStreamBehaviour {
    pub fn new() -> Self {
        Self {
            approved_peers: Arc::new(Mutex::new(HashSet::new())),
            direct_connections: HashMap::new(),
            relayed_connections: HashSet::new(),
            pending_events: VecDeque::new(),
        }
    }

    pub fn set_peer_approved(&mut self, peer_id: PeerId, approved: bool) {
        if let Ok(mut set) = self.approved_peers.lock() {
            if approved {
                set.insert(peer_id);
            } else {
                set.remove(&peer_id);
            }
        }
    }

    #[cfg(test)]
    pub fn direct_connection_count(&self, peer_id: &PeerId) -> usize {
        self.direct_connections.get(peer_id).map_or(0, Vec::len)
    }

    pub fn open_stream(&mut self, peer_id: PeerId, transfer_id: String) {
        let is_approved = self
            .approved_peers
            .lock()
            .map(|set| set.contains(&peer_id))
            .unwrap_or(false);
        if !is_approved {
            self.pending_events.push_back(ToSwarm::GenerateEvent(
                FileStreamEvent::OutboundStreamError {
                    transfer_id,
                    error: "Cannot open file transfer stream to unapproved peer.".to_string(),
                },
            ));
            return;
        }

        let Some(direct_conn_id) = self
            .direct_connections
            .get(&peer_id)
            .and_then(|conns| conns.last().copied())
        else {
            self.pending_events.push_back(ToSwarm::GenerateEvent(
                FileStreamEvent::OutboundStreamError {
                    transfer_id,
                    error: "Blocked file transfer: peer has no direct TCP connection (relayed file transfers are prohibited)."
                        .to_string(),
                },
            ));
            return;
        };

        self.pending_events.push_back(ToSwarm::NotifyHandler {
            peer_id,
            handler: NotifyHandler::One(direct_conn_id),
            event: transfer_id,
        });
    }
}

impl NetworkBehaviour for FileStreamBehaviour {
    type ConnectionHandler = FileStreamHandler;
    type ToSwarm = FileStreamEvent;

    fn handle_established_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        let relayed = is_relayed_multiaddr(local_addr) || is_relayed_multiaddr(remote_addr);
        if relayed {
            self.relayed_connections.insert(connection_id);
        } else {
            self.direct_connections
                .entry(peer)
                .or_default()
                .push(connection_id);
        }
        Ok(FileStreamHandler::new(relayed))
    }

    fn handle_established_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        addr: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        let relayed = is_relayed_multiaddr(addr);
        if relayed {
            self.relayed_connections.insert(connection_id);
        } else {
            self.direct_connections
                .entry(peer)
                .or_default()
                .push(connection_id);
        }
        Ok(FileStreamHandler::new(relayed))
    }

    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        connection_id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        if self.relayed_connections.contains(&connection_id) {
            // Defense in depth: discard any file-stream event linked to a relayed socket.
            if let FileStreamHandlerEvent::Outbound { transfer_id, .. } = event {
                self.pending_events.push_back(ToSwarm::GenerateEvent(
                    FileStreamEvent::OutboundStreamError {
                        transfer_id,
                        error: "Blocked file transfer attempt on relayed connection.".to_string(),
                    },
                ));
            }
            return;
        }

        match event {
            FileStreamHandlerEvent::Inbound(stream) => {
                self.pending_events.push_back(ToSwarm::GenerateEvent(
                    FileStreamEvent::InboundStream { peer_id, stream },
                ));
            }
            FileStreamHandlerEvent::Outbound {
                transfer_id,
                stream,
            } => {
                self.pending_events.push_back(ToSwarm::GenerateEvent(
                    FileStreamEvent::OutboundStream {
                        peer_id,
                        transfer_id,
                        stream,
                    },
                ));
            }
            FileStreamHandlerEvent::OutboundError { transfer_id, error } => {
                self.pending_events.push_back(ToSwarm::GenerateEvent(
                    FileStreamEvent::OutboundStreamError { transfer_id, error },
                ));
            }
        }
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Poll::Ready(ev);
        }
        Poll::Pending
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        if let FromSwarm::ConnectionClosed(ConnectionClosed {
            peer_id,
            connection_id,
            ..
        }) = event
        {
            self.relayed_connections.remove(&connection_id);
            if let Some(conns) = self.direct_connections.get_mut(&peer_id) {
                conns.retain(|c| c != &connection_id);
                if conns.is_empty() {
                    self.direct_connections.remove(&peer_id);
                }
            }
        }
    }
}

#[derive(Debug)]
pub enum FileStreamHandlerEvent {
    Inbound(Stream),
    Outbound { transfer_id: String, stream: Stream },
    OutboundError { transfer_id: String, error: String },
}

pub struct FileStreamHandler {
    relayed_blocked: bool,
    pending_outbound_requests: VecDeque<String>,
    pending_events: VecDeque<FileStreamHandlerEvent>,
}

impl FileStreamHandler {
    pub fn new(relayed_blocked: bool) -> Self {
        Self {
            relayed_blocked,
            pending_outbound_requests: VecDeque::new(),
            pending_events: VecDeque::new(),
        }
    }
}

impl ConnectionHandler for FileStreamHandler {
    type FromBehaviour = String;
    type ToBehaviour = FileStreamHandlerEvent;
    type InboundProtocol = DirectFileStreamUpgrade;
    type OutboundProtocol = DirectFileStreamUpgrade;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = String;

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol> {
        SubstreamProtocol::new(
            DirectFileStreamUpgrade {
                allow_protocol: !self.relayed_blocked,
            },
            (),
        )
    }

    fn on_behaviour_event(&mut self, transfer_id: Self::FromBehaviour) {
        if self.relayed_blocked {
            self.pending_events
                .push_back(FileStreamHandlerEvent::OutboundError {
                    transfer_id,
                    error:
                        "Security violation blocked: file transfer disallowed over relay circuit."
                            .to_string(),
                });
            return;
        }
        self.pending_outbound_requests.push_back(transfer_id);
    }

    fn poll(
        &mut self,
        _: &mut Context<'_>,
    ) -> Poll<
        ConnectionHandlerEvent<Self::OutboundProtocol, Self::OutboundOpenInfo, Self::ToBehaviour>,
    > {
        if let Some(ev) = self.pending_events.pop_front() {
            return Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(ev));
        }

        if let Some(transfer_id) = self.pending_outbound_requests.pop_front() {
            if self.relayed_blocked {
                return Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(
                    FileStreamHandlerEvent::OutboundError {
                        transfer_id,
                        error: "Blocked file transfer on relayed link.".to_string(),
                    },
                ));
            }
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(
                    DirectFileStreamUpgrade {
                        allow_protocol: true,
                    },
                    transfer_id,
                ),
            });
        }

        Poll::Pending
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<
            Self::InboundProtocol,
            Self::OutboundProtocol,
            Self::InboundOpenInfo,
            Self::OutboundOpenInfo,
        >,
    ) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol, ..
            }) => {
                self.pending_events
                    .push_back(FileStreamHandlerEvent::Inbound(protocol));
            }
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol,
                info,
            }) => {
                self.pending_events
                    .push_back(FileStreamHandlerEvent::Outbound {
                        transfer_id: info,
                        stream: protocol,
                    });
            }
            ConnectionEvent::DialUpgradeError(DialUpgradeError { info, error }) => {
                let err_msg = match error {
                    StreamUpgradeError::Timeout => "File stream upgrade timed out.".to_string(),
                    StreamUpgradeError::Apply(e) => {
                        format!("File stream direct-only upgrade error: {e}")
                    }
                    StreamUpgradeError::NegotiationFailed => {
                        "Remote peer rejected file stream protocol.".to_string()
                    }
                    StreamUpgradeError::Io(e) => format!("File stream I/O error: {e}"),
                };
                self.pending_events
                    .push_back(FileStreamHandlerEvent::OutboundError {
                        transfer_id: info,
                        error: err_msg,
                    });
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use super::*;

    #[test]
    fn direct_file_stream_refuses_protocol_and_outbound_open_on_relayed_connections() {
        let mut behaviour = FileStreamBehaviour::new();
        let peer = PeerId::random();
        let relay_cid = ConnectionId::new_unchecked(1);
        let relayed_addr: Multiaddr = format!(
            "/ip4/198.51.100.1/tcp/4001/p2p/{}/p2p-circuit/p2p/{}",
            PeerId::random(),
            peer
        )
        .parse()
        .unwrap();

        let handler = behaviour
            .handle_established_outbound_connection(
                relay_cid,
                peer,
                &relayed_addr,
                Endpoint::Dialer,
                PortUse::New,
            )
            .unwrap();
        assert!(handler.relayed_blocked);
        assert_eq!(
            handler.listen_protocol().upgrade().protocol_info().count(),
            0
        );
        assert_eq!(behaviour.direct_connection_count(&peer), 0);

        behaviour.set_peer_approved(peer, true);
        behaviour.open_stream(peer, "tx-relayed".to_string());

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match behaviour.poll(&mut cx) {
            Poll::Ready(ToSwarm::GenerateEvent(FileStreamEvent::OutboundStreamError {
                transfer_id,
                error,
            })) => {
                assert_eq!(transfer_id, "tx-relayed");
                assert!(error.contains("no direct TCP connection"));
            }
            other => panic!("expected OutboundStreamError for relayed-only peer, got {other:?}"),
        }

        // Direct handler advertises the file-stream protocol and is targeted strictly by NotifyHandler::One.
        let direct_cid = ConnectionId::new_unchecked(2);
        let direct_addr: Multiaddr = format!("/ip4/203.0.113.2/tcp/45000/p2p/{peer}")
            .parse()
            .unwrap();
        let direct_handler = behaviour
            .handle_established_inbound_connection(direct_cid, peer, &direct_addr, &direct_addr)
            .unwrap();
        assert!(!direct_handler.relayed_blocked);
        assert_eq!(
            direct_handler
                .listen_protocol()
                .upgrade()
                .protocol_info()
                .count(),
            1
        );
        assert_eq!(behaviour.direct_connection_count(&peer), 1);

        behaviour.open_stream(peer, "tx-direct".to_string());
        match behaviour.poll(&mut cx) {
            Poll::Ready(ToSwarm::NotifyHandler {
                peer_id,
                handler: NotifyHandler::One(target_cid),
                event,
            }) => {
                assert_eq!(peer_id, peer);
                assert_eq!(target_cid, direct_cid);
                assert_eq!(event, "tx-direct");
            }
            other => panic!("expected NotifyHandler::One(direct_cid), got {other:?}"),
        }
    }
}
