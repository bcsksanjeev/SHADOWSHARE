use std::{
    collections::{HashSet, VecDeque},
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use libp2p::{
    Multiaddr, PeerId,
    core::{Endpoint, transport::PortUse, upgrade::ReadyUpgrade},
    swarm::{
        ConnectionDenied, ConnectionHandler, ConnectionHandlerEvent, ConnectionId, FromSwarm,
        NetworkBehaviour, NotifyHandler, Stream, StreamProtocol, StreamUpgradeError,
        SubstreamProtocol, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm,
        handler::{
            ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
        },
    },
};

pub const FILE_STREAM_PROTOCOL: &str = "/shadowshare/file-stream/1.0.0";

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
/// Security gate: only opens or keeps streams for explicitly approved peers.
pub struct FileStreamBehaviour {
    approved_peers: Arc<Mutex<HashSet<PeerId>>>,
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

        self.pending_events.push_back(ToSwarm::NotifyHandler {
            peer_id,
            handler: NotifyHandler::Any,
            event: transfer_id,
        });
    }
}

impl NetworkBehaviour for FileStreamBehaviour {
    type ConnectionHandler = FileStreamHandler;
    type ToSwarm = FileStreamEvent;

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(FileStreamHandler::default())
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(FileStreamHandler::default())
    }

    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        _connection_id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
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

    fn on_swarm_event(&mut self, _event: FromSwarm) {}
}

#[derive(Debug)]
pub enum FileStreamHandlerEvent {
    Inbound(Stream),
    Outbound { transfer_id: String, stream: Stream },
    OutboundError { transfer_id: String, error: String },
}

#[derive(Default)]
pub struct FileStreamHandler {
    pending_outbound_requests: VecDeque<String>,
    pending_events: VecDeque<FileStreamHandlerEvent>,
}

impl ConnectionHandler for FileStreamHandler {
    type FromBehaviour = String;
    type ToBehaviour = FileStreamHandlerEvent;
    type InboundProtocol = ReadyUpgrade<StreamProtocol>;
    type OutboundProtocol = ReadyUpgrade<StreamProtocol>;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = String;

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol> {
        SubstreamProtocol::new(
            ReadyUpgrade::new(StreamProtocol::new(FILE_STREAM_PROTOCOL)),
            (),
        )
    }

    fn on_behaviour_event(&mut self, transfer_id: Self::FromBehaviour) {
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
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(
                    ReadyUpgrade::new(StreamProtocol::new(FILE_STREAM_PROTOCOL)),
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
                    StreamUpgradeError::Apply(e) => match e {},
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
