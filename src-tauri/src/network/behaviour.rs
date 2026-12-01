use std::time::Duration;

use libp2p::{
    PeerId, StreamProtocol, identify, mdns, ping,
    request_response::{self, ProtocolSupport},
    swarm::NetworkBehaviour,
    swarm::behaviour::toggle::Toggle,
};
use libp2p_identity::PublicKey;
use serde::{Deserialize, Serialize};

use crate::transfer::stream_behaviour::FileStreamBehaviour;

use super::keepalive::ApprovedKeepAliveBehaviour;

pub const APPROVAL_PROTOCOL: &str = "/shadowshare/connection-approval/1.0.0";
pub const PEER_CONTROL_PROTOCOL: &str = "/shadowshare/peer-control/1.0.0";
pub const MDNS_RECORD_TTL: Duration = Duration::from_secs(15);
pub const MDNS_QUERY_INTERVAL: Duration = Duration::from_secs(8);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalRequest {
    pub protocol_version: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum ApprovalResponse {
    Accepted,
    Rejected { reason: String },
    TimedOut,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum PeerControlMessage {
    DiscoveryWithdrawn,
    TransferOffer {
        transfer_id: String,
        file_name: String,
        file_size: u64,
        file_type: String,
    },
    TransferDecision {
        transfer_id: String,
        accepted: bool,
        reason: Option<String>,
    },
    TransferCancel {
        transfer_id: String,
        reason: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerControlAck {
    pub ok: bool,
    pub reason: Option<String>,
}

pub fn build_mdns_behaviour(
    local_peer_id: PeerId,
    ttl: Duration,
    query_interval: Duration,
) -> Result<mdns::tokio::Behaviour, String> {
    let config = mdns::Config {
        ttl,
        query_interval,
        enable_ipv6: false,
    };
    mdns::tokio::Behaviour::new(config, local_peer_id)
        .map_err(|err| format!("Failed to initialize mDNS discovery: {err}"))
}

/// Core libp2p network behaviour for SHADOWSHARE Stage 2.5.
#[allow(unreachable_code)]
#[derive(NetworkBehaviour)]
pub struct ShadowBehaviour {
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
    pub mdns: Toggle<mdns::tokio::Behaviour>,
    pub approval: request_response::json::Behaviour<ApprovalRequest, ApprovalResponse>,
    pub peer_control: request_response::json::Behaviour<PeerControlMessage, PeerControlAck>,
    pub file_stream: FileStreamBehaviour,
    pub keepalive: ApprovedKeepAliveBehaviour,
}

impl ShadowBehaviour {
    pub fn new(
        local_public_key: PublicKey,
        enable_mdns: bool,
        approval_timeout: Duration,
        mdns_ttl: Duration,
        mdns_query_interval: Duration,
    ) -> Result<Self, String> {
        let local_peer_id = local_public_key.to_peer_id();
        let identify_config =
            identify::Config::new("/shadowshare/0.1.0".to_string(), local_public_key);

        let mdns_behaviour = if enable_mdns {
            Toggle::from(Some(build_mdns_behaviour(
                local_peer_id,
                mdns_ttl,
                mdns_query_interval,
            )?))
        } else {
            Toggle::from(None)
        };

        let request_timeout = approval_timeout + Duration::from_secs(15);
        let approval = request_response::json::Behaviour::new(
            [(
                StreamProtocol::new(APPROVAL_PROTOCOL),
                ProtocolSupport::Full,
            )],
            request_response::Config::default().with_request_timeout(request_timeout),
        );

        let peer_control = request_response::json::Behaviour::new(
            [(
                StreamProtocol::new(PEER_CONTROL_PROTOCOL),
                ProtocolSupport::Full,
            )],
            request_response::Config::default().with_request_timeout(Duration::from_secs(15)),
        );

        let ping_config = ping::Config::default()
            .with_interval(Duration::from_secs(15))
            .with_timeout(Duration::from_secs(20));

        Ok(Self {
            identify: identify::Behaviour::new(identify_config),
            ping: ping::Behaviour::new(ping_config),
            mdns: mdns_behaviour,
            approval,
            peer_control,
            file_stream: FileStreamBehaviour::new(),
            keepalive: ApprovedKeepAliveBehaviour::new(),
        })
    }
}
