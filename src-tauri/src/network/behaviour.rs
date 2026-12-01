use std::time::Duration;

use libp2p::{
    PeerId, StreamProtocol, identify, ping,
    request_response::{self, ProtocolSupport},
    swarm::NetworkBehaviour,
};
use libp2p_identity::PublicKey;
use serde::{Deserialize, Serialize};

use crate::transfer::stream_behaviour::FileStreamBehaviour;

use super::keepalive::ApprovedKeepAliveBehaviour;
pub use super::mdns_discovery::{MDNS_QUERY_INTERVAL, MDNS_RECORD_TTL, ShadowMdnsBehaviour};

pub const APPROVAL_PROTOCOL: &str = "/shadowshare/connection-approval/1.0.0";
pub const PEER_CONTROL_PROTOCOL: &str = "/shadowshare/peer-control/1.0.0";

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
    DiscoveryWithdrawn {
        #[serde(default)]
        generation: Option<u64>,
    },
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
    enabled: bool,
    initial_generation: u64,
    ttl: Duration,
    query_interval: Duration,
) -> Result<ShadowMdnsBehaviour, String> {
    ShadowMdnsBehaviour::new(
        local_peer_id,
        enabled,
        initial_generation,
        ttl,
        query_interval,
    )
}

/// Core libp2p network behaviour for SHADOWSHARE Stage 2.5.1.
#[allow(unreachable_code)]
#[derive(NetworkBehaviour)]
pub struct ShadowBehaviour {
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
    pub mdns: ShadowMdnsBehaviour,
    pub approval: request_response::json::Behaviour<ApprovalRequest, ApprovalResponse>,
    pub peer_control: request_response::json::Behaviour<PeerControlMessage, PeerControlAck>,
    pub file_stream: FileStreamBehaviour,
    pub keepalive: ApprovedKeepAliveBehaviour,
}

impl ShadowBehaviour {
    pub fn new(
        local_public_key: PublicKey,
        enable_mdns: bool,
        initial_generation: u64,
        approval_timeout: Duration,
        mdns_ttl: Duration,
        mdns_query_interval: Duration,
    ) -> Result<Self, String> {
        let local_peer_id = local_public_key.to_peer_id();
        let identify_config =
            identify::Config::new("/shadowshare/0.1.0".to_string(), local_public_key);

        let mdns_behaviour = build_mdns_behaviour(
            local_peer_id,
            enable_mdns,
            initial_generation,
            mdns_ttl,
            mdns_query_interval,
        )?;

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
