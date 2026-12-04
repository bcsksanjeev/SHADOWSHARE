use std::time::Duration;

use libp2p::{
    PeerId, StreamProtocol, autonat, dcutr, identify, kad, ping, relay,
    request_response::{self, ProtocolSupport},
    swarm::NetworkBehaviour,
};
use libp2p_identity::PublicKey;
use serde::{Deserialize, Serialize};

use crate::transfer::stream_behaviour::FileStreamBehaviour;

use super::internet::{INTERNET_PRESENCE_TTL_SECS, SHADOWSHARE_KAD_PROTOCOL};
use super::keepalive::ApprovedKeepAliveBehaviour;
pub use super::mdns_discovery::{MDNS_QUERY_INTERVAL, MDNS_RECORD_TTL, ShadowMdnsBehaviour};

pub const APPROVAL_PROTOCOL: &str = "/shadowshare/connection-approval/1.0.0";
pub const PEER_CONTROL_PROTOCOL: &str = "/shadowshare/peer-control/1.0.0";
pub const DIRECT_MESSAGE_PROTOCOL: &str = "/shadowshare/direct-message/1.0.0";
pub const GLOBAL_PRESENCE_PROTOCOL: &str = "/shadowshare/presence/1.0.0";

fn default_presence_fetch_limit() -> usize {
    200
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum PresenceWire {
    Announce {
        envelope: Vec<u8>,
    },
    FetchDirectory {
        #[serde(default = "default_presence_fetch_limit")]
        limit: usize,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum PresenceAck {
    Stored,
    Directory { entries: Vec<Vec<u8>> },
    Rejected { reason: String },
}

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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DirectMessageWire {
    ContactRequest {
        request_id: String,
        alias: Option<String>,
        sent_at_ms: u64,
    },
    ContactResponse {
        request_id: String,
        accepted: bool,
        reason: Option<String>,
        sent_at_ms: u64,
    },
    ContactRemoved {
        sent_at_ms: u64,
    },
    TextMessage {
        message_id: String,
        body: String,
        sent_at_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum DirectMessageAck {
    Accepted { message_id: Option<String> },
    Rejected { reason: String },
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

/// Core libp2p network behaviour for SHADOWSHARE Stage 2.6 (LAN mDNS + Internet DHT/AutoNAT/DCUtR/Relay).
#[allow(unreachable_code)]
#[derive(NetworkBehaviour)]
pub struct ShadowBehaviour {
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
    pub mdns: ShadowMdnsBehaviour,
    pub kad: kad::Behaviour<kad::store::MemoryStore>,
    pub autonat: autonat::Behaviour,
    pub dcutr: dcutr::Behaviour,
    pub relay_client: relay::client::Behaviour,
    pub approval: request_response::json::Behaviour<ApprovalRequest, ApprovalResponse>,
    pub peer_control: request_response::json::Behaviour<PeerControlMessage, PeerControlAck>,
    pub direct_messaging: request_response::json::Behaviour<DirectMessageWire, DirectMessageAck>,
    pub presence: request_response::json::Behaviour<PresenceWire, PresenceAck>,
    pub file_stream: FileStreamBehaviour,
    pub keepalive: ApprovedKeepAliveBehaviour,
}

impl ShadowBehaviour {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_public_key: PublicKey,
        relay_client: relay::client::Behaviour,
        enable_mdns: bool,
        initial_generation: u64,
        approval_timeout: Duration,
        mdns_ttl: Duration,
        mdns_query_interval: Duration,
        autonat_only_global_ips: bool,
        autonat_boot_delay: Duration,
    ) -> Result<Self, String> {
        let local_peer_id = local_public_key.to_peer_id();
        let identify_config =
            identify::Config::new("/shadowshare/0.1.0".to_string(), local_public_key)
                .with_push_listen_addr_updates(true);

        let mdns_behaviour = build_mdns_behaviour(
            local_peer_id,
            enable_mdns,
            initial_generation,
            mdns_ttl,
            mdns_query_interval,
        )?;

        let mut kad_config = kad::Config::new(StreamProtocol::new(SHADOWSHARE_KAD_PROTOCOL));
        kad_config.set_record_ttl(Some(Duration::from_secs(INTERNET_PRESENCE_TTL_SECS)));
        kad_config.set_query_timeout(Duration::from_secs(15));
        let mut kad_behaviour = kad::Behaviour::with_config(
            local_peer_id,
            kad::store::MemoryStore::new(local_peer_id),
            kad_config,
        );
        kad_behaviour.set_mode(Some(kad::Mode::Client));

        let autonat_config = autonat::Config {
            only_global_ips: autonat_only_global_ips,
            boot_delay: autonat_boot_delay,
            retry_interval: Duration::from_secs(10),
            refresh_interval: Duration::from_secs(120),
            ..Default::default()
        };
        let autonat_behaviour = autonat::Behaviour::new(local_peer_id, autonat_config);
        let dcutr_behaviour = dcutr::Behaviour::new(local_peer_id);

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

        let direct_messaging = request_response::json::Behaviour::new(
            [(
                StreamProtocol::new(DIRECT_MESSAGE_PROTOCOL),
                ProtocolSupport::Full,
            )],
            request_response::Config::default().with_request_timeout(Duration::from_secs(15)),
        );

        let presence = request_response::json::Behaviour::new(
            [(
                StreamProtocol::new(GLOBAL_PRESENCE_PROTOCOL),
                ProtocolSupport::Full,
            )],
            request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
        );

        let ping_config = ping::Config::default()
            .with_interval(Duration::from_secs(15))
            .with_timeout(Duration::from_secs(20));

        Ok(Self {
            identify: identify::Behaviour::new(identify_config),
            ping: ping::Behaviour::new(ping_config),
            mdns: mdns_behaviour,
            kad: kad_behaviour,
            autonat: autonat_behaviour,
            dcutr: dcutr_behaviour,
            relay_client,
            approval,
            peer_control,
            direct_messaging,
            presence,
            file_stream: FileStreamBehaviour::new(),
            keepalive: ApprovedKeepAliveBehaviour::new(),
        })
    }
}
