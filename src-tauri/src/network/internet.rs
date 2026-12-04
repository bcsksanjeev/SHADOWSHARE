use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, Ipv6Addr},
    str::FromStr,
};

use libp2p::{Multiaddr, PeerId, core::multiaddr::Protocol, kad};
use libp2p_identity::{Keypair, PublicKey};
use serde::{Deserialize, Serialize};

pub const SHADOWSHARE_KAD_PROTOCOL: &str = "/shadowshare/kad/1.0.0";
pub const INTERNET_PRESENCE_TTL_SECS: u64 = 180;
pub const GLOBAL_PRESENCE_TTL_SECS: u64 = 90;
pub const INTERNET_PEER_DISCOVERY_TTL_SECS: u64 = 300;
const MAX_DIRECTORY_ENTRIES: usize = 512;
const OFFLINE_REPLAY_WINDOW_MS: u64 = 300_000;
const PRESENCE_RECORD_PREFIX: &str = "/shadowshare/peer/";
const PRESENCE_SIGNING_DOMAIN: &[u8] = b"SHADOWSHARE-INTERNET-PRESENCE-V2:";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum PresenceStatus {
    #[default]
    Online,
    Offline,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerLookupTarget {
    PeerId(PeerId),
    Multiaddr { peer_id: PeerId, addr: Multiaddr },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPeerPresence {
    pub direct_addrs: Vec<Multiaddr>,
    pub signaling_addrs: Vec<Multiaddr>,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedDirectoryPresence {
    pub peer_id: PeerId,
    pub status: PresenceStatus,
    pub direct_addrs: Vec<Multiaddr>,
    pub signaling_addrs: Vec<Multiaddr>,
    pub published_at_ms: u64,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PresencePayload {
    peer_id: String,
    direct_addresses: Vec<String>,
    #[serde(default)]
    nat_signaling_routes: Vec<String>,
    published_at_ms: u64,
    ttl_secs: u64,
    #[serde(default)]
    status: PresenceStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SignedPresenceEnvelope {
    payload: PresencePayload,
    public_key_protobuf: Vec<u8>,
    signature: Vec<u8>,
}

/// Returns true only for globally routable public IPv4 addresses.
/// Rejects RFC1918 LAN, loopback, link-local, CGNAT (100.64.0.0/10), unspecified, and multicast.
pub fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    let is_cgnat = octets[0] == 100 && (octets[1] & 0b1100_0000) == 64;
    let is_benchmark = octets[0] == 198 && (octets[1] == 18 || octets[1] == 19);
    !ip.is_private()
        && !ip.is_loopback()
        && !ip.is_link_local()
        && !ip.is_unspecified()
        && !ip.is_broadcast()
        && !ip.is_multicast()
        && !ip.is_documentation()
        && !is_cgnat
        && !is_benchmark
}

/// Returns true only for globally routable IPv6 addresses.
pub fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    let segments = ip.segments();
    let is_ula = (segments[0] & 0xfe00) == 0xfc00;
    let is_link_local = (segments[0] & 0xffc0) == 0xfe80;
    !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast() && !is_ula && !is_link_local
}

/// Returns true if a multiaddr ends at / is routed via a `/p2p-circuit` relay.
pub fn is_relayed_multiaddr(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| matches!(p, Protocol::P2pCircuit))
}

/// Returns true when the non-relayed transport endpoint represents a public internet host/IP
/// (never matching local RFC1918 LAN or `.local` addresses).
pub fn is_public_multiaddr(addr: &Multiaddr) -> bool {
    if is_relayed_multiaddr(addr) {
        return false;
    }
    match addr.iter().next() {
        Some(Protocol::Ip4(ip)) => is_public_ipv4(ip),
        Some(Protocol::Ip6(ip)) => is_public_ipv6(ip),
        Some(Protocol::Dns(name)) | Some(Protocol::Dns4(name)) | Some(Protocol::Dns6(name)) => {
            !name.eq_ignore_ascii_case("localhost")
                && !name.to_ascii_lowercase().ends_with(".local")
        }
        _ => false,
    }
}

/// Ensures a multiaddr ends with `/p2p/<peer_id>` (or preserves it if already matching).
pub fn ensure_peer_p2p_suffix(addr: &Multiaddr, peer_id: PeerId) -> Multiaddr {
    let has_suffix = addr
        .iter()
        .last()
        .is_some_and(|p| p == Protocol::P2p(peer_id));
    if has_suffix {
        addr.clone()
    } else {
        addr.clone().with(Protocol::P2p(peer_id))
    }
}

/// Strips `/p2p/...` suffixes so dialers/Kademlia can store clean base transport addresses,
/// while preserving `/p2p/<relay>/p2p-circuit`.
pub fn strip_trailing_p2p(addr: &Multiaddr) -> Multiaddr {
    let mut cloned = addr.clone();
    if matches!(cloned.iter().last(), Some(Protocol::P2p(_))) {
        cloned.pop();
    }
    cloned
}

/// Parses an explicit bootstrap/relay multiaddr requiring a PeerId (`/p2p/<peer_id>`).
pub fn parse_infrastructure_multiaddr(raw: &str) -> Result<(PeerId, Multiaddr), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Infrastructure multiaddress cannot be empty.".to_string());
    }
    let addr: Multiaddr = trimmed
        .parse()
        .map_err(|e| format!("Invalid multiaddress '{trimmed}': {e}"))?;

    let mut peer_id: Option<PeerId> = None;
    for proto in addr.iter() {
        if let Protocol::P2p(pid) = proto {
            peer_id = Some(pid);
        }
    }
    let Some(pid) = peer_id else {
        return Err(format!(
            "Multiaddress '{trimmed}' must end with '/p2p/<PeerId>'."
        ));
    };
    if is_relayed_multiaddr(&addr) {
        return Err(
            "Bootstrap or relay infrastructure addresses cannot themselves be relayed.".to_string(),
        );
    }
    Ok((pid, addr))
}

/// Parses either a bare remote `PeerId` or a direct `/p2p/<PeerId>` multiaddress.
/// Rejects manual `/p2p-circuit` multiaddresses so application peers only use direct paths.
pub fn parse_peer_lookup_target(raw: &str) -> Result<PeerLookupTarget, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Enter a Peer ID or shareable direct multiaddress.".to_string());
    }
    if trimmed.starts_with('/') {
        let addr: Multiaddr = trimmed
            .parse()
            .map_err(|e| format!("Invalid multiaddress '{trimmed}': {e}"))?;
        if is_relayed_multiaddr(&addr) {
            return Err(
                "Relayed /p2p-circuit addresses cannot be used as direct peer targets. Look up the Peer ID so SHADOWSHARE can coordinate a direct connection or NAT hole punch."
                    .to_string(),
            );
        }
        let mut peer_id: Option<PeerId> = None;
        for proto in addr.iter() {
            if let Protocol::P2p(pid) = proto {
                peer_id = Some(pid);
            }
        }
        let Some(pid) = peer_id else {
            return Err("Multiaddress must include '/p2p/<RemotePeerId>' at the end.".to_string());
        };
        Ok(PeerLookupTarget::Multiaddr { peer_id: pid, addr })
    } else {
        let peer_id =
            PeerId::from_str(trimmed).map_err(|e| format!("Invalid Peer ID '{trimmed}': {e}"))?;
        Ok(PeerLookupTarget::PeerId(peer_id))
    }
}

/// Filters candidate direct public addresses so private RFC 1918 LAN IPs, loopback,
/// and `/p2p-circuit` signaling routes are never exposed as direct internet endpoints.
pub fn filter_public_direct_addrs(addrs: &[Multiaddr], local_peer_id: PeerId) -> Vec<Multiaddr> {
    let mut out = Vec::new();
    for addr in addrs {
        if !is_relayed_multiaddr(addr) && is_public_multiaddr(addr) {
            let full = ensure_peer_p2p_suffix(addr, local_peer_id);
            if !out.contains(&full) {
                out.push(full);
            }
        }
    }
    out
}

/// Filters ephemeral `/p2p-circuit` addresses published strictly for DCUtR NAT traversal signaling.
pub fn filter_signaling_addrs(addrs: &[Multiaddr], local_peer_id: PeerId) -> Vec<Multiaddr> {
    let mut out = Vec::new();
    for addr in addrs {
        if is_relayed_multiaddr(addr) {
            let full = ensure_peer_p2p_suffix(addr, local_peer_id);
            if !out.contains(&full) {
                out.push(full);
            }
        }
    }
    out
}

pub fn kad_record_key_for_peer(peer_id: &PeerId) -> kad::RecordKey {
    kad::RecordKey::new(&format!("{PRESENCE_RECORD_PREFIX}{peer_id}"))
}

pub fn peer_id_from_kad_key(key: &kad::RecordKey) -> Option<PeerId> {
    let raw = std::str::from_utf8(key.as_ref()).ok()?;
    let pid_str = raw.strip_prefix(PRESENCE_RECORD_PREFIX)?;
    PeerId::from_str(pid_str).ok()
}

fn canonical_presence_sign_bytes(payload: &PresencePayload) -> Result<Vec<u8>, String> {
    let json = serde_json::to_vec(payload)
        .map_err(|e| format!("Failed serializing presence payload: {e}"))?;
    let mut buf = Vec::with_capacity(PRESENCE_SIGNING_DOMAIN.len() + json.len());
    buf.extend_from_slice(PRESENCE_SIGNING_DOMAIN);
    buf.extend_from_slice(&json);
    Ok(buf)
}

/// Signs our direct public multiaddresses and optional NAT-traversal signaling hints
/// with the node's Ed25519 keypair for DHT storage.
pub fn sign_peer_presence(
    keypair: &Keypair,
    addresses: &[Multiaddr],
    ttl_secs: u64,
    now_ms: u64,
) -> Result<Vec<u8>, String> {
    sign_presence_envelope(keypair, addresses, PresenceStatus::Online, ttl_secs, now_ms, false)
}

/// Signs an expiring Online or Offline presence announcement with optional local/private route allowance
/// (private routes are stripped unless `allow_private_direct` is explicitly true in isolated test topologies).
pub fn sign_presence_envelope(
    keypair: &Keypair,
    addresses: &[Multiaddr],
    status: PresenceStatus,
    ttl_secs: u64,
    now_ms: u64,
    allow_private_direct: bool,
) -> Result<Vec<u8>, String> {
    let local_peer_id = keypair.public().to_peer_id();
    let direct_addrs = if status == PresenceStatus::Offline {
        Vec::new()
    } else if allow_private_direct {
        let mut out = Vec::new();
        for addr in addresses {
            if !is_relayed_multiaddr(addr) {
                let full = ensure_peer_p2p_suffix(addr, local_peer_id);
                if !out.contains(&full) {
                    out.push(full);
                }
            }
        }
        out
    } else {
        filter_public_direct_addrs(addresses, local_peer_id)
    };
    let signaling_addrs = if status == PresenceStatus::Offline {
        Vec::new()
    } else {
        filter_signaling_addrs(addresses, local_peer_id)
    };
    let payload = PresencePayload {
        peer_id: local_peer_id.to_string(),
        direct_addresses: direct_addrs.into_iter().map(|a| a.to_string()).collect(),
        nat_signaling_routes: signaling_addrs.into_iter().map(|a| a.to_string()).collect(),
        published_at_ms: now_ms,
        ttl_secs: if status == PresenceStatus::Offline { 0 } else { ttl_secs },
        status,
    };
    let sign_bytes = canonical_presence_sign_bytes(&payload)?;
    let signature = keypair
        .sign(&sign_bytes)
        .map_err(|e| format!("Failed signing internet presence record: {e}"))?;
    let envelope = SignedPresenceEnvelope {
        payload,
        public_key_protobuf: keypair.public().encode_protobuf(),
        signature,
    };
    serde_json::to_vec(&envelope).map_err(|e| format!("Failed encoding presence envelope: {e}"))
}

/// Verifies a DHT presence record's Ed25519 signature, PeerId ownership, TTL expiration,
/// and separates direct public addresses from ephemeral DCUtR NAT signaling hints.
pub fn verify_peer_presence(
    expected_peer_id: &PeerId,
    raw_bytes: &[u8],
    now_ms: u64,
) -> Result<VerifiedPeerPresence, String> {
    let envelope: SignedPresenceEnvelope = serde_json::from_slice(raw_bytes)
        .map_err(|e| format!("Invalid internet presence record format: {e}"))?;

    if envelope.payload.peer_id != expected_peer_id.to_string() {
        return Err("Presence record PeerId mismatch.".to_string());
    }

    let pubkey = PublicKey::try_decode_protobuf(&envelope.public_key_protobuf)
        .map_err(|e| format!("Invalid public key in presence record: {e}"))?;
    if pubkey.to_peer_id() != *expected_peer_id {
        return Err("Presence record public key does not match target PeerId.".to_string());
    }

    let sign_bytes = canonical_presence_sign_bytes(&envelope.payload)?;
    if !pubkey.verify(&sign_bytes, &envelope.signature) {
        return Err("Presence record signature verification failed.".to_string());
    }

    let expires_at_ms = envelope
        .payload
        .published_at_ms
        .saturating_add(envelope.payload.ttl_secs.saturating_mul(1000));
    if now_ms > expires_at_ms {
        return Err("Presence record has expired.".to_string());
    }

    let mut direct_addrs = Vec::new();
    for raw_addr in &envelope.payload.direct_addresses {
        if let Ok(ma) = raw_addr.parse::<Multiaddr>() {
            if !is_relayed_multiaddr(&ma) && is_public_multiaddr(&ma) {
                let normalized = ensure_peer_p2p_suffix(&ma, *expected_peer_id);
                if !direct_addrs.contains(&normalized) {
                    direct_addrs.push(normalized);
                }
            }
        }
    }

    let mut signaling_addrs = Vec::new();
    for raw_addr in &envelope.payload.nat_signaling_routes {
        if let Ok(ma) = raw_addr.parse::<Multiaddr>() {
            if is_relayed_multiaddr(&ma) {
                let normalized = ensure_peer_p2p_suffix(&ma, *expected_peer_id);
                if !signaling_addrs.contains(&normalized) {
                    signaling_addrs.push(normalized);
                }
            }
        }
    }

    if direct_addrs.is_empty() && signaling_addrs.is_empty() {
        return Err(
            "Presence record contained no routable direct addresses or NAT traversal signaling hints."
                .to_string(),
        );
    }

    Ok(VerifiedPeerPresence {
        direct_addrs,
        signaling_addrs,
        expires_at_ms,
    })
}

/// Verifies a signed directory presence announcement (`Online` or `Offline`) without trusting
/// unauthenticated claims or stale/expired entries.
pub fn verify_directory_presence(
    raw_bytes: &[u8],
    now_ms: u64,
    allow_private_addrs: bool,
) -> Result<VerifiedDirectoryPresence, String> {
    let envelope: SignedPresenceEnvelope = serde_json::from_slice(raw_bytes)
        .map_err(|e| format!("Invalid presence envelope format: {e}"))?;

    let peer_id = PeerId::from_str(&envelope.payload.peer_id)
        .map_err(|e| format!("Invalid PeerId in presence envelope: {e}"))?;

    let pubkey = PublicKey::try_decode_protobuf(&envelope.public_key_protobuf)
        .map_err(|e| format!("Invalid public key in presence envelope: {e}"))?;
    if pubkey.to_peer_id() != peer_id {
        return Err("Presence public key does not match PeerId.".to_string());
    }

    let sign_bytes = canonical_presence_sign_bytes(&envelope.payload)?;
    if !pubkey.verify(&sign_bytes, &envelope.signature) {
        return Err("Presence signature verification failed.".to_string());
    }

    let ttl_capped = envelope.payload.ttl_secs.min(INTERNET_PEER_DISCOVERY_TTL_SECS);
    let expires_at_ms = envelope
        .payload
        .published_at_ms
        .saturating_add(ttl_capped.saturating_mul(1000));

    match envelope.payload.status {
        PresenceStatus::Offline => {
            if now_ms
                > envelope
                    .payload
                    .published_at_ms
                    .saturating_add(OFFLINE_REPLAY_WINDOW_MS)
            {
                return Err("Stale offline presence goodbye ignored.".to_string());
            }
            return Ok(VerifiedDirectoryPresence {
                peer_id,
                status: PresenceStatus::Offline,
                direct_addrs: Vec::new(),
                signaling_addrs: Vec::new(),
                published_at_ms: envelope.payload.published_at_ms,
                expires_at_ms: envelope.payload.published_at_ms,
            });
        }
        PresenceStatus::Online => {
            if now_ms > expires_at_ms {
                return Err("Online presence record has expired.".to_string());
            }
        }
    }

    let mut direct_addrs = Vec::new();
    for raw_addr in &envelope.payload.direct_addresses {
        if let Ok(ma) = raw_addr.parse::<Multiaddr>() {
            if !is_relayed_multiaddr(&ma) && (allow_private_addrs || is_public_multiaddr(&ma)) {
                let normalized = ensure_peer_p2p_suffix(&ma, peer_id);
                if !direct_addrs.contains(&normalized) {
                    direct_addrs.push(normalized);
                }
            }
        }
    }

    let mut signaling_addrs = Vec::new();
    for raw_addr in &envelope.payload.nat_signaling_routes {
        if let Ok(ma) = raw_addr.parse::<Multiaddr>() {
            if is_relayed_multiaddr(&ma) {
                let normalized = ensure_peer_p2p_suffix(&ma, peer_id);
                if !signaling_addrs.contains(&normalized) {
                    signaling_addrs.push(normalized);
                }
            }
        }
    }

    Ok(VerifiedDirectoryPresence {
        peer_id,
        status: PresenceStatus::Online,
        direct_addrs,
        signaling_addrs,
        published_at_ms: envelope.payload.published_at_ms,
        expires_at_ms,
    })
}

#[derive(Debug, Clone)]
struct StoredDirectoryEntry {
    envelope_bytes: Vec<u8>,
    verified: VerifiedDirectoryPresence,
}

/// In-memory bounded, expiring presence directory shared by SHADOWSHARE nodes and bootstrap helpers.
/// Stores zero chat logs, zero contact graphs, and zero user profile metadata.
#[derive(Debug, Default)]
pub struct PresenceDirectory {
    entries: BTreeMap<String, StoredDirectoryEntry>,
    last_seen_published_ms: BTreeMap<String, u64>,
}

impl PresenceDirectory {
    pub fn ingest(
        &mut self,
        raw_bytes: &[u8],
        now_ms: u64,
        allow_private_addrs: bool,
    ) -> Result<VerifiedDirectoryPresence, String> {
        let verified = verify_directory_presence(raw_bytes, now_ms, allow_private_addrs)?;
        let peer_str = verified.peer_id.to_string();

        if let Some(prev_ts) = self.last_seen_published_ms.get(&peer_str) {
            if verified.published_at_ms < *prev_ts {
                return Err("Ignored stale out-of-order presence envelope.".to_string());
            }
        }
        self.last_seen_published_ms
            .insert(peer_str.clone(), verified.published_at_ms);

        match verified.status {
            PresenceStatus::Offline => {
                self.entries.remove(&peer_str);
            }
            PresenceStatus::Online => {
                if self.entries.len() >= MAX_DIRECTORY_ENTRIES && !self.entries.contains_key(&peer_str) {
                    self.prune_expired(now_ms);
                    if self.entries.len() >= MAX_DIRECTORY_ENTRIES {
                        if let Some(oldest_key) = self
                            .entries
                            .iter()
                            .min_by_key(|(_, e)| e.verified.expires_at_ms)
                            .map(|(k, _)| k.clone())
                        {
                            self.entries.remove(&oldest_key);
                        }
                    }
                }
                self.entries.insert(
                    peer_str,
                    StoredDirectoryEntry {
                        envelope_bytes: raw_bytes.to_vec(),
                        verified: verified.clone(),
                    },
                );
            }
        }
        Ok(verified)
    }

    pub fn prune_expired(&mut self, now_ms: u64) -> Vec<PeerId> {
        let expired_keys: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, e)| now_ms > e.verified.expires_at_ms)
            .map(|(k, _)| k.clone())
            .collect();
        let mut removed = Vec::with_capacity(expired_keys.len());
        for key in expired_keys {
            if let Some(entry) = self.entries.remove(&key) {
                removed.push(entry.verified.peer_id);
            }
        }
        removed
    }

    pub fn export_active(&mut self, now_ms: u64, limit: usize) -> Vec<Vec<u8>> {
        self.prune_expired(now_ms);
        let mut active: Vec<&StoredDirectoryEntry> = self.entries.values().collect();
        active.sort_by(|a, b| b.verified.published_at_ms.cmp(&a.verified.published_at_ms));
        active
            .into_iter()
            .take(limit)
            .map(|e| e.envelope_bytes.clone())
            .collect()
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_public_vs_private_and_relayed_multiaddrs() {
        let lan: Multiaddr = "/ip4/192.168.1.20/tcp/4001".parse().unwrap();
        let lan10: Multiaddr = "/ip4/10.0.0.15/tcp/4001".parse().unwrap();
        let loopback: Multiaddr = "/ip4/127.0.0.1/tcp/4001".parse().unwrap();
        let cgnat: Multiaddr = "/ip4/100.64.10.2/tcp/4001".parse().unwrap();
        let public_v4: Multiaddr = "/ip4/45.79.10.45/tcp/4001".parse().unwrap();
        let dns4: Multiaddr = "/dns4/relay.example.org/tcp/4001".parse().unwrap();
        let relayed: Multiaddr =
            "/ip4/45.79.10.45/tcp/4001/p2p/12D3KooWDpJ7As7BWAwRMfu1VU2WCqNjvq387JEYKDBj4kx6nXTN/p2p-circuit/p2p/12D3KooWPjceQrSwdWXPyLLeABRXmuqt69Rg3sBYbU1Nft9HyQ6X"
                .parse()
                .unwrap();

        assert!(!is_public_multiaddr(&lan));
        assert!(!is_public_multiaddr(&lan10));
        assert!(!is_public_multiaddr(&loopback));
        assert!(!is_public_multiaddr(&cgnat));
        assert!(is_public_multiaddr(&public_v4));
        assert!(is_public_multiaddr(&dns4));
        assert!(!is_public_multiaddr(&relayed));
        assert!(is_relayed_multiaddr(&relayed));
    }

    #[test]
    fn signed_presence_minimizes_lan_ips_and_rejects_tampering_or_expiry() {
        let keypair = Keypair::generate_ed25519();
        let peer_id = keypair.public().to_peer_id();
        let lan: Multiaddr = "/ip4/192.168.1.5/tcp/50000".parse().unwrap();
        let public_addr: Multiaddr = "/ip4/139.59.10.12/tcp/50000".parse().unwrap();
        let relay_addr: Multiaddr =
            "/ip4/45.79.10.9/tcp/4001/p2p/12D3KooWDpJ7As7BWAwRMfu1VU2WCqNjvq387JEYKDBj4kx6nXTN/p2p-circuit"
                .parse()
                .unwrap();

        let bytes =
            sign_peer_presence(&keypair, &[lan, public_addr, relay_addr], 120, 1_000_000).unwrap();

        let verified = verify_peer_presence(&peer_id, &bytes, 1_050_000).unwrap();
        assert_eq!(verified.expires_at_ms, 1_120_000);
        assert_eq!(verified.direct_addrs.len(), 1);
        assert_eq!(verified.signaling_addrs.len(), 1);
        assert!(
            verified
                .direct_addrs
                .iter()
                .all(|a| !is_relayed_multiaddr(a))
        );
        assert!(verified.signaling_addrs.iter().all(is_relayed_multiaddr));
        assert!(
            verified
                .direct_addrs
                .iter()
                .all(|a| !a.to_string().contains("192.168."))
        );

        // Wrong expected PeerId must fail
        let other = PeerId::random();
        assert!(verify_peer_presence(&other, &bytes, 1_050_000).is_err());

        // Expired record must fail
        assert!(verify_peer_presence(&peer_id, &bytes, 1_200_000).is_err());

        // Tampered payload must fail signature verification
        let mut tampered: SignedPresenceEnvelope = serde_json::from_slice(&bytes).unwrap();
        tampered.payload.direct_addresses[0] = "/ip4/139.59.10.99/tcp/50000".to_string();
        let tampered_bytes = serde_json::to_vec(&tampered).unwrap();
        assert!(verify_peer_presence(&peer_id, &tampered_bytes, 1_050_000).is_err());
    }

    #[test]
    fn parses_peer_lookup_targets_and_rejects_manual_circuit_addrs() {
        let pid = PeerId::random();
        assert_eq!(
            parse_peer_lookup_target(&pid.to_string()).unwrap(),
            PeerLookupTarget::PeerId(pid)
        );
        let full = format!("/ip4/203.0.113.1/tcp/4001/p2p/{pid}");
        match parse_peer_lookup_target(&full).unwrap() {
            PeerLookupTarget::Multiaddr { peer_id, .. } => assert_eq!(peer_id, pid),
            _ => panic!("expected multiaddr target"),
        }
        let manual_circuit = format!(
            "/ip4/203.0.113.1/tcp/4001/p2p/12D3KooWDpJ7As7BWAwRMfu1VU2WCqNjvq387JEYKDBj4kx6nXTN/p2p-circuit/p2p/{pid}"
        );
        assert!(parse_peer_lookup_target(&manual_circuit).is_err());
        assert!(parse_infrastructure_multiaddr("/ip4/203.0.113.1/tcp/4001").is_err());
        assert!(parse_infrastructure_multiaddr(&full).is_ok());
    }

    #[test]
    fn presence_directory_verifies_expires_and_removes_on_offline() {
        let key_a = Keypair::generate_ed25519();
        let peer_a = key_a.public().to_peer_id();
        let pub_addr: Multiaddr = "/ip4/139.59.10.12/tcp/4001".parse().unwrap();
        let priv_addr: Multiaddr = "/ip4/192.168.1.10/tcp/4001".parse().unwrap();

        let mut dir = PresenceDirectory::default();
        let online_env = sign_presence_envelope(
            &key_a,
            &[priv_addr, pub_addr],
            PresenceStatus::Online,
            60,
            1_000_000,
            false,
        )
        .unwrap();

        let verified = dir.ingest(&online_env, 1_010_000, false).unwrap();
        assert_eq!(verified.peer_id, peer_a);
        assert_eq!(verified.status, PresenceStatus::Online);
        assert_eq!(verified.direct_addrs.len(), 1);
        assert!(verified.direct_addrs.iter().all(|a| !a.to_string().contains("192.168.")));
        assert_eq!(dir.len(), 1);
        assert_eq!(dir.export_active(1_010_000, 50).len(), 1);

        // Older published_at_ms rollback attempt is rejected
        let stale_env = sign_presence_envelope(
            &key_a,
            &[],
            PresenceStatus::Online,
            60,
            900_000,
            false,
        )
        .unwrap();
        assert!(dir.ingest(&stale_env, 1_015_000, false).is_err());

        // Unexpected crash without Offline goodbye: expired at 1_061_000 (> 1_000_000 + 60s)
        let expired = dir.prune_expired(1_061_000);
        assert_eq!(expired, vec![peer_a]);
        assert_eq!(dir.len(), 0);

        // Graceful shutdown Offline goodbye removes active peer immediately
        let fresh_online = sign_presence_envelope(
            &key_a,
            &[],
            PresenceStatus::Online,
            90,
            1_070_000,
            false,
        )
        .unwrap();
        dir.ingest(&fresh_online, 1_071_000, false).unwrap();
        assert_eq!(dir.len(), 1);

        let offline_env = sign_presence_envelope(
            &key_a,
            &[],
            PresenceStatus::Offline,
            0,
            1_075_000,
            false,
        )
        .unwrap();
        let v_off = dir.ingest(&offline_env, 1_075_500, false).unwrap();
        assert_eq!(v_off.status, PresenceStatus::Offline);
        assert_eq!(dir.len(), 0);
    }
}
