import { useEffect, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { NetworkIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { PublicIdentityInfo } from "../types/identity";
import type { NavSectionId } from "../types/navigation";
import type {
  DirectConnectionStage,
  InfrastructureStatus,
  InternetReachability,
  NetworkNodeStatus,
  PeerConnectionAttemptInfo,
  PeerConnectionState,
  PeerDiscoverySource,
} from "../types/network";

interface NetworkExplorerPageProps {
  identityInfo: PublicIdentityInfo | null;
  nodeStatus: NetworkNodeStatus | null;
  networkActionBusy: boolean;
  connectingPeerIds: Record<string, boolean>;
  networkError: string | null;
  onStartNode: () => void;
  onStopNode: () => void;
  onStartDiscovery: () => void;
  onStopDiscovery: () => void;
  onEnableInternet: () => void;
  onDisableInternet: () => void;
  onConfigureBootstrap: (bootstrapAddrs: string[]) => Promise<void>;
  onLookupInternetPeer: (target: string) => Promise<void>;
  onRefreshInternet: () => void;
  onConnectPeer: (peerId: string) => void;
  onDisconnectPeer: (peerId: string) => void;
  onNavigate: (section: NavSectionId) => void;
}

function formatTimestamp(ms: number): string {
  try {
    return new Date(ms).toLocaleTimeString();
  } catch {
    return String(ms);
  }
}

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${seconds}s`;
  const mins = Math.floor(seconds / 60);
  const secs = seconds % 60;
  return `${mins}m ${secs}s`;
}

function connectionLabel(state: PeerConnectionState): string {
  if (state === "PendingApproval") return "Pending Approval";
  return state;
}

function reachabilityLabel(r: InternetReachability): string {
  switch (r) {
    case "Public":
      return "Publicly Reachable";
    case "BehindNat":
      return "Behind NAT";
    case "RestrictiveNat":
      return "Restrictive NAT";
    default:
      return "Unknown / Probing";
  }
}

function reachabilityTone(
  r: InternetReachability,
): "neutral" | "gold" | "purple" {
  switch (r) {
    case "Public":
      return "purple";
    case "BehindNat":
    case "RestrictiveNat":
      return "gold";
    default:
      return "neutral";
  }
}

function connectionStageLabel(stage?: DirectConnectionStage): string {
  switch (stage) {
    case "DiscoveringPeer":
      return "Discovering Peer";
    case "CheckingReachability":
      return "Checking Reachability";
    case "AttemptingDirectConnection":
      return "Attempting Direct Connection";
    case "CoordinatingNatTraversal":
      return "Coordinating NAT Traversal";
    case "EstablishingDirectConnection":
      return "Establishing Direct Connection";
    case "WaitingForPeerApproval":
      return "Waiting for Peer Approval";
    case "ConnectedDirectly":
      return "Connected Directly";
    case "DirectConnectionFailed":
      return "Direct Connection Failed";
    default:
      return "Ready";
  }
}

function stageBadgeTone(
  stage?: DirectConnectionStage,
  fallbackState?: PeerConnectionState,
): "neutral" | "gold" | "purple" {
  if (stage === "ConnectedDirectly" || fallbackState === "Connected") {
    return "purple";
  }
  if (
    stage === "CheckingReachability" ||
    stage === "AttemptingDirectConnection" ||
    stage === "CoordinatingNatTraversal" ||
    stage === "EstablishingDirectConnection" ||
    stage === "WaitingForPeerApproval" ||
    stage === "DirectConnectionFailed" ||
    fallbackState === "Connecting" ||
    fallbackState === "PendingApproval" ||
    fallbackState === "Rejected" ||
    fallbackState === "Failed"
  ) {
    return "gold";
  }
  return "neutral";
}

function discoverySourceLabel(source?: PeerDiscoverySource): string {
  switch (source) {
    case "InternetDht":
      return "Internet DHT (Signed)";
    case "Manual":
      return "Manual / Direct Addr";
    default:
      return "LAN mDNS";
  }
}

function discoverySourceTone(
  source?: PeerDiscoverySource,
): "neutral" | "gold" | "purple" {
  switch (source) {
    case "InternetDht":
      return "purple";
    case "Manual":
      return "gold";
    default:
      return "neutral";
  }
}

function infraStatusTone(
  status: InfrastructureStatus,
): "neutral" | "gold" | "purple" {
  switch (status) {
    case "Connected":
      return "purple";
    case "Connecting":
    case "Failed":
      return "gold";
    default:
      return "neutral";
  }
}

const fieldInputStyle: React.CSSProperties = {
  width: "100%",
  padding: "9px 12px",
  borderRadius: "var(--radius-sm)",
  border: "1px solid var(--border-default)",
  backgroundColor: "var(--bg-elevated)",
  color: "var(--text-primary)",
  fontFamily: "var(--font-mono)",
  fontSize: 12,
  outline: "none",
};

export function NetworkExplorerPage({
  identityInfo,
  nodeStatus,
  networkActionBusy,
  connectingPeerIds,
  networkError,
  onStartNode,
  onStopNode,
  onStartDiscovery,
  onStopDiscovery,
  onEnableInternet,
  onDisableInternet,
  onConfigureBootstrap,
  onLookupInternetPeer,
  onRefreshInternet,
  onConnectPeer,
  onDisconnectPeer,
  onNavigate,
}: NetworkExplorerPageProps) {
  const [copiedPeerId, setCopiedPeerId] = useState<string | null>(null);
  const [copiedShareAddr, setCopiedShareAddr] = useState<string | null>(null);
  const [lookupInput, setLookupInput] = useState("");
  const [lookupMessage, setLookupMessage] = useState<string | null>(null);
  const [showBootstrapConfig, setShowBootstrapConfig] = useState(false);
  const [bootstrapDraft, setBootstrapDraft] = useState("");
  const [bootstrapSavedNote, setBootstrapSavedNote] = useState<string | null>(
    null,
  );

  const isRunning = nodeStatus?.state === "Running";
  const isListening = Boolean(nodeStatus?.isListening);
  const discoveryActive = nodeStatus?.discoveryState === "Active";
  const internetStatus = nodeStatus?.internetStatus;
  const internetEnabled = Boolean(internetStatus?.enabled);
  const connectedBootstrapCount =
    internetStatus?.bootstrapPeers.filter((b) => b.status === "Connected")
      .length ?? 0;
  const signalingReadyCount =
    internetStatus?.bootstrapPeers.filter((b) => b.signalingReady).length ?? 0;
  const identityReady = Boolean(identityInfo?.created);
  const discoveredPeers = nodeStatus?.discoveredPeers ?? [];
  const connectedPeers = nodeStatus?.connectedPeerDetails ?? [];
  const connectionStates = nodeStatus?.peerConnectionStates ?? [];
  const recentLifecycleEvents = nodeStatus?.recentLifecycleEvents ?? [];
  const connectedCount = nodeStatus?.connectedPeers ?? 0;
  const activeError =
    networkError ??
    internetStatus?.lastLookupError ??
    nodeStatus?.discoveryError ??
    nodeStatus?.lastError ??
    null;

  useEffect(() => {
    if (!showBootstrapConfig && internetStatus) {
      setBootstrapDraft(internetStatus.configuredBootstrapAddrs.join("\n"));
    }
  }, [showBootstrapConfig, internetStatus]);

  const handleCopyText = async (
    value: string,
    setter: (v: string | null) => void,
  ) => {
    try {
      await navigator.clipboard.writeText(value);
      setter(value);
      window.setTimeout(() => setter(null), 1600);
    } catch {
      setter(null);
    }
  };

  const handleLookupSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setLookupMessage(null);
    const trimmed = lookupInput.trim();
    if (!trimmed) return;
    try {
      await onLookupInternetPeer(trimmed);
      setLookupInput("");
      setLookupMessage(
        "Peer resolved and added to Discovered Peers. Click Connect Direct below when ready.",
      );
    } catch (err) {
      setLookupMessage(err instanceof Error ? err.message : String(err));
    }
  };

  const handleSaveBootstrap = async (e: React.FormEvent) => {
    e.preventDefault();
    setBootstrapSavedNote(null);
    const bootLines = bootstrapDraft
      .split(/\r?\n|,/)
      .map((s) => s.trim())
      .filter(Boolean);
    try {
      await onConfigureBootstrap(bootLines);
      setBootstrapSavedNote(
        "Bootstrap peer list saved cleanly. Enable or Refresh Internet P2P to connect.",
      );
    } catch (err) {
      setBootstrapSavedNote(err instanceof Error ? err.message : String(err));
    }
  };

  const stateByPeer = new Map<string, PeerConnectionAttemptInfo>();
  for (const item of connectionStates) {
    stateByPeer.set(item.peerId, item);
  }

  const handleCopyPeerId = async (peerId: string) => {
    await handleCopyText(peerId, setCopiedPeerId);
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Local Network Node &amp; mDNS Discovery</h2>
            <p className="card-description">
              Explicitly enable Local Network mode (`/ip4/0.0.0.0/tcp/0`) to
              discover compatible SHADOWSHARE peers and establish authenticated
              Noise connections.
            </p>
          </div>

          <div
            style={{
              display: "flex",
              flexWrap: "wrap",
              alignItems: "center",
              gap: 8,
            }}
          >
            {discoveryActive ? (
              <button
                type="button"
                className="btn btn-secondary"
                onClick={onStopDiscovery}
                disabled={networkActionBusy}
              >
                {networkActionBusy ? "Stopping..." : "Stop Discovery"}
              </button>
            ) : (
              <button
                type="button"
                className="btn btn-primary"
                onClick={onStartDiscovery}
                disabled={networkActionBusy}
              >
                {networkActionBusy
                  ? "Starting..."
                  : "Enable Local Network Discovery"}
              </button>
            )}

            {!isRunning ? (
              <button
                type="button"
                className="btn btn-secondary"
                onClick={onStartNode}
                disabled={networkActionBusy}
              >
                Start Loopback
              </button>
            ) : (
              <button
                type="button"
                className="btn btn-secondary"
                onClick={onStopNode}
                disabled={networkActionBusy}
              >
                Stop Node
              </button>
            )}
          </div>
        </div>

        <div
          style={{
            display: "flex",
            flexWrap: "wrap",
            gap: 8,
            marginBottom: 16,
          }}
        >
          <StatusBadge
            label={
              identityReady ? "Identity: Initialized" : "Identity: Not Created"
            }
            tone={identityReady ? "gold" : "neutral"}
          />
          <StatusBadge
            label={
              isListening
                ? nodeStatus?.listenMode === "LocalNetwork"
                  ? "Node Listening: LAN"
                  : "Node Listening: Loopback"
                : "Node Listening: Inactive"
            }
            tone={isListening ? "purple" : "neutral"}
          />
          <StatusBadge
            label={`Discovery: ${nodeStatus?.discoveryState ?? "Inactive"}`}
            tone={discoveryActive ? "purple" : "neutral"}
          />
          <StatusBadge
            label={`Peers Discovered: ${discoveredPeers.length}`}
            tone={discoveredPeers.length > 0 ? "gold" : "neutral"}
          />
          <StatusBadge
            label={`Peers Connected: ${connectedCount}`}
            tone={connectedCount > 0 ? "purple" : "neutral"}
          />
        </div>

        {!identityReady ? (
          <div
            style={{
              marginBottom: 16,
              padding: "12px 14px",
              borderRadius: "var(--radius-sm)",
              border: "1px solid var(--gold-border)",
              backgroundColor: "var(--gold-wash)",
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 12,
            }}
          >
            <span className="card-description" style={{ color: "var(--gold-main)" }}>
              No local Ed25519 identity exists yet. Create your identity in
              Settings before starting the libp2p node.
            </span>
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => onNavigate("settings")}
            >
              Open Settings
            </button>
          </div>
        ) : null}

        <div
          style={{
            marginBottom: 16,
            padding: "10px 14px",
            borderRadius: "var(--radius-sm)",
            border: "1px solid var(--border-subtle)",
            backgroundColor: "var(--bg-elevated)",
          }}
        >
          <p className="card-description" style={{ marginTop: 0 }}>
            <strong>Scope &amp; Security:</strong> mDNS discovery works only on
            local multicast-capable networks. Connections authenticate remote
            Ed25519 Peer IDs over Noise + Yamux before allowing encrypted peer
            transfers.
          </p>
        </div>

        {activeError ? (
          <p
            className="card-description"
            style={{ color: "#e5989b", marginBottom: 14 }}
          >
            {activeError}
          </p>
        ) : null}

        <div className="info-list">
          <div className="info-row">
            <span className="info-key">Local Peer ID</span>
            <span
              className="info-value"
              style={{
                userSelect: "text",
                wordBreak: "break-all",
                textAlign: "right",
              }}
            >
              {nodeStatus?.localPeerId ??
                identityInfo?.peerId ??
                "Not initialized"}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">Listening Addresses</span>
            <span
              className="info-value"
              style={{
                userSelect: "text",
                wordBreak: "break-all",
                textAlign: "right",
              }}
            >
              {nodeStatus && nodeStatus.listeningAddresses.length > 0
                ? nodeStatus.listeningAddresses.join(" • ")
                : "Not listening"}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">Transport / Security / Mux</span>
            <span className="info-value">
              {nodeStatus
                ? `${nodeStatus.transport} • ${nodeStatus.security} • ${nodeStatus.multiplexer}`
                : "TCP • Noise • Yamux"}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">Protocols</span>
            <span className="info-value">
              Identify: {nodeStatus?.identifyStatus ?? "Inactive"} | Ping:{" "}
              {nodeStatus?.pingStatus ?? "Inactive"} | mDNS:{" "}
              {nodeStatus?.discoveryState ?? "Inactive"}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">Uptime</span>
            <span className="info-value">
              {isRunning && nodeStatus?.uptimeSeconds != null
                ? `${nodeStatus.uptimeSeconds}s`
                : "—"}
            </span>
          </div>
        </div>
      </section>

      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Internet-Wide Direct P2P Connectivity (DHT • AutoNAT • DCUtR)</h2>
            <p className="card-description">
              Connect directly peer-to-peer across separate internet networks without central storage or relayed transfers.
              Attempts direct TCP first, using ephemeral DCUtR NAT hole-punching signaling only when needed.
            </p>
          </div>

          <div
            style={{
              display: "flex",
              flexWrap: "wrap",
              alignItems: "center",
              gap: 8,
            }}
          >
            {internetEnabled ? (
              <>
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={onRefreshInternet}
                  disabled={networkActionBusy}
                >
                  Refresh
                </button>
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={onDisableInternet}
                  disabled={networkActionBusy}
                >
                  Disable Internet P2P
                </button>
              </>
            ) : (
              <button
                type="button"
                className="btn btn-primary"
                onClick={onEnableInternet}
                disabled={networkActionBusy}
              >
                {networkActionBusy ? "Connecting..." : "Enable Internet P2P"}
              </button>
            )}
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => setShowBootstrapConfig((v) => !v)}
            >
              {showBootstrapConfig ? "Hide Bootstrap Peers" : "Configure Bootstrap Peers"}
            </button>
          </div>
        </div>

        <div
          style={{
            display: "flex",
            flexWrap: "wrap",
            gap: 8,
            marginBottom: 16,
          }}
        >
          <StatusBadge
            label={internetEnabled ? "Internet P2P: Active" : "Internet P2P: Off"}
            tone={internetEnabled ? "purple" : "neutral"}
          />
          {internetEnabled ? (
            <StatusBadge
              label={`Stage: ${connectionStageLabel(internetStatus?.stage)}`}
              tone={stageBadgeTone(internetStatus?.stage)}
            />
          ) : null}
          <StatusBadge
            label={`Reachability: ${reachabilityLabel(internetStatus?.reachability ?? "Unknown")}`}
            tone={reachabilityTone(internetStatus?.reachability ?? "Unknown")}
          />
          <StatusBadge
            label={`Bootstrap Helpers: ${connectedBootstrapCount}/${internetStatus?.configuredBootstrapAddrs.length ?? 0}${signalingReadyCount > 0 ? ` (${signalingReadyCount} DCUtR Signaling Ready)` : ""}`}
            tone={
              connectedBootstrapCount > 0
                ? "purple"
                : (internetStatus?.configuredBootstrapAddrs.length ?? 0) > 0
                  ? "gold"
                  : "neutral"
            }
          />
          <StatusBadge
            label={`DHT: ${internetStatus?.dhtStatus ?? "Inactive"}`}
            tone={internetEnabled ? "gold" : "neutral"}
          />
        </div>

        <div className="info-list" style={{ marginBottom: 16 }}>
          <div className="info-row">
            <span className="info-key">Shareable Direct Addresses (if publicly reachable)</span>
            <div style={{ display: "flex", flexDirection: "column", alignItems: "flex-end", gap: 6 }}>
              {internetStatus && internetStatus.shareablePeerAddresses.length > 0 ? (
                internetStatus.shareablePeerAddresses.map((addr) => (
                  <div key={addr} style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap", justifyContent: "flex-end" }}>
                    <span className="info-value" style={{ userSelect: "text", wordBreak: "break-all" }}>
                      {addr}
                    </span>
                    <button
                      type="button"
                      className="btn btn-secondary"
                      style={{ padding: "3px 8px", fontSize: 11 }}
                      onClick={() => handleCopyText(addr, setCopiedShareAddr)}
                    >
                      {copiedShareAddr === addr ? "Copied" : "Copy Addr"}
                    </button>
                  </div>
                ))
              ) : (
                <span className="info-value">
                  {internetEnabled
                    ? "Behind NAT or probing public IP — share your Peer ID above for DHT + DCUtR hole punching"
                    : "Enable Internet P2P to probe reachability and publish your signed DHT presence"}
                </span>
              )}
            </div>
          </div>

          <div className="info-row">
            <span className="info-key">Public Observed Addresses</span>
            <span className="info-value" style={{ userSelect: "text", wordBreak: "break-all", textAlign: "right" }}>
              {internetStatus && internetStatus.publicAddresses.length > 0
                ? internetStatus.publicAddresses.join(" • ")
                : "None observed (private NAT or not probed yet)"}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">NAT Traversal &amp; AutoNAT Diagnostics</span>
            <span className="info-value" style={{ textAlign: "right", wordBreak: "break-word" }}>
              {internetStatus?.natTraversalSummary ?? "Idle"}
              {internetStatus?.autonatDiagnostics ? ` • ${internetStatus.autonatDiagnostics}` : ""}
            </span>
          </div>
        </div>

        <form
          onSubmit={handleLookupSubmit}
          style={{
            display: "flex",
            flexDirection: "column",
            gap: 8,
            padding: "12px 14px",
            borderRadius: "var(--radius-sm)",
            border: "1px solid var(--border-subtle)",
            backgroundColor: "rgba(17, 17, 24, 0.55)",
            marginBottom: showBootstrapConfig ? 14 : 0,
          }}
        >
          <span className="info-key" style={{ color: "var(--text-primary)", fontWeight: 600 }}>
            Find Remote Internet Peer (Peer ID via Signed DHT or Direct Multiaddress)
          </span>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
            <input
              type="text"
              value={lookupInput}
              onChange={(e) => setLookupInput(e.target.value)}
              placeholder="e.g. 12D3KooW... or /ip4/<PublicIP>/tcp/<Port>/p2p/<PeerId>"
              style={{ ...fieldInputStyle, flex: "1 1 320px" }}
              disabled={!isRunning || networkActionBusy}
            />
            <button
              type="submit"
              className="btn btn-primary"
              disabled={!isRunning || networkActionBusy || !lookupInput.trim()}
            >
              Lookup &amp; Add Peer
            </button>
          </div>
          {!isRunning ? (
            <span className="card-description" style={{ marginTop: 0 }}>
              Enable Internet P2P or Local Network first so your Swarm node is running before looking up a peer.
            </span>
          ) : null}
          {lookupMessage ? (
            <span className="card-description" style={{ color: "var(--gold-main)", marginTop: 0 }}>
              {lookupMessage}
            </span>
          ) : null}
        </form>

        {showBootstrapConfig ? (
          <form
            onSubmit={handleSaveBootstrap}
            style={{
              display: "flex",
              flexDirection: "column",
              gap: 12,
              padding: "14px 16px",
              borderRadius: "var(--radius-sm)",
              border: "1px solid var(--gold-border)",
              backgroundColor: "rgba(24, 24, 34, 0.72)",
            }}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
              <span className="info-key" style={{ color: "var(--gold-main)", fontWeight: 600 }}>
                Optional Bootstrap Peers (Kademlia DHT, AutoNAT &amp; Ephemeral DCUtR Signaling)
              </span>
              <span className="card-description" style={{ marginTop: 0 }}>
                Bootstrap helpers assist peer discovery and hole-punch coordination only. All file transfers and sessions remain strictly direct P2P.
              </span>
            </div>

            <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
              <label className="info-key">Bootstrap Multiaddresses (one per line, must end with `/p2p/&lt;PeerId&gt;`)</label>
              <textarea
                rows={3}
                value={bootstrapDraft}
                onChange={(e) => setBootstrapDraft(e.target.value)}
                placeholder="/ip4/<PublicHostOrIP>/tcp/4001/p2p/<BootstrapPeerId>"
                style={{ ...fieldInputStyle, resize: "vertical" }}
              />
            </div>

            {internetStatus && internetStatus.bootstrapPeers.length > 0 ? (
              <div className="info-list">
                {internetStatus.bootstrapPeers.map((boot) => (
                  <div key={`boot-${boot.peerId}`} className="info-row">
                    <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                      <StatusBadge label={`Bootstrap: ${boot.status}`} tone={infraStatusTone(boot.status)} />
                      {boot.signalingReady ? (
                        <StatusBadge label="DCUtR Signaling Ready" tone="purple" />
                      ) : null}
                      <span className="info-value" style={{ wordBreak: "break-all" }}>{boot.address}</span>
                    </div>
                    <span className="card-description" style={{ marginTop: 0 }}>
                      {boot.lastError ?? (boot.signalingReady ? "DHT + AutoNAT + DCUtR Signaling active" : boot.status)}
                    </span>
                  </div>
                ))}
              </div>
            ) : null}

            <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: 12, flexWrap: "wrap" }}>
              <span className="card-description" style={{ color: "var(--gold-main)", marginTop: 0 }}>
                {bootstrapSavedNote ?? "You can run a lightweight helper node (`cargo run --bin shadowshare-relay`) or set SHADOWSHARE_BOOTSTRAP_PEERS."}
              </span>
              <button type="submit" className="btn btn-primary" disabled={networkActionBusy}>
                Save Bootstrap Peers
              </button>
            </div>
          </form>
        ) : null}
      </section>

      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Connected Peers (Authenticated Direct P2P)</h2>
            <p className="card-description">
              Active direct TCP + Noise + Yamux sessions verified against each remote
              peer&apos;s Ed25519 Peer ID.
            </p>
          </div>
          <StatusBadge
            label={`${connectedPeers.length} Connected`}
            tone={connectedPeers.length > 0 ? "purple" : "neutral"}
          />
        </div>

        {connectedPeers.length === 0 ? (
          <EmptyState
            icon={<NetworkIcon />}
            title="No peers connected"
            description="Select a discovered peer below and click Connect Direct to establish an authenticated Noise session."
          />
        ) : (
          <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
            {connectedPeers.map((peer) => {
              const isBusy = Boolean(connectingPeerIds[peer.peerId]);
              return (
                <div
                  key={peer.peerId}
                  style={{
                    padding: "14px 16px",
                    borderRadius: "var(--radius-sm)",
                    border: "1px solid var(--purple-border)",
                    backgroundColor: "var(--bg-elevated)",
                    display: "flex",
                    flexDirection: "column",
                    gap: 10,
                  }}
                >
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "space-between",
                      gap: 12,
                      flexWrap: "wrap",
                    }}
                  >
                    <div
                      style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}
                    >
                      <StatusBadge label="Connected Directly" tone="purple" />
                      <StatusBadge
                        label={
                          peer.establishedViaNatPunch
                            ? "Direct TCP (DCUtR NAT Hole-Punched)"
                            : "Direct TCP"
                        }
                        tone="purple"
                      />
                      <span
                        className="card-description"
                        style={{ marginTop: 0 }}
                      >
                        Duration: {formatDuration(peer.durationSeconds)} •{" "}
                        {peer.connectionIds.length} link(s)
                      </span>
                    </div>

                    <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "5px 10px", fontSize: 12 }}
                        onClick={() => handleCopyPeerId(peer.peerId)}
                      >
                        {copiedPeerId === peer.peerId
                          ? "Copied"
                          : "Copy Peer ID"}
                      </button>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "5px 10px", fontSize: 12 }}
                        onClick={() => onDisconnectPeer(peer.peerId)}
                        disabled={isBusy}
                      >
                        {isBusy ? "Disconnecting..." : "Disconnect"}
                      </button>
                    </div>
                  </div>

                  <div className="info-list">
                    <div className="info-row">
                      <span className="info-key">Remote Peer ID</span>
                      <span
                        className="info-value"
                        style={{
                          userSelect: "text",
                          wordBreak: "break-all",
                          textAlign: "right",
                        }}
                      >
                        {peer.peerId}
                      </span>
                    </div>
                    <div className="info-row">
                      <span className="info-key">Direct Remote Multiaddress</span>
                      <span
                        className="info-value"
                        style={{
                          userSelect: "text",
                          wordBreak: "break-all",
                          textAlign: "right",
                        }}
                      >
                        {peer.address}
                      </span>
                    </div>
                    {peer.natDiagnostics ? (
                      <div className="info-row">
                        <span className="info-key">NAT Traversal Diagnostic</span>
                        <span className="info-value" style={{ textAlign: "right" }}>
                          {peer.natDiagnostics}
                        </span>
                      </div>
                    ) : null}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </section>

      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Discovered Peers (LAN &amp; Internet)</h2>
            <p className="card-description">
              SHADOWSHARE installations discovered via local mDNS, signed Kademlia DHT records,
              or direct Peer ID / multiaddr lookup. A discovered peer is never trusted until you connect &amp; approve.
            </p>
          </div>
          <StatusBadge
            label={`${discoveredPeers.length} Discovered`}
            tone={discoveredPeers.length > 0 ? "gold" : "neutral"}
          />
        </div>

        {discoveredPeers.length === 0 ? (
          <EmptyState
            icon={<NetworkIcon />}
            title="No peers discovered yet"
            description={
              discoveryActive || internetEnabled
                ? "Listening for peers via enabled discovery channels. On LAN ensure multicast Wi-Fi is open; across the internet use Peer ID / Direct Address lookup above."
                : "Enable Local Network Discovery (LAN mDNS) or Internet P2P above to start discovering SHADOWSHARE peers."
            }
          />
        ) : (
          <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
            {discoveredPeers.map((peer) => {
              const attempt = stateByPeer.get(peer.peerId);
              const isLocallyConnecting = Boolean(connectingPeerIds[peer.peerId]);
              const effectiveState: PeerConnectionState = peer.isConnected
                ? "Connected"
                : isLocallyConnecting
                  ? "Connecting"
                  : attempt?.state ?? "Disconnected";
              const effectiveStage = peer.isConnected
                ? "ConnectedDirectly"
                : isLocallyConnecting && !attempt?.stage
                  ? "AttemptingDirectConnection"
                  : attempt?.stage;
              const stageDisplay = effectiveStage
                ? connectionStageLabel(effectiveStage)
                : connectionLabel(effectiveState);
              const peerError =
                effectiveState === "Failed" ||
                effectiveState === "Rejected" ||
                effectiveState === "Disconnected"
                  ? attempt?.lastError
                  : null;
              const canDialPeer =
                peer.addresses.length > 0 || Boolean(peer.natSignalingAvailable);

              return (
                <div
                  key={peer.peerId}
                  style={{
                    padding: "14px 16px",
                    borderRadius: "var(--radius-sm)",
                    border: "1px solid var(--border-default)",
                    backgroundColor: "var(--bg-elevated)",
                    display: "flex",
                    flexDirection: "column",
                    gap: 10,
                  }}
                >
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "space-between",
                      gap: 12,
                      flexWrap: "wrap",
                    }}
                  >
                    <div
                      style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}
                    >
                      <StatusBadge
                        label={stageDisplay}
                        tone={stageBadgeTone(effectiveStage, effectiveState)}
                      />
                      <StatusBadge
                        label={discoverySourceLabel(peer.discoverySource)}
                        tone={discoverySourceTone(peer.discoverySource)}
                      />
                      <StatusBadge
                        label={
                          peer.addresses.length > 0
                            ? peer.natSignalingAvailable
                              ? "Direct TCP + DCUtR Ready"
                              : "Direct TCP"
                            : peer.natSignalingAvailable
                              ? "DCUtR NAT Hole Punch Ready"
                              : "Direct Unverified"
                        }
                        tone="neutral"
                      />
                      <span
                        className="card-description"
                        style={{ marginTop: 0 }}
                      >
                        Last seen: {formatTimestamp(peer.lastDiscoveredAtMs)}
                      </span>
                    </div>

                    <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "5px 10px", fontSize: 12 }}
                        onClick={() => handleCopyPeerId(peer.peerId)}
                      >
                        {copiedPeerId === peer.peerId
                          ? "Copied"
                          : "Copy Peer ID"}
                      </button>

                      {effectiveState === "Connected" ? (
                        <button
                          type="button"
                          className="btn btn-secondary"
                          style={{ padding: "5px 12px", fontSize: 12 }}
                          onClick={() => onDisconnectPeer(peer.peerId)}
                          disabled={isLocallyConnecting}
                        >
                          Disconnect
                        </button>
                      ) : (
                        <button
                          type="button"
                          className="btn btn-primary"
                          style={{ padding: "5px 12px", fontSize: 12 }}
                          onClick={() => onConnectPeer(peer.peerId)}
                          disabled={
                            !isRunning ||
                            effectiveState === "Connecting" ||
                            effectiveState === "PendingApproval" ||
                            !canDialPeer
                          }
                        >
                          {effectiveState === "Connecting"
                            ? connectionStageLabel(effectiveStage)
                            : effectiveState === "PendingApproval"
                              ? "Waiting for Peer Approval..."
                              : "Connect Direct"}
                        </button>
                      )}
                    </div>
                  </div>

                  {peerError ? (
                    <p
                      className="card-description"
                      style={{ color: "#e5989b", marginTop: 0 }}
                    >
                      {peerError}
                    </p>
                  ) : null}

                  <div className="info-list">
                    <div className="info-row">
                      <span className="info-key">Peer ID</span>
                      <span
                        className="info-value"
                        style={{
                          userSelect: "text",
                          wordBreak: "break-all",
                          textAlign: "right",
                        }}
                      >
                        {peer.peerId}
                      </span>
                    </div>
                    <div className="info-row">
                      <span className="info-key">Direct Multiaddresses</span>
                      <span
                        className="info-value"
                        style={{
                          userSelect: "text",
                          wordBreak: "break-all",
                          textAlign: "right",
                        }}
                      >
                        {peer.addresses.length > 0
                          ? peer.addresses.join(" • ")
                          : peer.natSignalingAvailable
                            ? "Behind NAT — will negotiate direct TCP via ephemeral DCUtR NAT traversal"
                            : "No direct address recorded"}
                      </span>
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </section>

      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Recent Connection Events</h2>
            <p className="card-description">
              Structured lifecycle history from the Rust Swarm (timeouts,
              rejections, and disconnect reasons remain visible here).
            </p>
          </div>
          <StatusBadge
            label={`${recentLifecycleEvents.length} Events`}
            tone="neutral"
          />
        </div>

        {recentLifecycleEvents.length === 0 ? (
          <p className="card-description">
            No connection lifecycle events recorded in this session yet.
          </p>
        ) : (
          <div className="info-list">
            {[...recentLifecycleEvents]
              .reverse()
              .slice(0, 10)
              .map((ev, idx) => (
                <div
                  key={`${ev.timestampMs}-${ev.eventType}-${idx}`}
                  className="info-row"
                >
                  <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
                    <span className="info-key" style={{ color: "var(--text-primary)" }}>
                      {ev.eventType} • {ev.connectionState}
                    </span>
                    <span className="card-description" style={{ marginTop: 0 }}>
                      {ev.reason ?? "No extra detail"}
                      {ev.remotePeerId ? ` • Peer: ${ev.remotePeerId.slice(0, 14)}...` : ""}
                      {ev.initiator ? ` (${ev.initiator})` : ""}
                    </span>
                  </div>
                  <span className="info-value">
                    {formatTimestamp(ev.timestampMs)}
                  </span>
                </div>
              ))}
          </div>
        )}
      </section>
    </div>
  );
}
