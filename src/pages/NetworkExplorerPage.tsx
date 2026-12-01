import { useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { NetworkIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { PublicIdentityInfo } from "../types/identity";
import type { NavSectionId } from "../types/navigation";
import type {
  NetworkNodeStatus,
  PeerConnectionAttemptInfo,
  PeerConnectionState,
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

function connectionTone(
  state: PeerConnectionState,
): "neutral" | "gold" | "purple" {
  switch (state) {
    case "Connected":
      return "purple";
    case "Connecting":
    case "PendingApproval":
    case "Rejected":
    case "Failed":
      return "gold";
    default:
      return "neutral";
  }
}

function connectionLabel(state: PeerConnectionState): string {
  if (state === "PendingApproval") return "Pending Approval";
  return state;
}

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
  onConnectPeer,
  onDisconnectPeer,
  onNavigate,
}: NetworkExplorerPageProps) {
  const [copiedPeerId, setCopiedPeerId] = useState<string | null>(null);

  const isRunning = nodeStatus?.state === "Running";
  const isListening = Boolean(nodeStatus?.isListening);
  const discoveryActive = nodeStatus?.discoveryState === "Active";
  const identityReady = Boolean(identityInfo?.created);
  const discoveredPeers = nodeStatus?.discoveredPeers ?? [];
  const connectedPeers = nodeStatus?.connectedPeerDetails ?? [];
  const connectionStates = nodeStatus?.peerConnectionStates ?? [];
  const recentLifecycleEvents = nodeStatus?.recentLifecycleEvents ?? [];
  const connectedCount = nodeStatus?.connectedPeers ?? 0;
  const activeError =
    networkError ?? nodeStatus?.discoveryError ?? nodeStatus?.lastError ?? null;

  const stateByPeer = new Map<string, PeerConnectionAttemptInfo>();
  for (const item of connectionStates) {
    stateByPeer.set(item.peerId, item);
  }

  const handleCopyPeerId = async (peerId: string) => {
    try {
      await navigator.clipboard.writeText(peerId);
      setCopiedPeerId(peerId);
      window.setTimeout(() => setCopiedPeerId(null), 1600);
    } catch {
      setCopiedPeerId(null);
    }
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
            ) : !discoveryActive ? (
              <button
                type="button"
                className="btn btn-secondary"
                onClick={onStopNode}
                disabled={networkActionBusy}
              >
                Stop Node
              </button>
            ) : null}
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
            Ed25519 Peer IDs over Noise + Yamux. File transfers are not active
            in Stage 2.4.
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
            <h2 className="card-title">Connected Peers (Authenticated)</h2>
            <p className="card-description">
              Active TCP + Noise + Yamux sessions verified against each remote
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
            description="Select a discovered peer below and click Connect to establish an authenticated Noise session."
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
                      style={{ display: "flex", alignItems: "center", gap: 8 }}
                    >
                      <StatusBadge label="Connected" tone="purple" />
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
                      <span className="info-key">Remote LAN Address</span>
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
            <h2 className="card-title">Discovered Peers (Local Network)</h2>
            <p className="card-description">
              SHADOWSHARE installations advertising via mDNS on your LAN. A
              discovered peer is not connected until you click Connect.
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
            title="No peers discovered on the local network"
            description={
              discoveryActive
                ? "mDNS discovery is active and listening for SHADOWSHARE peers on your LAN. Ensure both devices are on the same multicast-capable Wi-Fi/LAN and OS firewalls allow local traffic."
                : "Click Enable Local Network Discovery above to bind a LAN port and start mDNS peer discovery."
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
              const peerError =
                effectiveState === "Failed" ||
                effectiveState === "Rejected" ||
                effectiveState === "Disconnected"
                  ? attempt?.lastError
                  : null;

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
                      style={{ display: "flex", alignItems: "center", gap: 8 }}
                    >
                      <StatusBadge
                        label={connectionLabel(effectiveState)}
                        tone={connectionTone(effectiveState)}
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
                            peer.addresses.length === 0
                          }
                        >
                          {effectiveState === "Connecting"
                            ? "Connecting..."
                            : effectiveState === "PendingApproval"
                              ? "Awaiting Approval..."
                              : "Connect"}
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
                      <span className="info-key">Local Network Address</span>
                      <span
                        className="info-value"
                        style={{
                          userSelect: "text",
                          wordBreak: "break-all",
                          textAlign: "right",
                        }}
                      >
                        {peer.addresses.join(" • ")}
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
