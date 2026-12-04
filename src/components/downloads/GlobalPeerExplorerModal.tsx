import { useEffect, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { EmptyState } from "../common/EmptyState";
import { NetworkIcon } from "../common/Icons";
import { StatusBadge } from "../common/StatusBadge";
import {
  addManualTorrentPeer,
  getTorrentPeers,
} from "../../services/torrentService";
import type {
  GlobalPeerInfo,
  TorrentPeersSnapshot,
  TorrentRecord,
} from "../../types/torrent";
import { formatBytes, formatTransferSpeed } from "../../utils/format";

interface GlobalPeerExplorerModalProps {
  open: boolean;
  torrents: TorrentRecord[];
  initialTorrentId?: number | null;
  onClose: () => void;
}

type PeerStateFilter = "all" | "live" | "connecting" | "queued" | "dead";

function peerStateLabel(state: string): string {
  switch (state) {
    case "live":
      return "Connected";
    case "connecting":
      return "Connecting";
    case "queued":
      return "Discovered (Queued)";
    case "dead":
      return "Unreachable";
    case "not needed":
      return "Idle";
    default:
      return state;
  }
}

function peerStateTone(state: string): "purple" | "gold" | "neutral" {
  switch (state) {
    case "live":
      return "purple";
    case "connecting":
    case "dead":
      return "gold";
    default:
      return "neutral";
  }
}

export function GlobalPeerExplorerModal({
  open,
  torrents,
  initialTorrentId = null,
  onClose,
}: GlobalPeerExplorerModalProps) {
  const [selectedTorrentId, setSelectedTorrentId] = useState<number | null>(
    initialTorrentId,
  );
  const [peersSnapshot, setPeersSnapshot] =
    useState<TorrentPeersSnapshot | null>(null);
  const [stateFilter, setStateFilter] = useState<PeerStateFilter>("all");
  const [error, setError] = useState<string | null>(null);
  const [manualPeerInput, setManualPeerInput] = useState("");
  const [manualPeerBusy, setManualPeerBusy] = useState(false);
  const [manualPeerError, setManualPeerError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    if (
      initialTorrentId !== null &&
      torrents.some((t) => t.id === initialTorrentId)
    ) {
      setSelectedTorrentId(initialTorrentId);
    } else if (
      selectedTorrentId === null ||
      !torrents.some((t) => t.id === selectedTorrentId)
    ) {
      setSelectedTorrentId(torrents[0]?.id ?? null);
    }
  }, [open, initialTorrentId, torrents, selectedTorrentId]);

  useEffect(() => {
    if (!open) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, onClose]);

  useEffect(() => {
    if (!open || selectedTorrentId === null) {
      setPeersSnapshot(null);
      return;
    }

    let cancelled = false;
    const poll = async () => {
      try {
        const snap = await getTorrentPeers(selectedTorrentId);
        if (!cancelled) {
          setPeersSnapshot(snap);
          setError(null);
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : String(err));
        }
      }
    };

    void poll();
    const timer = window.setInterval(() => {
      void poll();
    }, 1500);

    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [open, selectedTorrentId]);

  const selectedTorrent = useMemo(
    () => torrents.find((t) => t.id === selectedTorrentId) ?? null,
    [torrents, selectedTorrentId],
  );

  const filteredPeers = useMemo(() => {
    const list: GlobalPeerInfo[] = peersSnapshot?.peers ?? [];
    if (stateFilter === "all") return list;
    return list.filter((p) => p.state === stateFilter);
  }, [peersSnapshot, stateFilter]);

  if (!open) return null;

  const modalContent = (
    <div
      className="modal-backdrop"
      role="dialog"
      aria-modal="true"
      aria-labelledby="global-peer-explorer-title"
      onClick={(e) => {
        if (e.target === e.currentTarget) {
          onClose();
        }
      }}
    >
      <div className="modal-card" style={{ maxWidth: 920 }}>
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 12,
            marginBottom: 14,
            paddingBottom: 12,
            borderBottom: "1px solid var(--border-subtle)",
          }}
        >
          <div>
            <h3 id="global-peer-explorer-title" className="modal-title">
              Global Peer Explorer
            </h3>
            <p className="modal-body" style={{ marginTop: 2 }}>
              Live swarm peer statistics and active connections reported by the
              P2P engine.
            </p>
          </div>
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <StatusBadge label="Live Engine Data" tone="purple" />
            <button
              type="button"
              className="btn btn-secondary"
              style={{ padding: "5px 9px", fontSize: 12 }}
              aria-label="Close Global Peer Explorer"
              onClick={onClose}
            >
              ✕
            </button>
          </div>
        </div>

        {torrents.length === 0 ? (
          <EmptyState
            icon={<NetworkIcon />}
            title="No active or saved downloads"
            description="Add a magnet link, open a .torrent file, or create a torrent to inspect swarm peers."
          />
        ) : (
          <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
                gap: 12,
                flexWrap: "wrap",
              }}
            >
              <div style={{ flex: 1, minWidth: 240 }}>
                <label
                  htmlFor="peer-explorer-torrent-select"
                  className="info-key"
                  style={{ display: "block", marginBottom: 6 }}
                >
                  Select Download
                </label>
                <select
                  id="peer-explorer-torrent-select"
                  className="form-input"
                  value={selectedTorrentId ?? ""}
                  onChange={(e) => setSelectedTorrentId(Number(e.target.value))}
                >
                  {torrents.map((t) => (
                    <option key={t.id} value={t.id}>
                      {t.name} ({t.connectedPeers} connected · {t.seenPeers}{" "}
                      discovered)
                    </option>
                  ))}
                </select>
              </div>

              {selectedTorrent ? (
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    gap: 10,
                    paddingTop: 18,
                  }}
                >
                  <StatusBadge label={selectedTorrent.status} tone="neutral" />
                </div>
              ) : null}
            </div>

            {error ? (
              <div
                style={{
                  padding: "8px 12px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px solid var(--gold-border)",
                  background: "rgba(212, 168, 83, 0.08)",
                  color: "var(--gold-main)",
                  fontSize: 12,
                }}
              >
                {error}
              </div>
            ) : null}

            {/* Aggregate Engine Statistics */}
            <div className="dl-details-grid">
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Connected Peers</div>
                <div className="dl-detail-value">
                  {peersSnapshot?.connectedPeers ??
                    selectedTorrent?.connectedPeers ??
                    0}
                </div>
              </div>
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Discovered Peers</div>
                <div className="dl-detail-value">
                  {peersSnapshot?.discoveredPeers ??
                    selectedTorrent?.seenPeers ??
                    0}
                </div>
              </div>
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Connecting</div>
                <div className="dl-detail-value">
                  {peersSnapshot?.connectingPeers ??
                    selectedTorrent?.diagnostics?.connectingPeers ??
                    0}
                </div>
              </div>
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Failed / Unreachable</div>
                <div className="dl-detail-value">
                  {peersSnapshot?.failedPeers ??
                    selectedTorrent?.diagnostics?.failedPeers ??
                    0}
                </div>
              </div>
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Seeders / Downloaders</div>
                <div className="dl-detail-value">
                  {peersSnapshot?.connectedSeeders ??
                    selectedTorrent?.diagnostics?.seederPeers ??
                    0}{" "}
                  seeders ·{" "}
                  {peersSnapshot?.connectedDownloaders ??
                    selectedTorrent?.diagnostics?.connectedDownloaders ??
                    0}{" "}
                  downloaders
                </div>
              </div>
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Transport (TCP / uTP)</div>
                <div className="dl-detail-value">
                  {peersSnapshot?.liveTcpPeers ??
                    selectedTorrent?.diagnostics?.liveTcpPeers ??
                    0}{" "}
                  TCP ·{" "}
                  {peersSnapshot?.liveUtpPeers ??
                    selectedTorrent?.diagnostics?.liveUtpPeers ??
                    0}{" "}
                  uTP
                </div>
              </div>
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Download Speed</div>
                <div className="dl-detail-value">
                  {formatTransferSpeed(
                    peersSnapshot?.downloadSpeedBps ??
                      selectedTorrent?.downloadSpeedBps ??
                      0,
                  )}
                </div>
              </div>
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Upload Speed</div>
                <div className="dl-detail-value">
                  {formatTransferSpeed(
                    peersSnapshot?.uploadSpeedBps ??
                      selectedTorrent?.uploadSpeedBps ??
                      0,
                  )}
                </div>
              </div>
            </div>

            {/* Filter Tabs */}
            <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
              {(
                [
                  ["all", "All"],
                  ["live", "Connected"],
                  ["connecting", "Connecting"],
                  ["queued", "Discovered"],
                  ["dead", "Unreachable"],
                ] as Array<[PeerStateFilter, string]>
              ).map(([id, label]) => (
                <button
                  key={id}
                  type="button"
                  className={
                    stateFilter === id ? "btn btn-primary" : "btn btn-secondary"
                  }
                  style={{ padding: "5px 11px", fontSize: 12 }}
                  onClick={() => setStateFilter(id)}
                >
                  {label}
                </button>
              ))}
            </div>

            {/* Peer Table */}
            <div
              style={{
                borderRadius: "var(--radius-sm)",
                border: "1px solid var(--border-subtle)",
                background: "rgba(12, 12, 18, 0.72)",
                overflowX: "auto",
                maxHeight: 300,
                overflowY: "auto",
              }}
            >
              {filteredPeers.length === 0 ? (
                <div
                  style={{
                    padding: "22px 16px",
                    textAlign: "center",
                    fontSize: 12.5,
                    color: "var(--text-muted)",
                  }}
                >
                  {selectedTorrent?.status === "Paused" ||
                  selectedTorrent?.status === "Completed"
                    ? "This download is currently paused or completed. Resume or share it to inspect live peer connections."
                    : "No peer records match this filter yet."}
                </div>
              ) : (
                <table
                  style={{
                    width: "100%",
                    borderCollapse: "collapse",
                    fontSize: 12,
                    textAlign: "left",
                  }}
                >
                  <thead>
                    <tr
                      style={{
                        borderBottom: "1px solid var(--border-subtle)",
                        color: "var(--text-muted)",
                        fontSize: 11,
                      }}
                    >
                      <th style={{ padding: "9px 10px" }}>Status</th>
                      <th style={{ padding: "9px 10px" }}>Peer / Client</th>
                      <th style={{ padding: "9px 10px" }}>Country</th>
                      <th style={{ padding: "9px 10px" }}>Download</th>
                      <th style={{ padding: "9px 10px" }}>Upload</th>
                      <th style={{ padding: "9px 10px" }}>Type</th>
                      <th style={{ padding: "9px 10px" }}>Pieces / Data</th>
                    </tr>
                  </thead>
                  <tbody>
                    {filteredPeers.map((peer) => (
                      <tr
                        key={peer.peerLabel}
                        style={{
                          borderBottom: "1px solid rgba(198, 204, 218, 0.06)",
                          color: "var(--text-secondary)",
                        }}
                      >
                        <td style={{ padding: "8px 10px", whiteSpace: "nowrap" }}>
                          <StatusBadge
                            label={peerStateLabel(peer.state)}
                            tone={peerStateTone(peer.state)}
                          />
                        </td>
                        <td style={{ padding: "8px 10px" }}>
                          <div
                            style={{
                              color: "var(--text-ivory)",
                              fontWeight: 500,
                            }}
                          >
                            {peer.clientName ?? peer.peerLabel}
                          </div>
                          {peer.clientName ? (
                            <div
                              style={{
                                fontSize: 11,
                                color: "var(--text-muted)",
                              }}
                            >
                              {peer.peerLabel}
                            </div>
                          ) : null}
                        </td>
                        <td
                          style={{
                            padding: "8px 10px",
                            color: "var(--text-muted)",
                          }}
                        >
                          {peer.country ?? "Unavailable"}
                        </td>
                        <td
                          style={{
                            padding: "8px 10px",
                            fontVariantNumeric: "tabular-nums",
                          }}
                        >
                          {formatTransferSpeed(peer.downloadSpeedBps)}
                        </td>
                        <td
                          style={{
                            padding: "8px 10px",
                            fontVariantNumeric: "tabular-nums",
                          }}
                        >
                          {formatTransferSpeed(peer.uploadSpeedBps)}
                        </td>
                        <td style={{ padding: "8px 10px" }}>
                          {peer.connectionType ?? "—"}
                        </td>
                        <td
                          style={{
                            padding: "8px 10px",
                            fontVariantNumeric: "tabular-nums",
                          }}
                        >
                          {peer.verifiedPieces > 0
                            ? `${peer.verifiedPieces} pieces · `
                            : ""}
                          {formatBytes(peer.downloadedBytes)} ↓ /{" "}
                          {formatBytes(peer.uploadedBytes)} ↑
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </div>

            <div
              style={{
                border: "1px solid var(--border-subtle)",
                borderRadius: 10,
                padding: 12,
                background: "rgba(18, 16, 26, 0.55)",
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
                  gap: 8,
                  flexWrap: "wrap",
                }}
              >
                <div>
                  <div
                    style={{
                      fontSize: 12,
                      fontWeight: 600,
                      color: "var(--text-ivory)",
                    }}
                  >
                    Manual Direct Peer (Test / Direct IP:Port)
                  </div>
                  <div style={{ fontSize: 11, color: "var(--text-muted)" }}>
                    Probe and record a known peer endpoint (IPv4{" "}
                    <code>ip:port</code> or IPv6 <code>[ip]:port</code>).
                    Manually added peers are listed separately from live
                    connected swarm peers.
                  </div>
                </div>
              </div>

              <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
                <input
                  type="text"
                  className="text-input"
                  value={manualPeerInput}
                  onChange={(e) => setManualPeerInput(e.target.value)}
                  placeholder="e.g. 203.0.113.10:51413 or [2001:db8::1]:51413"
                  style={{ flex: 1 }}
                  disabled={manualPeerBusy || selectedTorrentId === null}
                />
                <button
                  type="button"
                  className="btn btn-secondary"
                  disabled={
                    manualPeerBusy ||
                    selectedTorrentId === null ||
                    manualPeerInput.trim().length === 0
                  }
                  onClick={() => {
                    if (selectedTorrentId === null) return;
                    setManualPeerBusy(true);
                    setManualPeerError(null);
                    void addManualTorrentPeer(
                      selectedTorrentId,
                      manualPeerInput.trim(),
                    )
                      .then((snap) => {
                        setPeersSnapshot(snap);
                        setManualPeerInput("");
                      })
                      .catch((err) => {
                        setManualPeerError(
                          err instanceof Error ? err.message : String(err),
                        );
                      })
                      .finally(() => setManualPeerBusy(false));
                  }}
                >
                  {manualPeerBusy ? "Testing..." : "Add Peer"}
                </button>
              </div>

              {manualPeerError ? (
                <div style={{ fontSize: 12, color: "var(--gold-accent)" }}>
                  {manualPeerError}
                </div>
              ) : null}

              {(peersSnapshot?.manualPeers?.length ?? 0) > 0 ? (
                <div
                  style={{
                    display: "flex",
                    flexDirection: "column",
                    gap: 6,
                    marginTop: 2,
                  }}
                >
                  <div
                    style={{
                      fontSize: 11,
                      fontWeight: 600,
                      color: "var(--text-muted)",
                      textTransform: "uppercase",
                      letterSpacing: "0.04em",
                    }}
                  >
                    Manually Added Peers ({peersSnapshot?.manualPeers.length})
                  </div>
                  {peersSnapshot?.manualPeers.map((mp) => (
                    <div
                      key={mp.peerAddr}
                      style={{
                        display: "flex",
                        alignItems: "center",
                        justifyContent: "space-between",
                        gap: 8,
                        padding: "6px 10px",
                        borderRadius: 6,
                        border: "1px solid var(--border-subtle)",
                        fontSize: 12,
                      }}
                    >
                      <div style={{ display: "flex", gap: 10, alignItems: "center" }}>
                        <code style={{ color: "var(--text-ivory)" }}>
                          {mp.peerAddr}
                        </code>
                        <span style={{ color: "var(--text-muted)", fontSize: 11 }}>
                          {mp.probeStatus}
                        </span>
                      </div>
                      <StatusBadge
                        label={mp.connected ? "Connected" : "Not Connected"}
                        tone={mp.connected ? "purple" : "neutral"}
                      />
                    </div>
                  ))}
                </div>
              ) : null}
            </div>
          </div>
        )}

        <div
          style={{
            display: "flex",
            justifyContent: "flex-end",
            marginTop: 16,
            paddingTop: 12,
            borderTop: "1px solid var(--border-subtle)",
          }}
        >
          <button type="button" className="btn btn-secondary" onClick={onClose}>
            Close
          </button>
        </div>
      </div>
    </div>
  );

  return createPortal(modalContent, document.body);
}
