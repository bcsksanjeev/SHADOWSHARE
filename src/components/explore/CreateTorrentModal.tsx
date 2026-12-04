import { useCallback, useEffect, useState } from "react";
import { createPortal } from "react-dom";
import { StatusBadge } from "../common/StatusBadge";
import {
  createTorrentPackage,
  inspectCreateTorrentSource,
  pickCreateTorrentSourceNative,
  pickSaveTorrentPathNative,
  saveCreatedTorrentFile,
  startSeedingCreatedTorrent,
} from "../../services/torrentService";
import type {
  CreatedTorrentInfo,
  CreateTorrentSourcePreview,
} from "../../types/torrent";
import { formatBytes } from "../../utils/format";

interface CreateTorrentModalProps {
  open: boolean;
  onClose: () => void;
  onSharedStarted: () => Promise<void> | void;
  onNavigateDownloads: () => void;
}

const PIECE_SIZE_OPTIONS: Array<{ label: string; value: number }> = [
  { label: "16 KB (Best for tiny files)", value: 16 * 1024 },
  { label: "64 KB (Small bundles)", value: 64 * 1024 },
  { label: "256 KB (Standard)", value: 256 * 1024 },
  { label: "512 KB (Medium archives)", value: 512 * 1024 },
  { label: "1 MB (Large files)", value: 1024 * 1024 },
  { label: "2 MB (Very large archives)", value: 2 * 1024 * 1024 },
  { label: "4 MB (Multi-GB media)", value: 4 * 1024 * 1024 },
];

const PUBLIC_TRACKER_PRESETS = [
  "udp://tracker.opentrackr.org:1337/announce",
  "udp://open.stealth.si:80/announce",
  "udp://tracker.torrent.eu.org:451/announce",
  "https://tracker.tamersunion.org:443/announce",
];

function isValidTrackerScheme(raw: string): boolean {
  const lower = raw.trim().toLowerCase();
  return (
    lower.startsWith("http://") ||
    lower.startsWith("https://") ||
    lower.startsWith("udp://") ||
    lower.startsWith("ws://") ||
    lower.startsWith("wss://")
  );
}

export function CreateTorrentModal({
  open,
  onClose,
  onSharedStarted,
  onNavigateDownloads,
}: CreateTorrentModalProps) {
  const [step, setStep] = useState<1 | 2 | 3 | 4 | 5>(1);
  const [sourcePreview, setSourcePreview] =
    useState<CreateTorrentSourcePreview | null>(null);
  const [customName, setCustomName] = useState("");
  const [pieceLengthBytes, setPieceLengthBytes] = useState<string>("auto");
  const [includePublicPresets, setIncludePublicPresets] = useState(true);
  const [trackersList, setTrackersList] = useState<string[]>([
    ...PUBLIC_TRACKER_PRESETS,
  ]);
  const [newTrackerInput, setNewTrackerInput] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [created, setCreated] = useState<CreatedTorrentInfo | null>(null);
  const [copiedMagnet, setCopiedMagnet] = useState(false);
  const [savedPath, setSavedPath] = useState<string | null>(null);
  const [sharingStarted, setSharingStarted] = useState(false);

  const resetAndClose = useCallback(() => {
    setStep(1);
    setSourcePreview(null);
    setCustomName("");
    setPieceLengthBytes("auto");
    setIncludePublicPresets(true);
    setTrackersList([...PUBLIC_TRACKER_PRESETS]);
    setNewTrackerInput("");
    setBusy(false);
    setError(null);
    setCreated(null);
    setCopiedMagnet(false);
    setSavedPath(null);
    setSharingStarted(false);
    onClose();
  }, [onClose]);

  useEffect(() => {
    if (!open) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape" && !busy) {
        resetAndClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, busy, resetAndClose]);

  if (!open) return null;

  const handlePickSource = async (isDirectory: boolean) => {
    setError(null);
    setBusy(true);
    try {
      const selected = await pickCreateTorrentSourceNative(isDirectory);
      if (!selected) return;
      const preview = await inspectCreateTorrentSource(selected);
      setSourcePreview(preview);
      setCustomName(preview.name);
      setPieceLengthBytes("auto");
      setStep(2);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleTogglePresets = (enabled: boolean) => {
    setIncludePublicPresets(enabled);
    setError(null);
    if (enabled) {
      setTrackersList((prev) => {
        const next = [...prev];
        for (const preset of PUBLIC_TRACKER_PRESETS) {
          if (!next.includes(preset)) next.push(preset);
        }
        return next;
      });
    } else {
      setTrackersList((prev) =>
        prev.filter((item) => !PUBLIC_TRACKER_PRESETS.includes(item)),
      );
    }
  };

  const handleAddTracker = () => {
    const trimmed = newTrackerInput.trim();
    if (!trimmed) return;
    if (!isValidTrackerScheme(trimmed)) {
      setError(
        "Tracker URL must start with http://, https://, udp://, ws://, or wss://.",
      );
      return;
    }
    setError(null);
    setTrackersList((prev) =>
      prev.includes(trimmed) ? prev : [...prev, trimmed],
    );
    setNewTrackerInput("");
  };

  const handleEditTracker = (index: number, value: string) => {
    setTrackersList((prev) => prev.map((t, i) => (i === index ? value : t)));
  };

  const handleRemoveTracker = (index: number) => {
    setTrackersList((prev) => prev.filter((_, i) => i !== index));
  };

  const handleGenerate = async () => {
    if (!sourcePreview) return;
    const trackers = trackersList.map((s) => s.trim()).filter(Boolean);
    for (const tr of trackers) {
      if (!isValidTrackerScheme(tr)) {
        setError(
          `Invalid tracker URL "${tr}". Use http://, https://, udp://, ws://, or wss://.`,
        );
        return;
      }
    }
    setError(null);
    setBusy(true);
    setStep(4);
    try {
      const parsedPieceLen =
        pieceLengthBytes === "auto" ? null : Number(pieceLengthBytes);
      const result = await createTorrentPackage({
        sourcePath: sourcePreview.sourcePath,
        customName: customName.trim() || null,
        pieceLengthBytes: parsedPieceLen,
        trackers,
      });
      setCreated(result);
      setStep(5);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      setStep(3);
    } finally {
      setBusy(false);
    }
  };

  const handleSaveTorrentFile = async () => {
    if (!created) return;
    setError(null);
    setBusy(true);
    try {
      const dest = await pickSaveTorrentPathNative(created.name);
      if (!dest) return;
      const finalPath = await saveCreatedTorrentFile(created.infoHash, dest);
      setSavedPath(finalPath);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleCopyMagnet = async () => {
    if (!created) return;
    try {
      await navigator.clipboard.writeText(created.magnetUri);
      setCopiedMagnet(true);
      setTimeout(() => setCopiedMagnet(false), 2000);
    } catch {
      setError("Failed to copy magnet link to clipboard.");
    }
  };

  const handleStartSharing = async () => {
    if (!created) return;
    setError(null);
    setBusy(true);
    try {
      await startSeedingCreatedTorrent(created.infoHash);
      await onSharedStarted();
      setSharingStarted(true);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const stepLabel =
    step === 1
      ? "Select a file or folder"
      : step === 2
        ? "Review selected content"
        : step === 3
          ? "Configure sharing options"
          : step === 4
            ? "Generating torrent package"
            : "Share magnet link & .torrent";

  const modalContent = (
    <div
      className="modal-backdrop"
      role="dialog"
      aria-modal="true"
      aria-labelledby="create-torrent-title"
      onClick={(e) => {
        if (e.target === e.currentTarget && !busy) {
          resetAndClose();
        }
      }}
    >
      <div className="modal-card">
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
            <h3 id="create-torrent-title" className="modal-title">
              Create &amp; Share Torrent
            </h3>
            <p className="modal-body" style={{ marginTop: 2 }}>
              Step {step} of 5 — {stepLabel}
            </p>
          </div>
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <StatusBadge label="Global P2P" tone="purple" />
            <button
              type="button"
              className="btn btn-secondary"
              style={{ padding: "5px 9px", fontSize: 12 }}
              disabled={busy}
              aria-label="Close modal"
              onClick={resetAndClose}
            >
              ✕
            </button>
          </div>
        </div>

        {error ? (
          <div
            style={{
              marginBottom: 14,
              padding: "10px 12px",
              borderRadius: "var(--radius-sm)",
              border: "1px solid var(--gold-border)",
              background: "rgba(212, 168, 83, 0.08)",
              color: "var(--gold-main)",
              fontSize: 12.5,
            }}
          >
            {error}
          </div>
        ) : null}

        {step === 1 ? (
          <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
            <p className="modal-body">
              Choose a file or an entire folder from your device to package for
              worldwide peer-to-peer sharing. Nothing is shared until you
              explicitly choose Start Sharing.
            </p>
            <div className="info-grid">
              <button
                type="button"
                className="home-action-tile"
                disabled={busy}
                onClick={() => void handlePickSource(false)}
              >
                <div className="home-action-head">
                  <span className="home-action-tag">Single File</span>
                </div>
                <div>
                  <div className="home-action-title">Select File</div>
                  <div className="home-action-desc">
                    Package one file and generate a magnet link and .torrent.
                  </div>
                </div>
              </button>

              <button
                type="button"
                className="home-action-tile"
                disabled={busy}
                onClick={() => void handlePickSource(true)}
              >
                <div className="home-action-head">
                  <span className="home-action-tag">Folder</span>
                </div>
                <div>
                  <div className="home-action-title">Select Folder</div>
                  <div className="home-action-desc">
                    Package an entire folder and preserve its structure.
                  </div>
                </div>
              </button>
            </div>
          </div>
        ) : null}

        {step === 2 && sourcePreview ? (
          <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
            <div
              style={{
                padding: "12px 14px",
                borderRadius: "var(--radius-sm)",
                background: "rgba(18, 17, 24, 0.72)",
                border: "1px solid var(--purple-border)",
                display: "flex",
                flexDirection: "column",
                gap: 8,
                fontSize: 12.5,
              }}
            >
              <div style={{ fontWeight: 600, color: "var(--text-ivory)" }}>
                {sourcePreview.name}
              </div>
              <div className="dl-details-grid">
                <div className="dl-detail-metric">
                  <div className="dl-detail-label">Source Type</div>
                  <div className="dl-detail-value">
                    {sourcePreview.isDirectory ? "Folder" : "Single File"}
                  </div>
                </div>
                <div className="dl-detail-metric">
                  <div className="dl-detail-label">Files</div>
                  <div className="dl-detail-value">
                    {sourcePreview.fileCount}{" "}
                    {sourcePreview.fileCount === 1 ? "file" : "files"}
                  </div>
                </div>
                <div className="dl-detail-metric">
                  <div className="dl-detail-label">Total Size</div>
                  <div className="dl-detail-value">
                    {formatBytes(sourcePreview.totalSizeBytes)}
                  </div>
                </div>
              </div>
              <div
                style={{
                  fontSize: 11.5,
                  color: "var(--text-muted)",
                  wordBreak: "break-all",
                }}
              >
                Path: {sourcePreview.sourcePath}
              </div>
            </div>

            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                gap: 10,
              }}
            >
              <button
                type="button"
                className="btn btn-secondary"
                disabled={busy}
                onClick={() => setStep(1)}
              >
                ← Change Selection
              </button>
              <button
                type="button"
                className="btn btn-primary"
                disabled={busy}
                onClick={() => setStep(3)}
              >
                Configure Options →
              </button>
            </div>
          </div>
        ) : null}

        {step === 3 && sourcePreview ? (
          <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
            <div>
              <label
                htmlFor="create-torrent-name"
                className="info-key"
                style={{ display: "block", marginBottom: 6 }}
              >
                Display Name
              </label>
              <input
                id="create-torrent-name"
                type="text"
                className="form-input"
                value={customName}
                onChange={(e) => setCustomName(e.target.value)}
                placeholder={sourcePreview.name}
              />
            </div>

            <div>
              <label
                htmlFor="create-torrent-piece-size"
                className="info-key"
                style={{ display: "block", marginBottom: 6 }}
              >
                Piece Size
              </label>
              <select
                id="create-torrent-piece-size"
                className="form-input"
                value={pieceLengthBytes}
                onChange={(e) => setPieceLengthBytes(e.target.value)}
              >
                <option value="auto">
                  Auto Recommended (
                  {formatBytes(sourcePreview.recommendedPieceLengthBytes)})
                </option>
                {PIECE_SIZE_OPTIONS.map((opt) => (
                  <option key={opt.value} value={String(opt.value)}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>

            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              <div
                style={{
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "space-between",
                  gap: 10,
                  flexWrap: "wrap",
                }}
              >
                <span className="info-key">Trackers (Optional · DHT always active)</span>
                <label
                  style={{
                    display: "inline-flex",
                    alignItems: "center",
                    gap: 6,
                    fontSize: 12,
                    color: "var(--text-ivory)",
                    cursor: "pointer",
                  }}
                >
                  <input
                    type="checkbox"
                    checked={includePublicPresets}
                    onChange={(e) => handleTogglePresets(e.target.checked)}
                  />
                  Include Public Tracker Presets
                </label>
              </div>

              <div style={{ display: "flex", gap: 8 }}>
                <input
                  id="create-torrent-trackers"
                  type="text"
                  className="form-input"
                  value={newTrackerInput}
                  onChange={(e) => setNewTrackerInput(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") {
                      e.preventDefault();
                      handleAddTracker();
                    }
                  }}
                  placeholder="udp://tracker.opentrackr.org:1337/announce"
                />
                <button
                  type="button"
                  className="btn btn-secondary"
                  style={{ flexShrink: 0 }}
                  onClick={handleAddTracker}
                >
                  Add
                </button>
              </div>

              {trackersList.length > 0 ? (
                <div
                  style={{
                    display: "flex",
                    flexDirection: "column",
                    gap: 6,
                    maxHeight: 150,
                    overflowY: "auto",
                  }}
                >
                  {trackersList.map((tracker, index) => (
                    <div
                      key={`${index}-${tracker.slice(0, 16)}`}
                      style={{ display: "flex", gap: 6, alignItems: "center" }}
                    >
                      <input
                        type="text"
                        className="form-input"
                        style={{ fontSize: 11.5, padding: "6px 8px" }}
                        value={tracker}
                        onChange={(e) =>
                          handleEditTracker(index, e.target.value)
                        }
                      />
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "5px 9px", fontSize: 11.5 }}
                        aria-label={`Remove tracker ${index + 1}`}
                        onClick={() => handleRemoveTracker(index)}
                      >
                        Remove
                      </button>
                    </div>
                  ))}
                </div>
              ) : (
                <div style={{ fontSize: 11.5, color: "var(--text-muted)" }}>
                  No trackers configured (DHT-only torrent). Enable Public
                  Tracker Presets if sharing with clients that have DHT
                  disabled.
                </div>
              )}
            </div>

            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                gap: 10,
                marginTop: 4,
              }}
            >
              <button
                type="button"
                className="btn btn-secondary"
                disabled={busy}
                onClick={() => setStep(2)}
              >
                ← Back
              </button>
              <button
                type="button"
                className="btn btn-primary"
                disabled={busy}
                onClick={() => void handleGenerate()}
              >
                Generate Torrent
              </button>
            </div>
          </div>
        ) : null}

        {step === 4 && sourcePreview ? (
          <div
            style={{
              padding: "24px 14px",
              display: "flex",
              flexDirection: "column",
              alignItems: "center",
              gap: 12,
              textAlign: "center",
            }}
          >
            <StatusBadge label="Hashing Pieces" tone="purple" />
            <div style={{ fontSize: 14, fontWeight: 600, color: "var(--text-ivory)" }}>
              Creating torrent for {customName.trim() || sourcePreview.name}
            </div>
            <p className="modal-body">
              Computing SHA-1 piece hashes for {sourcePreview.fileCount}{" "}
              {sourcePreview.fileCount === 1 ? "file" : "files"} (
              {formatBytes(sourcePreview.totalSizeBytes)})...
            </p>
            <div className="home-progress-track" style={{ width: "100%", maxWidth: 340 }}>
              <div
                className="home-progress-fill"
                style={{ width: "65%", transition: "width 400ms ease" }}
              />
            </div>
          </div>
        ) : null}

        {step === 5 && created ? (
          <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
            <div
              style={{
                padding: "10px 12px",
                borderRadius: "var(--radius-sm)",
                background: "rgba(18, 17, 24, 0.72)",
                border: "1px solid var(--purple-border)",
                display: "flex",
                flexDirection: "column",
                gap: 4,
                fontSize: 12.5,
              }}
            >
              <div style={{ fontWeight: 600, color: "var(--text-ivory)" }}>
                {created.name}
              </div>
              <div style={{ color: "var(--text-secondary)" }}>
                {created.fileCount}{" "}
                {created.fileCount === 1 ? "file" : "files"} ·{" "}
                {formatBytes(created.totalSizeBytes)} · Piece size:{" "}
                {formatBytes(created.pieceLengthBytes)}
              </div>
              <div
                style={{
                  fontSize: 11.5,
                  color: "var(--text-muted)",
                  wordBreak: "break-all",
                }}
              >
                Info Hash: {created.infoHash}
              </div>
            </div>

            <div>
              <div className="info-key" style={{ marginBottom: 6 }}>
                Magnet Link
              </div>
              <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
                <input
                  type="text"
                  readOnly
                  className="form-input"
                  value={created.magnetUri}
                  style={{ fontSize: 11.5 }}
                />
                <button
                  type="button"
                  className="btn btn-secondary"
                  style={{ flexShrink: 0 }}
                  onClick={() => void handleCopyMagnet()}
                >
                  {copiedMagnet ? "Copied ✓" : "Copy Magnet Link"}
                </button>
              </div>
            </div>

            <div style={{ display: "flex", flexWrap: "wrap", gap: 10 }}>
              <button
                type="button"
                className="btn btn-secondary"
                disabled={busy}
                onClick={() => void handleSaveTorrentFile()}
              >
                {savedPath ? "Download .torrent Again" : "Download .torrent"}
              </button>

              {!sharingStarted ? (
                <button
                  type="button"
                  className="btn btn-primary"
                  disabled={busy}
                  onClick={() => void handleStartSharing()}
                >
                  {busy ? "Starting..." : "Start Sharing"}
                </button>
              ) : (
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => {
                    resetAndClose();
                    onNavigateDownloads();
                  }}
                >
                  View in Downloads →
                </button>
              )}
            </div>

            {savedPath ? (
              <div style={{ fontSize: 12, color: "var(--purple-soft)" }}>
                Saved .torrent file to: {savedPath}
              </div>
            ) : null}

            {sharingStarted ? (
              <div style={{ fontSize: 12, color: "var(--gold-main)" }}>
                Sharing enabled with your consent. Your device is now live in
                the swarm and will upload pieces when peers connect.
              </div>
            ) : (
              <div style={{ fontSize: 11.5, color: "var(--text-muted)" }}>
                Seeding is off by default. Click Start Sharing if you want to
                begin uploading pieces to peers.
              </div>
            )}
          </div>
        ) : null}

        <div
          style={{
            display: "flex",
            justifyContent: "flex-end",
            marginTop: 18,
            paddingTop: 12,
            borderTop: "1px solid var(--border-subtle)",
          }}
        >
          <button
            type="button"
            className="btn btn-secondary"
            disabled={busy}
            onClick={resetAndClose}
          >
            {sharingStarted ? "Done" : "Close"}
          </button>
        </div>
      </div>
    </div>
  );

  return createPortal(modalContent, document.body);
}
