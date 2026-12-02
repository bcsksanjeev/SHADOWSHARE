import { useState } from "react";
import { ShadowGhostEmblem } from "../brand/ShadowGhostEmblem";
import { StatusBadge } from "../common/StatusBadge";
import type { PendingIncomingTransfer } from "../../types/transfer";
import { formatBytes, shortPeerId } from "../../utils/format";

interface IncomingTransferModalProps {
  request: PendingIncomingTransfer;
  queueCount?: number;
  error?: string | null;
  busy: boolean;
  onAccept: (transferId: string) => void;
  onReject: (transferId: string) => void;
}

export function IncomingTransferModal({
  request,
  queueCount = 1,
  error = null,
  busy,
  onAccept,
  onReject,
}: IncomingTransferModalProps) {
  const [showDetails, setShowDetails] = useState(false);

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-labelledby="incoming-transfer-modal-title"
      style={{
        position: "fixed",
        inset: 0,
        zIndex: 1010,
        backgroundColor: "rgba(6, 6, 10, 0.8)",
        backdropFilter: "blur(6px)",
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        padding: 24,
      }}
    >
      <div
        className="card"
        style={{
          width: "100%",
          maxWidth: 520,
          borderColor: "var(--gold-border)",
          background:
            "linear-gradient(160deg, rgba(24, 24, 34, 0.98) 0%, rgba(15, 15, 22, 0.99) 100%)",
          boxShadow: "0 20px 60px rgba(0, 0, 0, 0.68)",
        }}
      >
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 14,
            paddingBottom: 14,
            borderBottom: "1px solid var(--border-subtle)",
            marginBottom: 16,
          }}
        >
          <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
            <ShadowGhostEmblem size={40} />
            <div>
              <h2
                id="incoming-transfer-modal-title"
                className="card-title"
                style={{
                  fontFamily: "var(--font-serif)",
                  letterSpacing: "0.03em",
                  color: "var(--text-ivory)",
                }}
              >
                Incoming File Transfer
              </h2>
              <p className="card-description">
                Approve before saving this file to your Downloads folder.
              </p>
            </div>
          </div>

          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            {queueCount > 1 ? (
              <StatusBadge label={`1 of ${queueCount}`} tone="purple" />
            ) : null}
            <StatusBadge
              label={`Expires in ${request.remainingSeconds}s`}
              tone="gold"
            />
          </div>
        </div>

        {error ? (
          <div
            style={{
              marginBottom: 14,
              padding: "10px 12px",
              borderRadius: "var(--radius-sm)",
              border: "1px solid var(--gold-border)",
              backgroundColor: "var(--gold-wash)",
              color: "var(--gold-main)",
              fontSize: 12.5,
            }}
          >
            {error}
          </div>
        ) : null}

        <div className="info-list" style={{ marginBottom: 14 }}>
          <div className="info-row">
            <span className="info-key">File Name</span>
            <span
              className="info-value"
              style={{
                userSelect: "text",
                wordBreak: "break-all",
                textAlign: "right",
                color: "var(--gold-main)",
                fontWeight: 600,
              }}
            >
              {request.fileName}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">File Size</span>
            <span className="info-value" style={{ color: "var(--text-ivory)" }}>
              {formatBytes(request.fileSize)}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">Sending Device</span>
            <span className="info-value" style={{ color: "var(--text-ivory)" }}>
              {shortPeerId(request.peerId)}
            </span>
          </div>
        </div>

        <div style={{ marginBottom: 16 }}>
          <button
            type="button"
            className="home-link-btn"
            style={{ padding: "4px 0" }}
            onClick={() => setShowDetails((prev) => !prev)}
            aria-expanded={showDetails}
          >
            {showDetails ? "Hide technical details ▴" : "Show technical details ▾"}
          </button>

          {showDetails ? (
            <div
              className="info-list"
              style={{
                marginTop: 10,
                padding: 12,
                borderRadius: "var(--radius-sm)",
                backgroundColor: "rgba(12, 12, 18, 0.72)",
                border: "1px solid var(--border-subtle)",
              }}
            >
              <div className="info-row">
                <span className="info-key">File Type</span>
                <StatusBadge label={request.fileType} tone="purple" />
              </div>

              <div className="info-row">
                <span className="info-key">Sender Peer ID</span>
                <span
                  className="info-value"
                  style={{
                    userSelect: "text",
                    wordBreak: "break-all",
                    textAlign: "right",
                  }}
                >
                  {request.peerId}
                </span>
              </div>

              <div className="info-row">
                <span className="info-key">Save Directory</span>
                <span
                  className="info-value"
                  style={{
                    userSelect: "text",
                    wordBreak: "break-all",
                    textAlign: "right",
                  }}
                >
                  {request.destinationDir}
                </span>
              </div>

              <div className="info-row">
                <span className="info-key">Transfer ID</span>
                <span className="info-value">{request.transferId}</span>
              </div>

              <p
                style={{
                  margin: "4px 0 0",
                  fontSize: 11.5,
                  color: "var(--text-secondary)",
                }}
              >
                Verified automatically with SHA-256 before saving. Existing files
                are never overwritten, and downloaded files never auto-execute.
              </p>
            </div>
          ) : null}
        </div>

        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "flex-end",
            gap: 10,
          }}
        >
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => onReject(request.transferId)}
            disabled={busy}
          >
            {busy ? "Processing..." : "Reject"}
          </button>
          <button
            type="button"
            className="btn btn-primary"
            onClick={() => onAccept(request.transferId)}
            disabled={busy}
          >
            {busy ? "Processing..." : "Accept Transfer"}
          </button>
        </div>
      </div>
    </div>
  );
}
