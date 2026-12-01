import { ShadowGhostEmblem } from "../brand/ShadowGhostEmblem";
import { StatusBadge } from "../common/StatusBadge";
import type { PendingIncomingTransfer } from "../../types/transfer";
import { formatBytes } from "../../utils/format";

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
          maxWidth: 560,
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
                style={{ fontFamily: "var(--font-serif)", letterSpacing: "0.04em" }}
              >
                Incoming File Transfer
              </h2>
              <p className="card-description">
                Explicit receiver consent is required before streaming or writing to disk.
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

        <div className="info-list" style={{ marginBottom: 16 }}>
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
            <span className="info-value">
              {formatBytes(request.fileSize)} ({request.fileSize.toLocaleString()} bytes)
            </span>
          </div>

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
        </div>

        <p
          style={{
            margin: "0 0 16px",
            fontSize: 12,
            color: "var(--text-secondary)",
            backgroundColor: "rgba(18, 18, 26, 0.8)",
            border: "1px solid var(--border-subtle)",
            borderRadius: "var(--radius-sm)",
            padding: "8px 10px",
          }}
        >
          Integrity is verified via SHA-256 over the Noise-encrypted Yamux stream.
          Existing files are never overwritten, and received files are never executed automatically.
        </p>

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
