import { useState } from "react";
import { ShadowGhostEmblem } from "../brand/ShadowGhostEmblem";
import { StatusBadge } from "../common/StatusBadge";
import type { PendingConnectionRequest } from "../../types/network";
import { shortPeerId } from "../../utils/format";

interface ConnectionApprovalModalProps {
  request: PendingConnectionRequest;
  busy: boolean;
  onAccept: (requestId: string) => void;
  onReject: (requestId: string) => void;
}

export function ConnectionApprovalModal({
  request,
  busy,
  onAccept,
  onReject,
}: ConnectionApprovalModalProps) {
  const [showDetails, setShowDetails] = useState(false);

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-labelledby="approval-modal-title"
      style={{
        position: "fixed",
        inset: 0,
        zIndex: 1000,
        backgroundColor: "rgba(6, 6, 10, 0.78)",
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
          maxWidth: 490,
          borderColor: "var(--gold-border)",
          background:
            "linear-gradient(160deg, rgba(24, 24, 34, 0.98) 0%, rgba(15, 15, 22, 0.99) 100%)",
          boxShadow: "0 20px 60px rgba(0, 0, 0, 0.65)",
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
                id="approval-modal-title"
                className="card-title"
                style={{
                  fontFamily: "var(--font-serif)",
                  letterSpacing: "0.03em",
                  color: "var(--text-ivory)",
                }}
              >
                Incoming Connection Request
              </h2>
              <p className="card-description">
                A device wants to connect privately with you to share files.
              </p>
            </div>
          </div>

          <StatusBadge
            label={`Expires in ${request.remainingSeconds}s`}
            tone="gold"
          />
        </div>

        <div className="info-list" style={{ marginBottom: 14 }}>
          <div className="info-row">
            <span className="info-key">Device</span>
            <span
              className="info-value"
              style={{ color: "var(--text-ivory)", fontWeight: 600 }}
            >
              {shortPeerId(request.peerId)}
            </span>
          </div>

          <div className="info-row">
            <span className="info-key">Connection</span>
            <StatusBadge label="Encrypted Direct Link" tone="purple" />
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
                <span className="info-key">Authentication</span>
                <StatusBadge
                  label={request.authenticationStatus}
                  tone="purple"
                />
              </div>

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
                  {request.peerId}
                </span>
              </div>

              <div className="info-row">
                <span className="info-key">Remote Multiaddress</span>
                <span
                  className="info-value"
                  style={{
                    userSelect: "text",
                    wordBreak: "break-all",
                    textAlign: "right",
                  }}
                >
                  {request.remoteAddress}
                </span>
              </div>

              <div className="info-row">
                <span className="info-key">Connection ID</span>
                <span className="info-value">{request.connectionId}</span>
              </div>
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
            onClick={() => onReject(request.requestId)}
            disabled={busy}
          >
            {busy ? "Processing..." : "Reject"}
          </button>
          <button
            type="button"
            className="btn btn-primary"
            onClick={() => onAccept(request.requestId)}
            disabled={busy}
          >
            {busy ? "Processing..." : "Accept Connection"}
          </button>
        </div>
      </div>
    </div>
  );
}
