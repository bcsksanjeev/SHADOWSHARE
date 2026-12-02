import { useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { MessagesIcon, SearchIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";

interface MessagesPageProps {
  onNavigate: (section: NavSectionId) => void;
}

type MessageTab = "conversations" | "requests";

export function MessagesPage({ onNavigate }: MessagesPageProps) {
  const [activeTab, setActiveTab] = useState<MessageTab>("conversations");
  const [searchQuery, setSearchQuery] = useState("");

  return (
    <div className="two-col-grid" style={{ gridTemplateColumns: "320px minmax(0, 1fr)" }}>
      {/* Left: Contact Search & Requests / Conversations */}
      <section className="card" style={{ display: "flex", flexDirection: "column", gap: 14 }}>
        <div className="card-header" style={{ marginBottom: 0 }}>
          <div>
            <h2 className="card-title">Direct Messages</h2>
            <p className="card-description">Permission-based private chats.</p>
          </div>
          <StatusBadge label="Upcoming" tone="neutral" />
        </div>

        <div className="topbar-search-input-box" style={{ width: "100%" }}>
          <SearchIcon aria-hidden="true" />
          <input
            type="search"
            className="topbar-search-input"
            aria-label="Search contacts"
            placeholder="Search contacts..."
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
            disabled
          />
        </div>

        <div style={{ display: "flex", gap: 6 }}>
          <button
            type="button"
            className={
              activeTab === "conversations" ? "btn btn-primary" : "btn btn-secondary"
            }
            style={{ flex: 1, padding: "7px 10px", fontSize: 12 }}
            onClick={() => setActiveTab("conversations")}
          >
            Conversations (0)
          </button>
          <button
            type="button"
            className={
              activeTab === "requests" ? "btn btn-primary" : "btn btn-secondary"
            }
            style={{ flex: 1, padding: "7px 10px", fontSize: 12 }}
            onClick={() => setActiveTab("requests")}
          >
            Requests (0)
          </button>
        </div>

        <div
          style={{
            padding: "18px 12px",
            borderRadius: "var(--radius-sm)",
            border: "1px dashed var(--border-default)",
            textAlign: "center",
            fontSize: 12,
            color: "var(--text-secondary)",
          }}
        >
          {activeTab === "conversations"
            ? "No accepted conversations yet. Unsolicited DMs are blocked by default."
            : "No pending message requests. Incoming requests will require Accept or Reject."}
        </div>
      </section>

      {/* Right: Message Workspace & Privacy Controls */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Encrypted 1:1 Messaging</h2>
            <p className="card-description">
              Direct conversations, file attachments, magnet sharing, and safety
              controls.
            </p>
          </div>
          <StatusBadge label="Backend Pending" tone="neutral" />
        </div>

        <EmptyState
          icon={<MessagesIcon />}
          title="Direct messaging backend is not yet enabled"
          description="SHADOWSHARE will never allow unrestricted unsolicited DMs. Once the peer messaging protocol is implemented, you will be able to accept/reject requests, share files and magnet links inline, and block or report contacts."
          action={
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => onNavigate("explore")}
            >
              Share Files Directly Instead
            </button>
          }
        />

        <div
          className="info-list"
          style={{
            marginTop: 18,
            paddingTop: 14,
            borderTop: "1px solid var(--border-subtle)",
          }}
        >
          <div className="info-row">
            <span className="info-key">Incoming DM Requests</span>
            <StatusBadge label="Accept / Reject Consent" tone="purple" />
          </div>
          <div className="info-row">
            <span className="info-key">Attachments &amp; Magnet Links</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
          <div className="info-row">
            <span className="info-key">Block &amp; Report Controls</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
        </div>
      </section>
    </div>
  );
}
