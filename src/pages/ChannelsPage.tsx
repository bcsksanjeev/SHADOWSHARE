import { EmptyState } from "../components/common/EmptyState";
import { ChannelsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";

interface ChannelsPageProps {
  onNavigate: (section: NavSectionId) => void;
}

export function ChannelsPage({ onNavigate }: ChannelsPageProps) {
  return (
    <div className="two-col-grid" style={{ gridTemplateColumns: "320px minmax(0, 1fr)" }}>
      {/* Left: Subscribed & Managed Channels */}
      <section className="card" style={{ display: "flex", flexDirection: "column", gap: 14 }}>
        <div className="card-header" style={{ marginBottom: 0 }}>
          <div>
            <h2 className="card-title">Community Channels</h2>
            <p className="card-description">Broadcast feeds &amp; releases.</p>
          </div>
          <StatusBadge label="0 Joined" tone="neutral" />
        </div>

        <button
          type="button"
          className="btn btn-primary"
          style={{ width: "100%", opacity: 0.65, cursor: "not-allowed" }}
          disabled
          title="Channel creation will activate once the channel backend is implemented"
        >
          Create Channel (Upcoming)
        </button>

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
          No channels created or subscribed yet.
        </div>
      </section>

      {/* Right: Channel Feed & Admin Architecture */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Channel Feed &amp; Administration</h2>
            <p className="card-description">
              Channel profiles, invite links, announcements, file &amp; torrent
              posts, subscribers, and optional discussions.
            </p>
          </div>
          <StatusBadge label="Backend Pending" tone="neutral" />
        </div>

        <EmptyState
          icon={<ChannelsIcon />}
          title="Community channels are not yet enabled"
          description="Follow invite-link channels for announcements, verified file releases, and magnet/torrent shares, with administrator permissions and optional subscriber discussions once the channel engine is implemented."
          action={
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => onNavigate("home")}
            >
              Back to Home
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
            <span className="info-key">Invite-Link Sharing &amp; Profiles</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
          <div className="info-row">
            <span className="info-key">File &amp; Magnet / Torrent Posts</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
          <div className="info-row">
            <span className="info-key">Subscribers, Admins &amp; Discussions</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
        </div>
      </section>
    </div>
  );
}
