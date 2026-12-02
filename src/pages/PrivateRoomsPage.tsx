import { EmptyState } from "../components/common/EmptyState";
import { RoomsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";

interface PrivateRoomsPageProps {
  onNavigate: (section: NavSectionId) => void;
}

export function PrivateRoomsPage({ onNavigate }: PrivateRoomsPageProps) {
  return (
    <div className="two-col-grid" style={{ gridTemplateColumns: "320px minmax(0, 1fr)" }}>
      {/* Left: Rooms & Invitations */}
      <section className="card" style={{ display: "flex", flexDirection: "column", gap: 14 }}>
        <div className="card-header" style={{ marginBottom: 0 }}>
          <div>
            <h2 className="card-title">Private Rooms</h2>
            <p className="card-description">Invite-only group spaces.</p>
          </div>
          <StatusBadge label="0 Rooms" tone="neutral" />
        </div>

        <button
          type="button"
          className="btn btn-primary"
          style={{ width: "100%", opacity: 0.65, cursor: "not-allowed" }}
          disabled
          title="Room creation will activate once the group room backend is implemented"
        >
          Create Room (Upcoming)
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
          No rooms or pending room invitations yet.
        </div>
      </section>

      {/* Right: Room Capabilities */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Group Collaboration &amp; Permissions</h2>
            <p className="card-description">
              Private member lists, group messaging, shared files, and
              owner/moderator controls.
            </p>
          </div>
          <StatusBadge label="Backend Pending" tone="neutral" />
        </div>

        <EmptyState
          icon={<RoomsIcon />}
          title="Private rooms are not yet enabled"
          description="Create invite-only spaces for trusted groups without central file storage. Owner and moderator controls, member invitations, and group file sharing will activate once the room backend is built."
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
            <span className="info-key">Invite &amp; Member Management</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
          <div className="info-row">
            <span className="info-key">Owner &amp; Moderator Controls</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
          <div className="info-row">
            <span className="info-key">Group Messages &amp; File Sharing</span>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>
        </div>
      </section>
    </div>
  );
}
