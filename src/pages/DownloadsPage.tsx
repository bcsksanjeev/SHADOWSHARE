import { EmptyState } from "../components/common/EmptyState";
import { DownloadsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";

interface DownloadsPageProps {
  onNavigate: (section: NavSectionId) => void;
}

export function DownloadsPage({ onNavigate }: DownloadsPageProps) {
  return (
    <section className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">Incoming &amp; Completed Downloads</h2>
          <p className="card-description">
            Track active incoming streams, integrity checks, and destination
            folders.
          </p>
        </div>
        <StatusBadge label="0 Active" tone="neutral" />
      </div>

      <EmptyState
        icon={<DownloadsIcon />}
        title="No downloads yet"
        description="Incoming peer-to-peer transfers and local download history will appear here once storage and networking are initialized."
        action={
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => onNavigate("settings")}
          >
            Review Storage Settings
          </button>
        }
      />
    </section>
  );
}
