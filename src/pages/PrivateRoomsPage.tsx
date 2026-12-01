import { EmptyState } from "../components/common/EmptyState";
import { RoomsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";

interface PrivateRoomsPageProps {
  onNavigate: (section: NavSectionId) => void;
}

export function PrivateRoomsPage({ onNavigate }: PrivateRoomsPageProps) {
  return (
    <section className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">Private Rooms</h2>
          <p className="card-description">
            Create or join invite-only encrypted spaces for recurring
            collaborations.
          </p>
        </div>
        <StatusBadge label="0 Rooms" tone="neutral" />
      </div>

      <EmptyState
        icon={<RoomsIcon />}
        title="No private rooms created"
        description="Private rooms will allow trusted peers to exchange files using shared room keys without relying on any central file-storage server."
        action={
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => onNavigate("dashboard")}
          >
            Back to Dashboard
          </button>
        }
      />
    </section>
  );
}
