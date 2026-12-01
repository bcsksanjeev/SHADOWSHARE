import { EmptyState } from "../components/common/EmptyState";
import { SendIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";

interface SendFilesPageProps {
  onNavigate: (section: NavSectionId) => void;
}

export function SendFilesPage({ onNavigate }: SendFilesPageProps) {
  return (
    <section className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">Outbound File Queue</h2>
          <p className="card-description">
            Select large files or directories to share directly with trusted
            peers without uploading to a central server.
          </p>
        </div>
        <StatusBadge label="Engine Offline" tone="neutral" />
      </div>

      <EmptyState
        icon={<SendIcon />}
        title="File sending is not active yet"
        description="Stage 1 establishes the desktop shell. File chunking, cryptographic verification, and direct libp2p streaming will be wired in an upcoming stage."
        action={
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => onNavigate("dashboard")}
          >
            Return to Dashboard
          </button>
        }
      />
    </section>
  );
}
