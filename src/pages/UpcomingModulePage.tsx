import type { ReactNode } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";

interface UpcomingModulePageProps {
  title: string;
  description: string;
  badgeLabel: string;
  emptyTitle: string;
  emptyDescription: string;
  icon: ReactNode;
  onNavigate: (section: NavSectionId) => void;
}

export function UpcomingModulePage({
  title,
  description,
  badgeLabel,
  emptyTitle,
  emptyDescription,
  icon,
  onNavigate,
}: UpcomingModulePageProps) {
  return (
    <section className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">{title}</h2>
          <p className="card-description">{description}</p>
        </div>
        <StatusBadge label={badgeLabel} tone="neutral" />
      </div>

      <EmptyState
        icon={icon}
        title={emptyTitle}
        description={emptyDescription}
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
    </section>
  );
}
