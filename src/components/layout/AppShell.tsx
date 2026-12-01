import type { ReactNode } from "react";
import { Sidebar } from "./Sidebar";
import { TopBar } from "./TopBar";
import { NAV_ITEMS } from "../../data/navigation";
import type { NavSectionId } from "../../types/navigation";
import type { NetworkNodeStatus } from "../../types/network";

interface AppShellProps {
  activeSection: NavSectionId;
  onSelectSection: (section: NavSectionId) => void;
  appVersion: string;
  nodeStatus: NetworkNodeStatus | null;
  children: ReactNode;
}

export function AppShell({
  activeSection,
  onSelectSection,
  appVersion,
  nodeStatus,
  children,
}: AppShellProps) {
  const currentItem =
    NAV_ITEMS.find((item) => item.id === activeSection) ?? NAV_ITEMS[0];

  return (
    <div className="app-shell">
      <Sidebar
        activeSection={activeSection}
        onSelectSection={onSelectSection}
        nodeStatus={nodeStatus}
      />
      <div className="main-column">
        <TopBar
          currentItem={currentItem}
          appVersion={appVersion}
          nodeStatus={nodeStatus}
        />
        <main className="content-area">
          <div className="content-container">{children}</div>
        </main>
      </div>
    </div>
  );
}
