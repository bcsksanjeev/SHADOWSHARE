import type { ReactNode } from "react";
import { NetworkActivityBar, type GlobalNetworkMetrics } from "./NetworkActivityBar";
import { Sidebar } from "./Sidebar";
import { TopBar } from "./TopBar";
import { NAV_ITEMS } from "../../data/navigation";
import type { PublicIdentityInfo } from "../../types/identity";
import type { NavSectionId } from "../../types/navigation";
import type { NetworkNodeStatus } from "../../types/network";
import type { TransfersSnapshot } from "../../types/transfer";

interface AppShellProps {
  activeSection: NavSectionId;
  onSelectSection: (section: NavSectionId) => void;
  identityInfo: PublicIdentityInfo | null;
  nodeStatus: NetworkNodeStatus | null;
  transfersState: TransfersSnapshot | null;
  unreadMessagesCount?: number;
  globalMetrics?: GlobalNetworkMetrics | null;
  children: ReactNode;
}

export function AppShell({
  activeSection,
  onSelectSection,
  identityInfo,
  nodeStatus,
  transfersState,
  unreadMessagesCount = 0,
  globalMetrics = null,
  children,
}: AppShellProps) {
  const currentItem =
    NAV_ITEMS.find((item) => item.id === activeSection) ?? NAV_ITEMS[0];

  return (
    <div className="app-frame">
      <div className="app-shell">
        <Sidebar
          activeSection={activeSection}
          onSelectSection={onSelectSection}
          nodeStatus={nodeStatus}
          unreadMessagesCount={unreadMessagesCount}
        />
        <div className="main-column">
          <TopBar
            currentItem={currentItem}
            identityInfo={identityInfo}
            nodeStatus={nodeStatus}
            transfersState={transfersState}
            onSelectSection={onSelectSection}
          />
          <main className="content-area">
            <div className="content-container">{children}</div>
          </main>
        </div>
      </div>

      <NetworkActivityBar
        nodeStatus={nodeStatus}
        globalMetrics={globalMetrics}
      />
    </div>
  );
}
