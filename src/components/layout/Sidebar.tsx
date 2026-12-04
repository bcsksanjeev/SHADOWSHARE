import type { ReactNode } from "react";
import { ShadowGhostEmblem } from "../brand/ShadowGhostEmblem";
import {
  ChannelsIcon,
  DownloadsIcon,
  ExploreIcon,
  HomeIcon,
  MessagesIcon,
  RoomsIcon,
  SettingsIcon,
} from "../common/Icons";
import { StatusBadge } from "../common/StatusBadge";
import { PRIMARY_NAV_ITEMS } from "../../data/navigation";
import type { NavSectionId } from "../../types/navigation";
import type { NetworkNodeStatus } from "../../types/network";
import { translateOverallNetworkStatus } from "../../utils/networkLabels";

interface SidebarProps {
  activeSection: NavSectionId;
  onSelectSection: (section: NavSectionId) => void;
  nodeStatus: NetworkNodeStatus | null;
  unreadMessagesCount?: number;
}

const SECTION_ICONS: Record<NavSectionId, ReactNode> = {
  home: <HomeIcon />,
  explore: <ExploreIcon />,
  downloads: <DownloadsIcon />,
  messages: <MessagesIcon />,
  rooms: <RoomsIcon />,
  channels: <ChannelsIcon />,
  settings: <SettingsIcon />,
  diagnostics: <SettingsIcon />,
};

export function Sidebar({
  activeSection,
  onSelectSection,
  nodeStatus,
  unreadMessagesCount = 0,
}: SidebarProps) {
  const overallStatus = translateOverallNetworkStatus(nodeStatus);
  const settingsActive =
    activeSection === "settings" || activeSection === "diagnostics";

  return (
    <aside className="sidebar" aria-label="Primary navigation">
      <div className="sidebar-brand">
        <ShadowGhostEmblem size={38} />
        <div className="sidebar-brand-text">
          <span className="sidebar-title">SHADOWSHARE</span>
          <span className="sidebar-tagline">Private Peer Sharing</span>
        </div>
      </div>

      <nav className="sidebar-nav">
        <div className="sidebar-section-label">Explore</div>
        {PRIMARY_NAV_ITEMS.map((item) => {
          const isActive = item.id === activeSection;
          return (
            <button
              key={item.id}
              type="button"
              className={`nav-button ${isActive ? "is-active" : ""}`}
              onClick={() => onSelectSection(item.id)}
              aria-current={isActive ? "page" : undefined}
            >
              <span className="nav-icon" aria-hidden="true">
                {SECTION_ICONS[item.id]}
              </span>
              <span style={{ flex: 1, textAlign: "left" }}>{item.label}</span>
              {item.id === "messages" && unreadMessagesCount > 0 ? (
                <span className="dm-pill-count">{unreadMessagesCount}</span>
              ) : null}
            </button>
          );
        })}
      </nav>

      <div className="sidebar-footer">
        <button
          type="button"
          className={`nav-button ${settingsActive ? "is-active" : ""}`}
          onClick={() => onSelectSection("settings")}
          aria-current={settingsActive ? "page" : undefined}
        >
          <span className="nav-icon" aria-hidden="true">
            <SettingsIcon />
          </span>
          <span>Settings</span>
        </button>

        <div className="node-status-card">
          <div className="node-status-row">
            <span className="node-status-label">Network</span>
            <StatusBadge
              label={overallStatus.label}
              tone={overallStatus.tone}
            />
          </div>
          <span className="node-status-sub">{overallStatus.detail}</span>
        </div>
      </div>
    </aside>
  );
}
