import { useMemo, useState } from "react";
import { SearchIcon, UserIdentityIcon } from "../common/Icons";
import { StatusBadge } from "../common/StatusBadge";
import type { PublicIdentityInfo } from "../../types/identity";
import type { NavItem, NavSectionId } from "../../types/navigation";
import type { NetworkNodeStatus } from "../../types/network";
import type { TransfersSnapshot } from "../../types/transfer";
import { formatBytes, shortPeerId } from "../../utils/format";
import { translateOverallNetworkStatus } from "../../utils/networkLabels";

interface TopBarProps {
  currentItem: NavItem;
  identityInfo: PublicIdentityInfo | null;
  nodeStatus: NetworkNodeStatus | null;
  transfersState: TransfersSnapshot | null;
  onSelectSection: (section: NavSectionId) => void;
}

interface SearchResultItem {
  id: string;
  title: string;
  meta: string;
  badge: string;
  target: NavSectionId;
}

export function TopBar({
  currentItem,
  identityInfo,
  nodeStatus,
  transfersState,
  onSelectSection,
}: TopBarProps) {
  const [searchQuery, setSearchQuery] = useState("");
  const [searchFocused, setSearchFocused] = useState(false);

  const overallStatus = translateOverallNetworkStatus(nodeStatus);

  const searchResults = useMemo<SearchResultItem[]>(() => {
    const q = searchQuery.trim().toLowerCase();
    if (!q) return [];

    const matches: SearchResultItem[] = [];

    for (const peer of nodeStatus?.connectedPeerDetails ?? []) {
      if (peer.peerId.toLowerCase().includes(q)) {
        matches.push({
          id: `conn-${peer.peerId}`,
          title: shortPeerId(peer.peerId),
          meta: "Connected device · Ready to share",
          badge: "Connected",
          target: "explore",
        });
      }
    }

    for (const peer of nodeStatus?.discoveredPeers ?? []) {
      if (
        peer.peerId.toLowerCase().includes(q) &&
        !matches.some((m) => m.id === `conn-${peer.peerId}`)
      ) {
        matches.push({
          id: `disc-${peer.peerId}`,
          title: shortPeerId(peer.peerId),
          meta: "Discovered device",
          badge: "Device",
          target: "explore",
        });
      }
    }

    const allTransfers = [
      ...(transfersState?.pendingIncoming ?? []).map((t) => ({
        id: t.transferId,
        fileName: t.fileName,
        fileSize: t.fileSize,
        label: "Incoming request",
      })),
      ...(transfersState?.activeTransfers ?? []).map((t) => ({
        id: t.transferId,
        fileName: t.fileName,
        fileSize: t.fileSize,
        label: t.direction === "Inbound" ? "Downloading" : "Sending",
      })),
      ...(transfersState?.completedTransfers ?? []).map((t) => ({
        id: t.transferId,
        fileName: t.fileName,
        fileSize: t.fileSize,
        label: t.status,
      })),
    ];

    for (const tx of allTransfers) {
      if (tx.fileName.toLowerCase().includes(q)) {
        matches.push({
          id: `tx-${tx.id}`,
          title: tx.fileName,
          meta: `${formatBytes(tx.fileSize)} · ${tx.label}`,
          badge: "File",
          target: "downloads",
        });
      }
    }

    return matches.slice(0, 8);
  }, [searchQuery, nodeStatus, transfersState]);

  const showDropdown = searchFocused && searchQuery.trim().length > 0;
  const identityLabel =
    identityInfo?.created && identityInfo.peerId
      ? `Device · ${shortPeerId(identityInfo.peerId)}`
      : "Set Up Identity";

  return (
    <header className="topbar">
      <div className="topbar-heading">
        <h1 className="topbar-title">{currentItem.label}</h1>
        <p className="topbar-subtitle">{currentItem.subtitle}</p>
      </div>

      <div className="topbar-actions">
        <div className="topbar-search-wrap">
          <div className="topbar-search-input-box">
            <SearchIcon aria-hidden="true" />
            <input
              type="search"
              className="topbar-search-input"
              aria-label="Search devices or downloads"
              placeholder="Search devices or files..."
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              onFocus={() => setSearchFocused(true)}
              onBlur={() => {
                window.setTimeout(() => setSearchFocused(false), 160);
              }}
            />
            {searchQuery ? (
              <button
                type="button"
                className="topbar-search-clear"
                onMouseDown={(e) => e.preventDefault()}
                onClick={() => setSearchQuery("")}
                aria-label="Clear search"
              >
                ×
              </button>
            ) : null}
          </div>

          {showDropdown ? (
            <div className="topbar-search-dropdown" role="listbox">
              {searchResults.length > 0 ? (
                searchResults.map((item) => (
                  <button
                    key={item.id}
                    type="button"
                    className="topbar-search-result"
                    onMouseDown={(e) => {
                      e.preventDefault();
                      onSelectSection(item.target);
                      setSearchQuery("");
                      setSearchFocused(false);
                    }}
                  >
                    <div style={{ minWidth: 0 }}>
                      <div
                        style={{
                          fontSize: 12.5,
                          fontWeight: 600,
                          color: "var(--text-ivory)",
                          whiteSpace: "nowrap",
                          overflow: "hidden",
                          textOverflow: "ellipsis",
                        }}
                      >
                        {item.title}
                      </div>
                      <div
                        style={{
                          fontSize: 11.5,
                          color: "var(--text-secondary)",
                        }}
                      >
                        {item.meta}
                      </div>
                    </div>
                    <StatusBadge label={item.badge} tone="neutral" />
                  </button>
                ))
              ) : (
                <div className="topbar-search-empty">
                  No matching devices or transfers found.
                </div>
              )}
            </div>
          ) : null}
        </div>

        <StatusBadge
          label={overallStatus.label}
          tone={overallStatus.tone}
        />

        <button
          type="button"
          className="topbar-identity-pill"
          onClick={() => onSelectSection("settings")}
          title={
            identityInfo?.created
              ? "Open local identity & settings"
              : "Create your SHADOWSHARE identity"
          }
        >
          <span className="topbar-identity-avatar" aria-hidden="true">
            <UserIdentityIcon />
          </span>
          <span>{identityLabel}</span>
        </button>
      </div>
    </header>
  );
}
