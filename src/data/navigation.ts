import type { NavItem } from "../types/navigation";

export const PRIMARY_NAV_ITEMS: NavItem[] = [
  {
    id: "home",
    label: "Home",
    subtitle: "Your private peer-to-peer workspace and recent activity",
  },
  {
    id: "explore",
    label: "Explore & Share",
    subtitle: "Send files directly to nearby or remote devices",
  },
  {
    id: "downloads",
    label: "Downloads",
    subtitle: "Track incoming transfers, progress, and saved files",
  },
  {
    id: "messages",
    label: "Messages",
    subtitle: "Permission-based private conversations and file sharing",
  },
  {
    id: "rooms",
    label: "Rooms",
    subtitle: "Invite-only group spaces for trusted collaboration",
  },
  {
    id: "channels",
    label: "Channels",
    subtitle: "Community broadcasts, updates, and shared releases",
  },
];

export const SECONDARY_NAV_ITEMS: NavItem[] = [
  {
    id: "settings",
    label: "Settings",
    subtitle: "Your identity, download location, and advanced diagnostics",
  },
  {
    id: "diagnostics",
    label: "Network Diagnostics",
    subtitle: "Nearby discovery, remote peer lookup, and connection health",
  },
];

export const NAV_ITEMS: NavItem[] = [...PRIMARY_NAV_ITEMS, ...SECONDARY_NAV_ITEMS];
