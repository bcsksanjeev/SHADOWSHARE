import type { NavItem } from "../types/navigation";

export const NAV_ITEMS: NavItem[] = [
  {
    id: "dashboard",
    label: "Dashboard",
    subtitle: "System overview, local node state, and quick actions",
  },
  {
    id: "send",
    label: "Send Files",
    subtitle: "Prepare and dispatch encrypted peer-to-peer transfers",
  },
  {
    id: "downloads",
    label: "Downloads",
    subtitle: "Incoming file transfers and completed local saves",
  },
  {
    id: "network",
    label: "Network Explorer",
    subtitle: "Decentralized peer discovery and connection health",
  },
  {
    id: "rooms",
    label: "Private Rooms",
    subtitle: "Invite-only spaces for trusted peer file exchange",
  },
  {
    id: "settings",
    label: "Settings",
    subtitle: "Local identity, storage paths, and network preferences",
  },
];
