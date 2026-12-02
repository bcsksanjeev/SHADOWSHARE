export type NavSectionId =
  | "home"
  | "explore"
  | "downloads"
  | "messages"
  | "rooms"
  | "channels"
  | "settings"
  | "diagnostics";

export interface NavItem {
  id: NavSectionId;
  label: string;
  subtitle: string;
}
