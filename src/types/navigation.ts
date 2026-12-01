export type NavSectionId =
  | "dashboard"
  | "send"
  | "downloads"
  | "network"
  | "rooms"
  | "settings";

export interface NavItem {
  id: NavSectionId;
  label: string;
  subtitle: string;
}
