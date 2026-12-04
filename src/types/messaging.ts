export type ContactStatus =
  | "PendingOutgoing"
  | "PendingIncoming"
  | "Accepted"
  | "Rejected";

export type MessageDirection = "Outbound" | "Inbound";

export type MessageDeliveryStatus = "Sending" | "Delivered" | "Failed";

export interface ContactSummary {
  peerId: string;
  displayName: string | null;
  requestId: string | null;
  status: ContactStatus;
  isOnline: boolean;
  peerIdentityVerified: boolean;
  transportSecurity: string;
  unreadCount: number;
  lastMessagePreview: string | null;
  lastMessageAtMs: number | null;
  createdAtMs: number;
  updatedAtMs: number;
}

export interface DirectMessageRecord {
  messageId: string;
  peerId: string;
  direction: MessageDirection;
  body: string;
  sentAtMs: number;
  seq: number;
  deliveryStatus: MessageDeliveryStatus;
  errorReason: string | null;
}

export interface MessagingSnapshot {
  localPeerId: string | null;
  nodeRunning: boolean;
  contacts: ContactSummary[];
  messagesByPeer: Record<string, DirectMessageRecord[]>;
  totalUnreadCount: number;
  storageStatus: string;
  securityGuarantee: string;
}
