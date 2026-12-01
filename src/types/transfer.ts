export type TransferDirection = "Outbound" | "Inbound";

export type TransferStatus =
  | "PendingApproval"
  | "Transferring"
  | "Verifying"
  | "Completed"
  | "Rejected"
  | "Cancelled"
  | "Failed";

export type VerificationStatus =
  | "Pending"
  | "Verified"
  | "Failed"
  | "NotApplicable";

export interface LocalFileInfo {
  path: string;
  fileName: string;
  fileSize: number;
  fileType: string;
}

export interface PendingIncomingTransfer {
  transferId: string;
  peerId: string;
  fileName: string;
  fileSize: number;
  fileType: string;
  destinationDir: string;
  receivedAtMs: number;
  expiresAtMs: number;
  remainingSeconds: number;
}

export interface TransferRecord {
  transferId: string;
  direction: TransferDirection;
  peerId: string;
  fileName: string;
  fileSize: number;
  fileType: string;
  bytesTransferred: number;
  speedBytesPerSec: number;
  etaSeconds: number | null;
  sha256: string | null;
  verificationStatus: VerificationStatus;
  status: TransferStatus;
  destinationPath: string | null;
  errorReason: string | null;
  createdAtMs: number;
  completedAtMs: number | null;
}

export interface TransfersSnapshot {
  pendingIncoming: PendingIncomingTransfer[];
  activeTransfers: TransferRecord[];
  completedTransfers: TransferRecord[];
  downloadDir: string;
  historyDbStatus: string;
}
