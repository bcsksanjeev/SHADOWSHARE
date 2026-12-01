import type { PendingIncomingTransfer, TransferRecord } from "../types/transfer";

export function isTransferVisiblyCompleted(tx: TransferRecord): boolean {
  return tx.status === "Completed" && tx.verificationStatus === "Verified";
}

export function formatTransferStatusLabel(tx: TransferRecord): string {
  switch (tx.status) {
    case "PendingApproval":
      return tx.direction === "Inbound"
        ? "Awaiting Your Consent"
        : "Waiting for Receiver Approval";
    case "Transferring":
      return tx.bytesTransferred === 0 && tx.speedBytesPerSec === 0
        ? "Accepted — Starting Stream"
        : "Transferring";
    case "Verifying":
      return "Verifying SHA-256";
    case "Completed":
      return isTransferVisiblyCompleted(tx)
        ? "Completed"
        : "Awaiting Integrity Verification";
    case "Rejected":
      return "Rejected";
    case "Cancelled":
      return "Cancelled";
    case "Failed":
      return "Failed";
  }
}

export function formatRejectionSummary(tx: TransferRecord): string | null {
  if (tx.status !== "Rejected") {
    return null;
  }
  if (tx.direction === "Inbound") {
    return "Sender's transfer request was rejected. Zero bytes were written to disk.";
  }
  return tx.errorReason ?? "Receiver rejected this file transfer.";
}

export function summarizeTransferCounts(transfersState: {
  pendingIncoming: PendingIncomingTransfer[];
  activeTransfers: TransferRecord[];
  completedTransfers: TransferRecord[];
}) {
  let completed = 0;
  let rejected = 0;
  let cancelled = 0;
  let failed = 0;

  for (const tx of transfersState.completedTransfers) {
    if (isTransferVisiblyCompleted(tx)) {
      completed += 1;
    } else if (tx.status === "Rejected") {
      rejected += 1;
    } else if (tx.status === "Cancelled") {
      cancelled += 1;
    } else if (tx.status === "Failed") {
      failed += 1;
    }
  }

  return {
    pending: transfersState.pendingIncoming.length,
    active: transfersState.activeTransfers.length,
    completed,
    rejected,
    cancelled,
    failed,
  };
}
