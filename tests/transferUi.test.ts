import assert from "node:assert/strict";
import test from "node:test";
import type { TransferRecord } from "../src/types/transfer.ts";
import {
  formatRejectionSummary,
  formatTransferStatusLabel,
  isTransferVisiblyCompleted,
  summarizeTransferCounts,
} from "../src/utils/transferUi.ts";

function makeRecord(overrides: Partial<TransferRecord>): TransferRecord {
  return {
    transferId: "tx-1",
    direction: "Inbound",
    peerId: "12D3KooWPeer",
    fileName: "example.bin",
    fileSize: 1024,
    fileType: "Binary",
    bytesTransferred: 0,
    speedBytesPerSec: 0,
    etaSeconds: null,
    sha256: null,
    verificationStatus: "Pending",
    status: "PendingApproval",
    destinationPath: null,
    errorReason: null,
    createdAtMs: 1000,
    completedAtMs: null,
    ...overrides,
  };
}

test("never marks transfer Completed unless SHA-256 verificationStatus is Verified", () => {
  const unverified = makeRecord({
    status: "Completed",
    verificationStatus: "Pending",
  });
  assert.equal(isTransferVisiblyCompleted(unverified), false);
  assert.equal(
    formatTransferStatusLabel(unverified),
    "Awaiting Integrity Verification",
  );

  const verified = makeRecord({
    status: "Completed",
    verificationStatus: "Verified",
  });
  assert.equal(isTransferVisiblyCompleted(verified), true);
  assert.equal(formatTransferStatusLabel(verified), "Completed");
});

test("formats accepted, waiting, transferring, verifying, rejected, failed, and cancelled honestly", () => {
  assert.equal(
    formatTransferStatusLabel(
      makeRecord({ direction: "Outbound", status: "PendingApproval" }),
    ),
    "Waiting for Receiver Approval",
  );
  assert.equal(
    formatTransferStatusLabel(
      makeRecord({ status: "Transferring", bytesTransferred: 0, speedBytesPerSec: 0 }),
    ),
    "Accepted — Starting Stream",
  );
  assert.equal(
    formatTransferStatusLabel(
      makeRecord({ status: "Transferring", bytesTransferred: 512, speedBytesPerSec: 128 }),
    ),
    "Transferring",
  );
  assert.equal(
    formatTransferStatusLabel(makeRecord({ status: "Verifying" })),
    "Verifying SHA-256",
  );
  assert.equal(
    formatTransferStatusLabel(makeRecord({ status: "Failed" })),
    "Failed",
  );
  assert.equal(
    formatTransferStatusLabel(makeRecord({ status: "Cancelled" })),
    "Cancelled",
  );
});

test("provides clear rejection messaging and accurate status counts", () => {
  const inboundRejected = makeRecord({
    transferId: "tx-rej-in",
    direction: "Inbound",
    status: "Rejected",
    verificationStatus: "NotApplicable",
    errorReason: "Transfer rejected by receiver.",
  });
  assert.match(
    formatRejectionSummary(inboundRejected) ?? "",
    /Sender's transfer request was rejected/,
  );

  const outboundRejected = makeRecord({
    transferId: "tx-rej-out",
    direction: "Outbound",
    status: "Rejected",
    verificationStatus: "NotApplicable",
    errorReason: "Transfer rejected by receiver.",
  });
  assert.equal(
    formatRejectionSummary(outboundRejected),
    "Transfer rejected by receiver.",
  );

  const counts = summarizeTransferCounts({
    pendingIncoming: [],
    activeTransfers: [makeRecord({ transferId: "tx-act", status: "Transferring" })],
    completedTransfers: [
      makeRecord({
        transferId: "tx-done",
        status: "Completed",
        verificationStatus: "Verified",
      }),
      inboundRejected,
      makeRecord({ transferId: "tx-fail", status: "Failed" }),
      makeRecord({ transferId: "tx-can", status: "Cancelled" }),
    ],
  });
  assert.deepEqual(counts, {
    pending: 0,
    active: 1,
    completed: 1,
    rejected: 1,
    cancelled: 1,
    failed: 1,
  });
});
