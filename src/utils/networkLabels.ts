import type {
  DirectConnectionStage,
  NetworkNodeStatus,
  PeerConnectionState,
} from "../types/network";

export type ConsumerBadgeTone = "neutral" | "gold" | "purple";

export interface ConsumerStatusPresentation {
  label: string;
  detail: string;
  tone: ConsumerBadgeTone;
}

/**
 * Translates internal libp2p / DCUtR connection stages into plain consumer language.
 */
export function translateConnectionStage(
  stage?: DirectConnectionStage,
  fallbackState?: PeerConnectionState,
): { label: string; tone: ConsumerBadgeTone } {
  switch (stage) {
    case "ConnectedDirectly":
      return { label: "Connected", tone: "purple" };
    case "WaitingForPeerApproval":
      return { label: "Waiting for approval", tone: "gold" };
    case "CheckingReachability":
    case "AttemptingDirectConnection":
    case "CoordinatingNatTraversal":
    case "EstablishingDirectConnection":
      return { label: "Connecting securely", tone: "gold" };
    case "DirectConnectionFailed":
      return { label: "Connection unavailable", tone: "gold" };
    case "DiscoveringPeer":
      return { label: "Finding peers", tone: "neutral" };
    default:
      break;
  }

  switch (fallbackState) {
    case "Connected":
      return { label: "Connected", tone: "purple" };
    case "PendingApproval":
      return { label: "Waiting for approval", tone: "gold" };
    case "Connecting":
      return { label: "Connecting securely", tone: "gold" };
    case "Rejected":
    case "Failed":
      return { label: "Connection unavailable", tone: "gold" };
    default:
      return { label: "Finding peers", tone: "neutral" };
  }
}

/**
 * Summarizes overall app connectivity in ordinary consumer terms without protocol jargon.
 */
export function translateOverallNetworkStatus(
  nodeStatus: NetworkNodeStatus | null,
): ConsumerStatusPresentation {
  if (!nodeStatus || nodeStatus.state === "Stopped") {
    return {
      label: "Offline",
      detail: "Sharing is currently paused",
      tone: "neutral",
    };
  }

  if (nodeStatus.state === "Error") {
    return {
      label: "Connection unavailable",
      detail: "Check Settings → Advanced → Network Diagnostics",
      tone: "gold",
    };
  }

  if (nodeStatus.pendingConnectionRequests.length > 0) {
    return {
      label: "Waiting for approval",
      detail: `${nodeStatus.pendingConnectionRequests.length} incoming request`,
      tone: "gold",
    };
  }

  const activeAttempt = nodeStatus.peerConnectionStates.find(
    (item) =>
      item.stage === "CheckingReachability" ||
      item.stage === "AttemptingDirectConnection" ||
      item.stage === "CoordinatingNatTraversal" ||
      item.stage === "EstablishingDirectConnection" ||
      item.state === "Connecting",
  );
  if (activeAttempt) {
    return {
      label: "Connecting securely",
      detail: "Establishing private peer link",
      tone: "gold",
    };
  }

  if (nodeStatus.connectedPeers > 0) {
    return {
      label: "Connected",
      detail: `${nodeStatus.connectedPeers} ${
        nodeStatus.connectedPeers === 1 ? "device" : "devices"
      } linked`,
      tone: "purple",
    };
  }

  if (
    nodeStatus.discoveryState === "Active" ||
    nodeStatus.internetStatus?.enabled
  ) {
    const nearby = nodeStatus.discoveredPeers.length;
    return {
      label: "Finding peers",
      detail:
        nearby > 0
          ? `${nearby} ${nearby === 1 ? "device" : "devices"} nearby`
          : "Listening for nearby or remote devices",
      tone: "purple",
    };
  }

  return {
    label: "Ready",
    detail: "Device ready to connect",
    tone: "neutral",
  };
}
