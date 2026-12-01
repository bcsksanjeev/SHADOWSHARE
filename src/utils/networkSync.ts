import type { DiscoveredPeerInfo, NetworkNodeStatus } from "../types/network";

export interface SyncTrackerState {
  mutationSeq: number;
  minAcceptedStatusVersion: number;
  lastLocalPeerId: string | null;
}

export function createSyncTracker(): SyncTrackerState {
  return {
    mutationSeq: 0,
    minAcceptedStatusVersion: 0,
    lastLocalPeerId: null,
  };
}

export function beginStatusMutation(tracker: SyncTrackerState): number {
  tracker.mutationSeq += 1;
  return tracker.mutationSeq;
}

export function normalizeNodeStatus(status: NetworkNodeStatus): NetworkNodeStatus {
  if (status.state !== "Running") {
    return {
      ...status,
      discoveredPeers: [],
    };
  }

  const lanActive = status.discoveryState === "Active";
  const internetActive = status.internetStatus?.enabled ?? false;

  const byPeer = new Map<string, DiscoveredPeerInfo>();
  for (const peer of status.discoveredPeers) {
    const source = peer.discoverySource ?? "LanMdns";
    if (source === "LanMdns" && !lanActive) {
      continue;
    }
    if (source === "InternetDht" && !internetActive) {
      continue;
    }

    const existing = byPeer.get(peer.peerId);
    if (!existing) {
      byPeer.set(peer.peerId, {
        ...peer,
        addresses: Array.from(new Set(peer.addresses)),
      });
    } else {
      byPeer.set(peer.peerId, {
        ...existing,
        ...peer,
        addresses: Array.from(new Set([...existing.addresses, ...peer.addresses])),
        lastDiscoveredAtMs: Math.max(
          existing.lastDiscoveredAtMs,
          peer.lastDiscoveredAtMs,
        ),
      });
    }
  }

  return {
    ...status,
    discoveredPeers: Array.from(byPeer.values()),
  };
}

export function applyNodeStatusUpdate(
  tracker: SyncTrackerState,
  current: NetworkNodeStatus | null,
  incoming: NetworkNodeStatus,
  options: { isMutation: boolean; pollStartedAtMutationSeq?: number },
): { accepted: boolean; nextStatus: NetworkNodeStatus | null } {
  const normalized = normalizeNodeStatus(incoming);

  if (options.isMutation) {
    tracker.mutationSeq += 1;
    tracker.lastLocalPeerId = normalized.localPeerId;
    tracker.minAcceptedStatusVersion = normalized.statusVersion;
    return { accepted: true, nextStatus: normalized };
  }

  if (
    options.pollStartedAtMutationSeq !== undefined &&
    options.pollStartedAtMutationSeq < tracker.mutationSeq
  ) {
    return { accepted: false, nextStatus: current };
  }

  if (
    current &&
    normalized.localPeerId === current.localPeerId &&
    normalized.state === current.state &&
    normalized.statusVersion <
      Math.max(current.statusVersion, tracker.minAcceptedStatusVersion)
  ) {
    return { accepted: false, nextStatus: current };
  }

  tracker.lastLocalPeerId = normalized.localPeerId;
  tracker.minAcceptedStatusVersion = Math.max(
    tracker.minAcceptedStatusVersion,
    normalized.statusVersion,
  );
  return { accepted: true, nextStatus: normalized };
}
