import assert from "node:assert/strict";
import test from "node:test";
import type { NetworkNodeStatus } from "../src/types/network.ts";
import {
  applyNodeStatusUpdate,
  beginStatusMutation,
  createSyncTracker,
} from "../src/utils/networkSync.ts";

function makeStatus(overrides: Partial<NetworkNodeStatus>): NetworkNodeStatus {
  return {
    state: "Running",
    listenMode: "LocalNetwork",
    localPeerId: "12D3KooWLocal",
    listeningAddresses: ["/ip4/192.168.1.2/tcp/40000"],
    isListening: true,
    discoveryState: "Active",
    discoveryGeneration: 100,
    statusVersion: 1,
    discoveryError: null,
    discoveredPeers: [],
    connectedPeers: 0,
    connectedPeerDetails: [],
    peerConnectionStates: [],
    pendingConnectionRequests: [],
    recentLifecycleEvents: [],
    transport: "TCP",
    security: "Noise",
    multiplexer: "Yamux",
    identifyStatus: "Active",
    pingStatus: "Active",
    uptimeSeconds: 10,
    lastError: null,
    ...overrides,
  };
}

test("stale polling snapshot started before Stop Discovery cannot resurrect removed peers", () => {
  const tracker = createSyncTracker();
  const initial = makeStatus({
    statusVersion: 5,
    discoveryState: "Active",
    discoveredPeers: [
      {
        peerId: "12D3KooWRemote",
        addresses: ["/ip4/192.168.1.6/tcp/42943"],
        firstDiscoveredAtMs: 1000,
        lastDiscoveredAtMs: 2000,
        isConnected: false,
      },
    ],
  });

  const first = applyNodeStatusUpdate(tracker, null, initial, { isMutation: false });
  assert.equal(first.accepted, true);
  assert.equal(first.nextStatus?.discoveredPeers.length, 1);

  const inFlightPollSeq = tracker.mutationSeq;

  beginStatusMutation(tracker);
  const stopped = makeStatus({
    statusVersion: 6,
    discoveryState: "Inactive",
    discoveredPeers: [],
  });
  const afterStop = applyNodeStatusUpdate(tracker, first.nextStatus, stopped, {
    isMutation: true,
  });
  assert.equal(afterStop.accepted, true);
  assert.equal(afterStop.nextStatus?.discoveredPeers.length, 0);

  const stalePoll = applyNodeStatusUpdate(tracker, afterStop.nextStatus, initial, {
    isMutation: false,
    pollStartedAtMutationSeq: inFlightPollSeq,
  });
  assert.equal(stalePoll.accepted, false);
  assert.equal(stalePoll.nextStatus?.discoveredPeers.length, 0);
  assert.equal(stalePoll.nextStatus?.discoveryState, "Inactive");
});

test("out-of-order lower statusVersion poll cannot resurrect withdrawn peer even while Active", () => {
  const tracker = createSyncTracker();
  const discoveredV10 = makeStatus({
    statusVersion: 10,
    discoveredPeers: [
      {
        peerId: "12D3KooWRemote",
        addresses: ["/ip4/192.168.1.6/tcp/42943"],
        firstDiscoveredAtMs: 1000,
        lastDiscoveredAtMs: 2000,
        isConnected: false,
      },
    ],
  });
  const withdrawnV11 = makeStatus({
    statusVersion: 11,
    discoveredPeers: [],
  });

  const s1 = applyNodeStatusUpdate(tracker, null, withdrawnV11, { isMutation: false });
  assert.equal(s1.accepted, true);

  const staleV10 = applyNodeStatusUpdate(tracker, s1.nextStatus, discoveredV10, {
    isMutation: false,
    pollStartedAtMutationSeq: tracker.mutationSeq,
  });
  assert.equal(staleV10.accepted, false);
  assert.equal(staleV10.nextStatus?.discoveredPeers.length, 0);
});

test("normalizeNodeStatus deduplicates duplicate peer entries and strips peers when Inactive", () => {
  const tracker = createSyncTracker();
  const dupActive = makeStatus({
    statusVersion: 2,
    discoveryState: "Active",
    discoveredPeers: [
      {
        peerId: "12D3KooWRemote",
        addresses: ["/ip4/192.168.1.6/tcp/42943"],
        firstDiscoveredAtMs: 1000,
        lastDiscoveredAtMs: 2000,
        isConnected: false,
      },
      {
        peerId: "12D3KooWRemote",
        addresses: ["/ip4/10.0.0.6/tcp/42943"],
        firstDiscoveredAtMs: 1000,
        lastDiscoveredAtMs: 3000,
        isConnected: false,
      },
    ],
  });

  const merged = applyNodeStatusUpdate(tracker, null, dupActive, { isMutation: false });
  assert.equal(merged.nextStatus?.discoveredPeers.length, 1);
  assert.deepEqual(merged.nextStatus?.discoveredPeers[0].addresses, [
    "/ip4/192.168.1.6/tcp/42943",
    "/ip4/10.0.0.6/tcp/42943",
  ]);
});

test("stopping LAN mDNS preserves Internet DHT and Manual peers in normalizeNodeStatus", () => {
  const tracker = createSyncTracker();
  const status = makeStatus({
    statusVersion: 12,
    discoveryState: "Inactive",
    internetStatus: {
      enabled: true,
      reachability: "BehindNat",
      reachabilityConfidence: 2,
      autonatDiagnostics: null,
      publicAddresses: [],
      shareablePeerAddresses: [],
      dhtStatus: "Bootstrapped",
      natTraversalSummary: "Relay active",
      configuredBootstrapAddrs: [],
      configuredRelayAddrs: [],
      bootstrapPeers: [],
      relayPeers: [],
      lastLookupError: null,
    },
    discoveredPeers: [
      {
        peerId: "12D3KooWLanOnly",
        addresses: ["/ip4/192.168.1.9/tcp/41000"],
        firstDiscoveredAtMs: 1000,
        lastDiscoveredAtMs: 2000,
        isConnected: false,
        discoverySource: "LanMdns",
      },
      {
        peerId: "12D3KooWSingaporeDht",
        addresses: ["/ip4/203.0.113.50/tcp/4001/p2p/12D3KooWRelay/p2p-circuit/p2p/12D3KooWSingaporeDht"],
        firstDiscoveredAtMs: 1500,
        lastDiscoveredAtMs: 2500,
        isConnected: false,
        discoverySource: "InternetDht",
        hasDirectAddress: false,
        hasRelayedAddress: true,
      },
      {
        peerId: "12D3KooWManualPeer",
        addresses: ["/ip4/198.51.100.25/tcp/4001/p2p/12D3KooWManualPeer"],
        firstDiscoveredAtMs: 1600,
        lastDiscoveredAtMs: 2600,
        isConnected: false,
        discoverySource: "Manual",
        hasDirectAddress: true,
        hasRelayedAddress: false,
      },
    ],
  });

  const updated = applyNodeStatusUpdate(tracker, null, status, { isMutation: false });
  assert.equal(updated.nextStatus?.discoveredPeers.length, 2);
  assert.deepEqual(
    updated.nextStatus?.discoveredPeers.map((p) => p.peerId),
    ["12D3KooWSingaporeDht", "12D3KooWManualPeer"],
  );
});
