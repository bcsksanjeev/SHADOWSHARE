import { useCallback, useEffect, useRef, useState } from "react";
import { AppShell } from "./components/layout/AppShell";
import { ConnectionApprovalModal } from "./components/network/ConnectionApprovalModal";
import { DashboardPage } from "./pages/DashboardPage";
import { DownloadsPage } from "./pages/DownloadsPage";
import { NetworkExplorerPage } from "./pages/NetworkExplorerPage";
import { PrivateRoomsPage } from "./pages/PrivateRoomsPage";
import { SendFilesPage } from "./pages/SendFilesPage";
import { SettingsPage } from "./pages/SettingsPage";
import { getLocalIdentity } from "./services/identityService";
import {
  acceptConnectionRequest,
  connectToPeer,
  disconnectFromPeer,
  getNetworkNodeStatus,
  rejectConnectionRequest,
  startLocalNetworkDiscovery,
  startNetworkNode,
  stopLocalNetworkDiscovery,
  stopNetworkNode,
} from "./services/networkService";
import { fetchAppRuntimeInfo } from "./services/systemService";
import type { PublicIdentityInfo } from "./types/identity";
import type { NavSectionId } from "./types/navigation";
import type { NetworkNodeStatus } from "./types/network";
import type { AppRuntimeInfo } from "./types/system";

export function App() {
  const [activeSection, setActiveSection] = useState<NavSectionId>("dashboard");
  const [runtimeInfo, setRuntimeInfo] = useState<AppRuntimeInfo | null>(null);
  const [runtimeError, setRuntimeError] = useState<string | null>(null);
  const [identityInfo, setIdentityInfo] = useState<PublicIdentityInfo | null>(
    null,
  );
  const [nodeStatus, setNodeStatus] = useState<NetworkNodeStatus | null>(null);
  const [networkActionBusy, setNetworkActionBusy] = useState(false);
  const [approvalBusy, setApprovalBusy] = useState(false);
  const [connectingPeerIds, setConnectingPeerIds] = useState<
    Record<string, boolean>
  >({});
  const [networkError, setNetworkError] = useState<string | null>(null);
  const notifiedRequestIds = useRef<Set<string>>(new Set());

  useEffect(() => {
    let mounted = true;

    fetchAppRuntimeInfo()
      .then((info) => {
        if (mounted) {
          setRuntimeInfo(info);
          setRuntimeError(null);
        }
      })
      .catch((err) => {
        if (mounted) {
          setRuntimeError(err instanceof Error ? err.message : String(err));
        }
      });

    getLocalIdentity()
      .then((info) => {
        if (mounted) setIdentityInfo(info);
      })
      .catch(() => {
        // Handled explicitly in Settings and when starting node
      });

    getNetworkNodeStatus()
      .then((status) => {
        if (mounted) {
          setNodeStatus(status);
          setNetworkError(null);
        }
      })
      .catch(() => {
        // Browser preview fallback handled by runtimeError
      });

    return () => {
      mounted = false;
    };
  }, []);

  // Poll uptime, listening addresses, discovered peers, pending approvals, and durations while running.
  useEffect(() => {
    if (nodeStatus?.state !== "Running") return;

    const timer = window.setInterval(() => {
      getNetworkNodeStatus()
        .then((status) => setNodeStatus(status))
        .catch(() => {});
    }, 1000);

    return () => window.clearInterval(timer);
  }, [nodeStatus?.state]);

  // Show an unobtrusive desktop notification when an incoming approval arrives in the background.
  useEffect(() => {
    const pending = nodeStatus?.pendingConnectionRequests ?? [];
    for (const req of pending) {
      if (notifiedRequestIds.current.has(req.requestId)) continue;
      notifiedRequestIds.current.add(req.requestId);

      if (
        typeof document !== "undefined" &&
        document.hidden &&
        typeof Notification !== "undefined" &&
        Notification.permission === "granted"
      ) {
        new Notification("SHADOWSHARE — Incoming Peer Request", {
          body: `Peer ${req.peerId.slice(0, 16)}... requests connection approval.`,
        });
      }
    }
  }, [nodeStatus?.pendingConnectionRequests]);

  const handleStartNode = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    try {
      const status = await startNetworkNode();
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
      try {
        const latest = await getNetworkNodeStatus();
        setNodeStatus(latest);
      } catch {
        // Ignore secondary status fetch error
      }
    } finally {
      setNetworkActionBusy(false);
    }
  }, []);

  const handleStopNode = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    try {
      const status = await stopNetworkNode();
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setNetworkActionBusy(false);
    }
  }, []);

  const handleStartDiscovery = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    try {
      const status = await startLocalNetworkDiscovery();
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
      try {
        const latest = await getNetworkNodeStatus();
        setNodeStatus(latest);
      } catch {
        // Ignore secondary status fetch error
      }
    } finally {
      setNetworkActionBusy(false);
    }
  }, []);

  const handleStopDiscovery = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    try {
      const status = await stopLocalNetworkDiscovery();
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setNetworkActionBusy(false);
    }
  }, []);

  const handleConnectPeer = useCallback(async (peerId: string) => {
    setConnectingPeerIds((prev) => ({ ...prev, [peerId]: true }));
    setNetworkError(null);
    try {
      const status = await connectToPeer(peerId);
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
      try {
        const latest = await getNetworkNodeStatus();
        setNodeStatus(latest);
      } catch {
        // Ignore secondary status fetch error
      }
    } finally {
      setConnectingPeerIds((prev) => {
        const next = { ...prev };
        delete next[peerId];
        return next;
      });
    }
  }, []);

  const handleDisconnectPeer = useCallback(async (peerId: string) => {
    setConnectingPeerIds((prev) => ({ ...prev, [peerId]: true }));
    setNetworkError(null);
    try {
      const status = await disconnectFromPeer(peerId);
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setConnectingPeerIds((prev) => {
        const next = { ...prev };
        delete next[peerId];
        return next;
      });
    }
  }, []);

  const handleAcceptRequest = useCallback(async (requestId: string) => {
    setApprovalBusy(true);
    setNetworkError(null);
    try {
      const status = await acceptConnectionRequest(requestId);
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setApprovalBusy(false);
    }
  }, []);

  const handleRejectRequest = useCallback(async (requestId: string) => {
    setApprovalBusy(true);
    setNetworkError(null);
    try {
      const status = await rejectConnectionRequest(requestId);
      setNodeStatus(status);
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setApprovalBusy(false);
    }
  }, []);

  const activePendingRequest = nodeStatus?.pendingConnectionRequests[0] ?? null;

  const renderSection = () => {
    switch (activeSection) {
      case "dashboard":
        return (
          <DashboardPage
            runtimeInfo={runtimeInfo}
            runtimeError={runtimeError}
            identityInfo={identityInfo}
            nodeStatus={nodeStatus}
            networkActionBusy={networkActionBusy}
            networkError={networkError}
            onStartNode={handleStartNode}
            onStopNode={handleStopNode}
            onStartDiscovery={handleStartDiscovery}
            onStopDiscovery={handleStopDiscovery}
            onNavigate={setActiveSection}
          />
        );
      case "send":
        return <SendFilesPage onNavigate={setActiveSection} />;
      case "downloads":
        return <DownloadsPage onNavigate={setActiveSection} />;
      case "network":
        return (
          <NetworkExplorerPage
            identityInfo={identityInfo}
            nodeStatus={nodeStatus}
            networkActionBusy={networkActionBusy}
            connectingPeerIds={connectingPeerIds}
            networkError={networkError}
            onStartNode={handleStartNode}
            onStopNode={handleStopNode}
            onStartDiscovery={handleStartDiscovery}
            onStopDiscovery={handleStopDiscovery}
            onConnectPeer={handleConnectPeer}
            onDisconnectPeer={handleDisconnectPeer}
            onNavigate={setActiveSection}
          />
        );
      case "rooms":
        return <PrivateRoomsPage onNavigate={setActiveSection} />;
      case "settings":
        return (
          <SettingsPage
            runtimeInfo={runtimeInfo}
            onIdentityUpdated={setIdentityInfo}
          />
        );
    }
  };

  return (
    <AppShell
      activeSection={activeSection}
      onSelectSection={setActiveSection}
      appVersion={runtimeInfo?.version ?? "0.1.0"}
      nodeStatus={nodeStatus}
    >
      {renderSection()}
      {activePendingRequest ? (
        <ConnectionApprovalModal
          request={activePendingRequest}
          busy={approvalBusy}
          onAccept={handleAcceptRequest}
          onReject={handleRejectRequest}
        />
      ) : null}
    </AppShell>
  );
}

export default App;
