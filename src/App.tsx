import { useCallback, useEffect, useRef, useState } from "react";
import { AppShell } from "./components/layout/AppShell";
import { ConnectionApprovalModal } from "./components/network/ConnectionApprovalModal";
import { IncomingTransferModal } from "./components/transfer/IncomingTransferModal";
import { ChannelsPage } from "./pages/ChannelsPage";
import { DashboardPage } from "./pages/DashboardPage";
import { DownloadsPage } from "./pages/DownloadsPage";
import { MessagesPage } from "./pages/MessagesPage";
import { PrivateRoomsPage } from "./pages/PrivateRoomsPage";
import { SendFilesPage } from "./pages/SendFilesPage";
import { SettingsPage } from "./pages/SettingsPage";
import {
  createLocalIdentity,
  getLocalIdentity,
} from "./services/identityService";
import {
  acceptContactRequest,
  addContactRequest,
  connectAcceptedContact,
  getGlobalPresenceState,
  getMessagingState,
  markConversationRead,
  refreshGlobalPresence,
  rejectContactRequest,
  removeContact,
  sendDirectMessage,
  startAutoPresence,
} from "./services/messagingService";
import {
  acceptConnectionRequest,
  configureBootstrapPeers,
  connectToPeer,
  disableInternetConnectivity,
  disconnectFromPeer,
  enableInternetConnectivity,
  getNetworkNodeStatus,
  lookupInternetPeer,
  refreshInternetConnectivity,
  rejectConnectionRequest,
  startLocalNetworkDiscovery,
  startNetworkNode,
  stopLocalNetworkDiscovery,
  stopNetworkNode,
} from "./services/networkService";
import { fetchAppRuntimeInfo } from "./services/systemService";
import {
  getTorrentsState,
  inspectMagnetLink,
  inspectTorrentFile,
  pauseTorrent,
  pickTorrentDestinationFolderNative,
  pickTorrentFileNative,
  removeTorrent,
  resumeTorrent,
  setTorrentSeedingEnabled,
  startMagnetDownload,
  startTorrentFileDownload,
} from "./services/torrentService";
import {
  acceptFileTransfer,
  cancelFileTransfer,
  clearTransferHistory,
  getTransfersState,
  inspectLocalFiles,
  pickFilesNative,
  rejectFileTransfer,
  sendFileToPeer,
  type HistoryCleanupScope,
} from "./services/transferService";
import type { PublicIdentityInfo } from "./types/identity";
import type {
  GlobalPresenceSnapshot,
  MessagingSnapshot,
} from "./types/messaging";
import type { NavSectionId } from "./types/navigation";
import type { NetworkNodeStatus } from "./types/network";
import type { AppRuntimeInfo } from "./types/system";
import type { TorrentEngineSnapshot } from "./types/torrent";
import type { LocalFileInfo, TransfersSnapshot } from "./types/transfer";
import {
  applyNodeStatusUpdate,
  beginStatusMutation,
  createSyncTracker,
  type SyncTrackerState,
} from "./utils/networkSync";

export function App() {
  const [activeSection, setActiveSection] = useState<NavSectionId>("home");
  const [runtimeInfo, setRuntimeInfo] = useState<AppRuntimeInfo | null>(null);
  const [runtimeError, setRuntimeError] = useState<string | null>(null);
  const [identityInfo, setIdentityInfo] = useState<PublicIdentityInfo | null>(
    null,
  );
  const [nodeStatus, setNodeStatus] = useState<NetworkNodeStatus | null>(null);
  const [transfersState, setTransfersState] =
    useState<TransfersSnapshot | null>(null);
  const [torrentsState, setTorrentsState] =
    useState<TorrentEngineSnapshot | null>(null);
  const [messagingState, setMessagingState] =
    useState<MessagingSnapshot | null>(null);
  const [globalPresenceState, setGlobalPresenceState] =
    useState<GlobalPresenceSnapshot | null>(null);
  const [networkActionBusy, setNetworkActionBusy] = useState(false);
  const [approvalBusy, setApprovalBusy] = useState(false);
  const [transferActionBusy, setTransferActionBusy] = useState(false);
  const [torrentActionBusy, setTorrentActionBusy] = useState(false);
  const [messagingBusy, setMessagingBusy] = useState(false);
  const [connectingPeerIds, setConnectingPeerIds] = useState<
    Record<string, boolean>
  >({});
  const [networkError, setNetworkError] = useState<string | null>(null);
  const [transferError, setTransferError] = useState<string | null>(null);
  const [torrentError, setTorrentError] = useState<string | null>(null);
  const [messagingError, setMessagingError] = useState<string | null>(null);
  const [highlightedTransferId, setHighlightedTransferId] = useState<string | null>(null);
  const notifiedRequestIds = useRef<Set<string>>(new Set());
  const notifiedTransferIds = useRef<Set<string>>(new Set());
  const syncTrackerRef = useRef<SyncTrackerState>(createSyncTracker());

  const handleSelectSection = useCallback((section: NavSectionId) => {
    setActiveSection(section);
    if (section !== "downloads") {
      setHighlightedTransferId(null);
    }
  }, []);

  const commitNodeStatus = useCallback(
    (
      incoming: NetworkNodeStatus,
      options: { isMutation: boolean; pollStartedAtMutationSeq?: number },
    ) => {
      setNodeStatus(
        (prev) =>
          applyNodeStatusUpdate(syncTrackerRef.current, prev, incoming, options)
            .nextStatus,
      );
    },
    [],
  );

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
      .then(async (info) => {
        if (!mounted) return;
        let activeIdentity = info;
        if (!activeIdentity.created) {
          try {
            activeIdentity = await createLocalIdentity();
          } catch {
            // Leave uncreated if keyring/store unavailable; user can inspect in Settings
          }
        }
        if (!mounted) return;
        setIdentityInfo(activeIdentity);

        if (activeIdentity.created) {
          try {
            const started = await startAutoPresence();
            if (mounted) {
              commitNodeStatus(started, { isMutation: true });
              setNetworkError(null);
            }
          } catch (err) {
            if (mounted) {
              setNetworkError(err instanceof Error ? err.message : String(err));
            }
          }
          getGlobalPresenceState()
            .then((gp) => {
              if (mounted) setGlobalPresenceState(gp);
            })
            .catch(() => {});
        }
      })
      .catch(() => {
        // Handled explicitly in Settings and when starting node
      });

    getNetworkNodeStatus()
      .then((status) => {
        if (mounted) {
          commitNodeStatus(status, { isMutation: false });
          setNetworkError(null);
        }
      })
      .catch(() => {
        // Browser preview fallback handled by runtimeError
      });

    getTransfersState()
      .then((snapshot) => {
        if (mounted) {
          setTransfersState(snapshot);
          setTransferError(null);
        }
      })
      .catch(() => {
        // Handled when running in Tauri WebView runtime
      });

    getTorrentsState()
      .then((snapshot) => {
        if (mounted) {
          setTorrentsState(snapshot);
          setTorrentError(null);
        }
      })
      .catch(() => {
        // Handled when running in Tauri WebView runtime
      });

    getMessagingState()
      .then((snapshot) => {
        if (mounted) {
          setMessagingState(snapshot);
          setMessagingError(null);
        }
      })
      .catch(() => {
        // Handled when running in Tauri WebView runtime
      });

    return () => {
      mounted = false;
    };
  }, [commitNodeStatus]);

  const hasActiveTransfers =
    (transfersState?.pendingIncoming.length ?? 0) > 0 ||
    (transfersState?.activeTransfers.length ?? 0) > 0;
  const hasTorrents = (torrentsState?.torrents.length ?? 0) > 0;

  // Poll uptime, listening addresses, discovered peers, pending approvals, and durations while running.
  useEffect(() => {
    if (nodeStatus?.state !== "Running") return;

    const timer = window.setInterval(() => {
      const pollStartedSeq = syncTrackerRef.current.mutationSeq;
      getNetworkNodeStatus()
        .then((status) =>
          commitNodeStatus(status, {
            isMutation: false,
            pollStartedAtMutationSeq: pollStartedSeq,
          }),
        )
        .catch(() => {});
    }, 600);

    return () => window.clearInterval(timer);
  }, [nodeStatus?.state, commitNodeStatus]);

  // Poll transfer requests, live chunk progress, speed, ETA, and history updates.
  useEffect(() => {
    if (nodeStatus?.state !== "Running" && !hasActiveTransfers) return;

    const timer = window.setInterval(() => {
      getTransfersState()
        .then((snapshot) => setTransfersState(snapshot))
        .catch(() => {});
    }, 500);

    return () => window.clearInterval(timer);
  }, [nodeStatus?.state, hasActiveTransfers]);

  // Poll BitTorrent session progress, speed, peer counts, and piece verification.
  useEffect(() => {
    if (
      !hasTorrents &&
      activeSection !== "explore" &&
      activeSection !== "downloads"
    ) {
      return;
    }

    const refresh = () => {
      getTorrentsState()
        .then((snapshot) => setTorrentsState(snapshot))
        .catch(() => {});
    };

    refresh();
    const timer = window.setInterval(refresh, 800);
    return () => window.clearInterval(timer);
  }, [hasTorrents, activeSection]);

  // Poll direct messaging state, online presence, contact requests, and unread counts.
  useEffect(() => {
    if (nodeStatus?.state !== "Running" && activeSection !== "messages") {
      return;
    }

    const refresh = () => {
      getMessagingState()
        .then((snapshot) => setMessagingState(snapshot))
        .catch(() => {});
      getGlobalPresenceState()
        .then((gp) => setGlobalPresenceState(gp))
        .catch(() => {});
    };

    refresh();
    const timer = window.setInterval(refresh, 700);
    return () => window.clearInterval(timer);
  }, [nodeStatus?.state, activeSection]);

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

  // Show desktop notification when an incoming file transfer offer arrives while backgrounded.
  useEffect(() => {
    const pending = transfersState?.pendingIncoming ?? [];
    for (const req of pending) {
      if (notifiedTransferIds.current.has(req.transferId)) continue;
      notifiedTransferIds.current.add(req.transferId);

      if (
        typeof document !== "undefined" &&
        document.hidden &&
        typeof Notification !== "undefined" &&
        Notification.permission === "granted"
      ) {
        new Notification("SHADOWSHARE — Incoming File Transfer", {
          body: `${req.fileName} from ${req.peerId.slice(0, 16)}... awaits your approval.`,
        });
      }
    }
  }, [transfersState?.pendingIncoming]);

  const handleStartNode = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await startNetworkNode();
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
      try {
        const pollStartedSeq = syncTrackerRef.current.mutationSeq;
        const latest = await getNetworkNodeStatus();
        commitNodeStatus(latest, {
          isMutation: false,
          pollStartedAtMutationSeq: pollStartedSeq,
        });
      } catch {
        // Ignore secondary status fetch error
      }
    } finally {
      setNetworkActionBusy(false);
    }
  }, [commitNodeStatus]);

  const handleStopNode = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    setNodeStatus((prev) =>
      prev
        ? {
            ...prev,
            discoveryState: "Inactive",
            discoveredPeers: [],
            internetStatus: prev.internetStatus
              ? {
                  ...prev.internetStatus,
                  enabled: false,
                  publicAddresses: [],
                  shareablePeerAddresses: [],
                }
              : prev.internetStatus,
          }
        : prev,
    );
    try {
      const status = await stopNetworkNode();
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setNetworkActionBusy(false);
    }
  }, [commitNodeStatus]);

  const handleStartDiscovery = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await startLocalNetworkDiscovery();
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
      try {
        const pollStartedSeq = syncTrackerRef.current.mutationSeq;
        const latest = await getNetworkNodeStatus();
        commitNodeStatus(latest, {
          isMutation: false,
          pollStartedAtMutationSeq: pollStartedSeq,
        });
      } catch {
        // Ignore secondary status fetch error
      }
    } finally {
      setNetworkActionBusy(false);
    }
  }, [commitNodeStatus]);

  const handleStopDiscovery = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    setNodeStatus((prev) =>
      prev
        ? {
            ...prev,
            discoveryState: "Inactive",
            discoveredPeers: prev.discoveredPeers.filter(
              (p) => (p.discoverySource ?? "LanMdns") !== "LanMdns",
            ),
          }
        : prev,
    );
    try {
      const status = await stopLocalNetworkDiscovery();
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setNetworkActionBusy(false);
    }
  }, [commitNodeStatus]);

  const handleEnableInternet = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await enableInternetConnectivity();
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setNetworkActionBusy(false);
    }
  }, [commitNodeStatus]);

  const handleDisableInternet = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await disableInternetConnectivity();
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setNetworkActionBusy(false);
    }
  }, [commitNodeStatus]);

  const handleConfigureBootstrap = useCallback(
    async (bootstrapAddrs: string[]) => {
      setNetworkActionBusy(true);
      setNetworkError(null);
      beginStatusMutation(syncTrackerRef.current);
      try {
        const status = await configureBootstrapPeers(bootstrapAddrs);
        commitNodeStatus(status, { isMutation: true });
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        setNetworkError(msg);
        throw err;
      } finally {
        setNetworkActionBusy(false);
      }
    },
    [commitNodeStatus],
  );

  const handleLookupInternetPeer = useCallback(
    async (target: string) => {
      setNetworkActionBusy(true);
      setNetworkError(null);
      beginStatusMutation(syncTrackerRef.current);
      try {
        const status = await lookupInternetPeer(target);
        commitNodeStatus(status, { isMutation: true });
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        setNetworkError(msg);
        throw err;
      } finally {
        setNetworkActionBusy(false);
      }
    },
    [commitNodeStatus],
  );

  const handleRefreshInternet = useCallback(async () => {
    setNetworkActionBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await refreshInternetConnectivity();
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setNetworkActionBusy(false);
    }
  }, [commitNodeStatus]);

  const handleConnectPeer = useCallback(async (peerId: string) => {
    setConnectingPeerIds((prev) => ({ ...prev, [peerId]: true }));
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await connectToPeer(peerId);
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
      try {
        const pollStartedSeq = syncTrackerRef.current.mutationSeq;
        const latest = await getNetworkNodeStatus();
        commitNodeStatus(latest, {
          isMutation: false,
          pollStartedAtMutationSeq: pollStartedSeq,
        });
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
  }, [commitNodeStatus]);

  const handleDisconnectPeer = useCallback(async (peerId: string) => {
    setConnectingPeerIds((prev) => ({ ...prev, [peerId]: true }));
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await disconnectFromPeer(peerId);
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setConnectingPeerIds((prev) => {
        const next = { ...prev };
        delete next[peerId];
        return next;
      });
    }
  }, [commitNodeStatus]);

  const handleAcceptRequest = useCallback(async (requestId: string) => {
    setApprovalBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await acceptConnectionRequest(requestId);
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setApprovalBusy(false);
    }
  }, [commitNodeStatus]);

  const handleRejectRequest = useCallback(async (requestId: string) => {
    setApprovalBusy(true);
    setNetworkError(null);
    beginStatusMutation(syncTrackerRef.current);
    try {
      const status = await rejectConnectionRequest(requestId);
      commitNodeStatus(status, { isMutation: true });
    } catch (err) {
      setNetworkError(err instanceof Error ? err.message : String(err));
    } finally {
      setApprovalBusy(false);
    }
  }, [commitNodeStatus]);

  const handlePickFiles = useCallback(async (): Promise<LocalFileInfo[]> => {
    const paths = await pickFilesNative();
    if (paths.length === 0) return [];
    return inspectLocalFiles(paths);
  }, []);

  const handleSendFile = useCallback(async (peerId: string, filePath: string) => {
    setTransferError(null);
    try {
      await sendFileToPeer(peerId, filePath);
      const snapshot = await getTransfersState();
      setTransfersState(snapshot);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      setTransferError(message);
      throw err;
    }
  }, []);

  const handleAcceptIncomingTransfer = useCallback(async (transferId: string) => {
    setTransferActionBusy(true);
    setTransferError(null);
    try {
      const updated = await acceptFileTransfer(transferId);
      const snapshot = await getTransfersState();
      setTransfersState(snapshot);
      setHighlightedTransferId(updated.transferId);
      setActiveSection("downloads");
    } catch (err) {
      setTransferError(err instanceof Error ? err.message : String(err));
      try {
        const latest = await getTransfersState();
        setTransfersState(latest);
      } catch {
        // Ignore secondary refresh error
      }
    } finally {
      setTransferActionBusy(false);
    }
  }, []);

  const handleRejectIncomingTransfer = useCallback(async (transferId: string) => {
    setTransferActionBusy(true);
    setTransferError(null);
    try {
      const updated = await rejectFileTransfer(transferId);
      const snapshot = await getTransfersState();
      setTransfersState(snapshot);
      setHighlightedTransferId(updated.transferId);
      setActiveSection("downloads");
    } catch (err) {
      setTransferError(err instanceof Error ? err.message : String(err));
      try {
        const latest = await getTransfersState();
        setTransfersState(latest);
      } catch {
        // Ignore secondary refresh error
      }
    } finally {
      setTransferActionBusy(false);
    }
  }, []);

  const handleCancelTransfer = useCallback(async (transferId: string) => {
    setTransferActionBusy(true);
    setTransferError(null);
    try {
      const updated = await cancelFileTransfer(transferId);
      const snapshot = await getTransfersState();
      setTransfersState(snapshot);
      setHighlightedTransferId(updated.transferId);
    } catch (err) {
      setTransferError(err instanceof Error ? err.message : String(err));
    } finally {
      setTransferActionBusy(false);
    }
  }, []);

  const handleStartMagnetDownload = useCallback(
    async (magnetUri: string, outputFolder?: string | null) => {
      setTorrentActionBusy(true);
      setTorrentError(null);
      try {
        await startMagnetDownload(magnetUri, outputFolder);
        const snapshot = await getTorrentsState();
        setTorrentsState(snapshot);
        setActiveSection("downloads");
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        setTorrentError(msg);
        throw err;
      } finally {
        setTorrentActionBusy(false);
      }
    },
    [],
  );

  const handleStartTorrentFileDownload = useCallback(
    async (filePath: string, outputFolder?: string | null) => {
      setTorrentActionBusy(true);
      setTorrentError(null);
      try {
        await startTorrentFileDownload(filePath, outputFolder);
        const snapshot = await getTorrentsState();
        setTorrentsState(snapshot);
        setActiveSection("downloads");
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        setTorrentError(msg);
        throw err;
      } finally {
        setTorrentActionBusy(false);
      }
    },
    [],
  );

  const handlePauseTorrent = useCallback(async (id: number) => {
    setTorrentActionBusy(true);
    setTorrentError(null);
    try {
      await pauseTorrent(id);
      const snapshot = await getTorrentsState();
      setTorrentsState(snapshot);
    } catch (err) {
      setTorrentError(err instanceof Error ? err.message : String(err));
    } finally {
      setTorrentActionBusy(false);
    }
  }, []);

  const handleResumeTorrent = useCallback(async (id: number) => {
    setTorrentActionBusy(true);
    setTorrentError(null);
    try {
      await resumeTorrent(id);
      const snapshot = await getTorrentsState();
      setTorrentsState(snapshot);
    } catch (err) {
      setTorrentError(err instanceof Error ? err.message : String(err));
    } finally {
      setTorrentActionBusy(false);
    }
  }, []);

  const handleRemoveTorrent = useCallback(
    async (id: number, deleteFiles: boolean) => {
      setTorrentActionBusy(true);
      setTorrentError(null);
      try {
        await removeTorrent(id, deleteFiles);
        const snapshot = await getTorrentsState();
        setTorrentsState(snapshot);
      } catch (err) {
        setTorrentError(err instanceof Error ? err.message : String(err));
      } finally {
        setTorrentActionBusy(false);
      }
    },
    [],
  );

  const handleSetTorrentSeeding = useCallback(async (enabled: boolean) => {
    setTorrentActionBusy(true);
    setTorrentError(null);
    try {
      const snapshot = await setTorrentSeedingEnabled(enabled);
      setTorrentsState(snapshot);
    } catch (err) {
      setTorrentError(err instanceof Error ? err.message : String(err));
    } finally {
      setTorrentActionBusy(false);
    }
  }, []);

  const handleClearTransferHistory = useCallback(
    async (scope: HistoryCleanupScope, cutoffMs?: number | null) => {
      setTransferActionBusy(true);
      setTransferError(null);
      try {
        await clearTransferHistory(scope, cutoffMs);
        const snapshot = await getTransfersState();
        setTransfersState(snapshot);
      } catch (err) {
        setTransferError(err instanceof Error ? err.message : String(err));
        throw err;
      } finally {
        setTransferActionBusy(false);
      }
    },
    [],
  );

  const handleAddContactRequest = useCallback(
    async (peerId: string, displayName: string | null): Promise<boolean> => {
      setMessagingBusy(true);
      setMessagingError(null);
      try {
        const snapshot = await addContactRequest(peerId, displayName);
        setMessagingState(snapshot);
        getGlobalPresenceState()
          .then((gp) => setGlobalPresenceState(gp))
          .catch(() => {});
        return true;
      } catch (err) {
        setMessagingError(err instanceof Error ? err.message : String(err));
        getGlobalPresenceState()
          .then((gp) => setGlobalPresenceState(gp))
          .catch(() => {});
        return false;
      } finally {
        setMessagingBusy(false);
      }
    },
    [],
  );

  const handleAcceptContactRequest = useCallback(async (peerId: string) => {
    setMessagingBusy(true);
    setMessagingError(null);
    try {
      const snapshot = await acceptContactRequest(peerId);
      setMessagingState(snapshot);
    } catch (err) {
      setMessagingError(err instanceof Error ? err.message : String(err));
    } finally {
      setMessagingBusy(false);
    }
  }, []);

  const handleRejectContactRequest = useCallback(async (peerId: string) => {
    setMessagingBusy(true);
    setMessagingError(null);
    try {
      const snapshot = await rejectContactRequest(peerId);
      setMessagingState(snapshot);
    } catch (err) {
      setMessagingError(err instanceof Error ? err.message : String(err));
    } finally {
      setMessagingBusy(false);
    }
  }, []);

  const handleRemoveContact = useCallback(
    async (peerId: string, deleteHistory: boolean) => {
      setMessagingBusy(true);
      setMessagingError(null);
      try {
        const snapshot = await removeContact(peerId, deleteHistory);
        setMessagingState(snapshot);
      } catch (err) {
        setMessagingError(err instanceof Error ? err.message : String(err));
      } finally {
        setMessagingBusy(false);
      }
    },
    [],
  );

  const handleSendDirectMessage = useCallback(
    async (peerId: string, body: string): Promise<boolean> => {
      setMessagingError(null);
      try {
        const snapshot = await sendDirectMessage(peerId, body);
        setMessagingState(snapshot);
        return true;
      } catch (err) {
        setMessagingError(err instanceof Error ? err.message : String(err));
        getMessagingState()
          .then((snapshot) => setMessagingState(snapshot))
          .catch(() => {});
        return false;
      }
    },
    [],
  );

  const handleMarkConversationRead = useCallback(async (peerId: string) => {
    try {
      const snapshot = await markConversationRead(peerId);
      setMessagingState(snapshot);
    } catch {
      // Non-blocking UI unread clear
    }
  }, []);

  const handleRefreshGlobalPresence = useCallback(async () => {
    setMessagingBusy(true);
    setMessagingError(null);
    try {
      const gp = await refreshGlobalPresence();
      setGlobalPresenceState(gp);
    } catch (err) {
      setMessagingError(err instanceof Error ? err.message : String(err));
    } finally {
      setMessagingBusy(false);
    }
  }, []);

  const handleConnectAcceptedContact = useCallback(async (peerId: string) => {
    setMessagingBusy(true);
    setMessagingError(null);
    try {
      const snapshot = await connectAcceptedContact(peerId);
      setMessagingState(snapshot);
      getGlobalPresenceState()
        .then((gp) => setGlobalPresenceState(gp))
        .catch(() => {});
    } catch (err) {
      setMessagingError(err instanceof Error ? err.message : String(err));
      getGlobalPresenceState()
        .then((gp) => setGlobalPresenceState(gp))
        .catch(() => {});
    } finally {
      setMessagingBusy(false);
    }
  }, []);

  const activePendingRequest = nodeStatus?.pendingConnectionRequests[0] ?? null;
  const activePendingTransfer = transfersState?.pendingIncoming[0] ?? null;
  const incomingQueueCount = transfersState?.pendingIncoming.length ?? 0;

  const renderSection = () => {
    switch (activeSection) {
      case "home":
        return (
          <DashboardPage
            runtimeInfo={runtimeInfo}
            runtimeError={runtimeError}
            identityInfo={identityInfo}
            nodeStatus={nodeStatus}
            transfersState={transfersState}
            networkActionBusy={networkActionBusy}
            networkError={networkError}
            onStartNode={handleStartNode}
            onStopNode={handleStopNode}
            onStartDiscovery={handleStartDiscovery}
            onStopDiscovery={handleStopDiscovery}
            onCancelTransfer={handleCancelTransfer}
            onNavigate={handleSelectSection}
          />
        );
      case "explore":
        return (
          <SendFilesPage
            nodeStatus={nodeStatus}
            transfersState={transfersState}
            torrentsState={torrentsState}
            networkActionBusy={networkActionBusy}
            torrentActionBusy={torrentActionBusy}
            connectingPeerIds={connectingPeerIds}
            networkError={networkError}
            transferError={transferError}
            torrentError={torrentError}
            onStartDiscovery={handleStartDiscovery}
            onStopDiscovery={handleStopDiscovery}
            onConnectPeer={handleConnectPeer}
            onDisconnectPeer={handleDisconnectPeer}
            onPickFiles={handlePickFiles}
            onSendFile={handleSendFile}
            onCancelTransfer={handleCancelTransfer}
            onInspectMagnet={inspectMagnetLink}
            onPickTorrentFile={pickTorrentFileNative}
            onInspectTorrentFile={inspectTorrentFile}
            onPickTorrentDestination={pickTorrentDestinationFolderNative}
            onStartMagnetDownload={handleStartMagnetDownload}
            onStartTorrentFileDownload={handleStartTorrentFileDownload}
            onNavigate={handleSelectSection}
          />
        );
      case "downloads":
        return (
          <DownloadsPage
            transfersState={transfersState}
            torrentsState={torrentsState}
            highlightedTransferId={highlightedTransferId}
            transferActionBusy={transferActionBusy}
            torrentActionBusy={torrentActionBusy}
            transferError={transferError}
            torrentError={torrentError}
            onAcceptIncoming={handleAcceptIncomingTransfer}
            onRejectIncoming={handleRejectIncomingTransfer}
            onCancelTransfer={handleCancelTransfer}
            onPauseTorrent={handlePauseTorrent}
            onResumeTorrent={handleResumeTorrent}
            onRemoveTorrent={handleRemoveTorrent}
            onSetTorrentSeeding={handleSetTorrentSeeding}
            onClearHistory={handleClearTransferHistory}
            onNavigate={handleSelectSection}
          />
        );
      case "messages":
        return (
          <MessagesPage
            nodeStatus={nodeStatus}
            messagingState={messagingState}
            globalPresenceState={globalPresenceState}
            messagingBusy={messagingBusy}
            messagingError={messagingError}
            onAddContactRequest={handleAddContactRequest}
            onAcceptContactRequest={handleAcceptContactRequest}
            onRejectContactRequest={handleRejectContactRequest}
            onRemoveContact={handleRemoveContact}
            onSendDirectMessage={handleSendDirectMessage}
            onConnectAcceptedContact={handleConnectAcceptedContact}
            onRefreshGlobalPresence={handleRefreshGlobalPresence}
            onConfigureBootstrap={handleConfigureBootstrap}
            onMarkConversationRead={handleMarkConversationRead}
            onNavigate={handleSelectSection}
          />
        );
      case "rooms":
        return <PrivateRoomsPage onNavigate={handleSelectSection} />;
      case "channels":
        return <ChannelsPage onNavigate={handleSelectSection} />;
      case "diagnostics":
      case "settings":
        return (
          <SettingsPage
            initialTab={activeSection === "diagnostics" ? "advanced" : "general"}
            runtimeInfo={runtimeInfo}
            nodeStatus={nodeStatus}
            transfersState={transfersState}
            networkActionBusy={networkActionBusy}
            connectingPeerIds={connectingPeerIds}
            networkError={networkError}
            onIdentityUpdated={setIdentityInfo}
            onStartNode={handleStartNode}
            onStopNode={handleStopNode}
            onStartDiscovery={handleStartDiscovery}
            onStopDiscovery={handleStopDiscovery}
            onEnableInternet={handleEnableInternet}
            onDisableInternet={handleDisableInternet}
            onConfigureBootstrap={handleConfigureBootstrap}
            onLookupInternetPeer={handleLookupInternetPeer}
            onRefreshInternet={handleRefreshInternet}
            onConnectPeer={handleConnectPeer}
            onDisconnectPeer={handleDisconnectPeer}
            onNavigate={handleSelectSection}
          />
        );
    }
  };

  return (
    <AppShell
      activeSection={activeSection}
      onSelectSection={handleSelectSection}
      identityInfo={identityInfo}
      nodeStatus={nodeStatus}
      transfersState={transfersState}
      unreadMessagesCount={
        (messagingState?.totalUnreadCount ?? 0) +
        (messagingState?.contacts.filter((c) => c.status === "PendingIncoming")
          .length ?? 0)
      }
    >
      {renderSection()}
      {activePendingRequest ? (
        <ConnectionApprovalModal
          request={activePendingRequest}
          busy={approvalBusy}
          onAccept={handleAcceptRequest}
          onReject={handleRejectRequest}
        />
      ) : activePendingTransfer ? (
        <IncomingTransferModal
          request={activePendingTransfer}
          queueCount={incomingQueueCount}
          error={transferError}
          busy={transferActionBusy}
          onAccept={handleAcceptIncomingTransfer}
          onReject={handleRejectIncomingTransfer}
        />
      ) : null}
    </AppShell>
  );
}

export default App;
