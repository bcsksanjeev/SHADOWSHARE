import { useEffect, useMemo, useRef, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { MessagesIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus } from "../types/network";
import type {
  ContactSummary,
  GlobalOnlinePeerInfo,
  GlobalPeerPresenceStatus,
  GlobalPresenceSnapshot,
  MessagingSnapshot,
} from "../types/messaging";

interface MessagesPageProps {
  nodeStatus: NetworkNodeStatus | null;
  messagingState: MessagingSnapshot | null;
  globalPresenceState: GlobalPresenceSnapshot | null;
  messagingBusy: boolean;
  messagingError: string | null;
  onAddContactRequest: (
    peerId: string,
    displayName: string | null,
  ) => Promise<boolean>;
  onAcceptContactRequest: (peerId: string) => Promise<void>;
  onRejectContactRequest: (peerId: string) => Promise<void>;
  onRemoveContact: (peerId: string, deleteHistory: boolean) => Promise<void>;
  onSendDirectMessage: (peerId: string, body: string) => Promise<boolean>;
  onConnectAcceptedContact: (peerId: string) => Promise<void>;
  onRefreshGlobalPresence: () => Promise<void>;
  onConfigureBootstrap: (bootstrapAddrs: string[]) => Promise<void>;
  onMarkConversationRead: (peerId: string) => Promise<void>;
  onNavigate: (section: NavSectionId) => void;
}

function shortPeerId(peerId: string): string {
  if (peerId.length <= 22) return peerId;
  return `${peerId.slice(0, 12)}...${peerId.slice(-8)}`;
}

function formatClockTime(epochMs: number | null): string {
  if (!epochMs) return "";
  try {
    return new Date(epochMs).toLocaleTimeString([], {
      hour: "2-digit",
      minute: "2-digit",
    });
  } catch {
    return "";
  }
}

function formatRelativeAge(epochMs: number): string {
  const diffSec = Math.max(0, Math.floor((Date.now() - epochMs) / 1000));
  if (diffSec < 10) return "Just now";
  if (diffSec < 60) return `${diffSec}s ago`;
  const mins = Math.floor(diffSec / 60);
  if (mins < 60) return `${mins}m ago`;
  return `${Math.floor(mins / 60)}h ago`;
}

function discoverySourceLabel(source: GlobalOnlinePeerInfo["discoverySource"]): string {
  switch (source) {
    case "LanMdns":
      return "LAN (mDNS)";
    case "InternetDht":
      return "Global Presence / DHT";
    case "Manual":
      return "Direct Peer";
  }
}

function globalStatusTone(
  status: GlobalPeerPresenceStatus,
): "purple" | "gold" | "neutral" {
  switch (status) {
    case "Connected":
      return "purple";
    case "Connecting":
    case "Online":
      return "gold";
    case "Unreachable":
      return "neutral";
  }
}

export function MessagesPage({
  nodeStatus,
  messagingState,
  globalPresenceState,
  messagingBusy,
  messagingError,
  onAddContactRequest,
  onAcceptContactRequest,
  onRejectContactRequest,
  onRemoveContact,
  onSendDirectMessage,
  onConnectAcceptedContact,
  onRefreshGlobalPresence,
  onConfigureBootstrap,
  onMarkConversationRead,
  onNavigate,
}: MessagesPageProps) {
  const [activeTab, setActiveTab] = useState<
    "conversations" | "requests" | "global"
  >("conversations");
  const [searchQuery, setSearchQuery] = useState("");
  const [selectedPeerId, setSelectedPeerId] = useState<string | null>(null);
  const [composerText, setComposerText] = useState("");
  const [sendingMessage, setSendingMessage] = useState(false);
  const [requestingPeerId, setRequestingPeerId] = useState<string | null>(null);
  const [localError, setLocalError] = useState<string | null>(null);
  const [copiedPeerId, setCopiedPeerId] = useState(false);

  const [showAddModal, setShowAddModal] = useState(false);
  const [newContactPeerId, setNewContactPeerId] = useState("");
  const [newContactLabel, setNewContactLabel] = useState("");

  const [showBootstrapBox, setShowBootstrapBox] = useState(false);
  const [bootstrapDraft, setBootstrapDraft] = useState("");
  const [bootstrapNote, setBootstrapNote] = useState<string | null>(null);

  const [confirmRemovePeer, setConfirmRemovePeer] =
    useState<ContactSummary | null>(null);
  const [deleteHistoryOnRemove, setDeleteHistoryOnRemove] = useState(false);

  const threadEndRef = useRef<HTMLDivElement | null>(null);

  const allContacts = messagingState?.contacts ?? [];
  const acceptedContacts = useMemo(
    () => allContacts.filter((c) => c.status === "Accepted"),
    [allContacts],
  );
  const requestContacts = useMemo(
    () =>
      allContacts.filter(
        (c) =>
          c.status === "PendingIncoming" || c.status === "PendingOutgoing",
      ),
    [allContacts],
  );
  const incomingRequestCount = useMemo(
    () => requestContacts.filter((c) => c.status === "PendingIncoming").length,
    [requestContacts],
  );

  const globalPeers = globalPresenceState?.peers ?? [];
  const queryNorm = searchQuery.trim().toLowerCase();

  const filteredAccepted = useMemo(
    () =>
      acceptedContacts.filter((c) => {
        if (!queryNorm) return true;
        return (
          c.peerId.toLowerCase().includes(queryNorm) ||
          (c.displayName ?? "").toLowerCase().includes(queryNorm)
        );
      }),
    [acceptedContacts, queryNorm],
  );

  const filteredRequests = useMemo(
    () =>
      requestContacts.filter((c) => {
        if (!queryNorm) return true;
        return (
          c.peerId.toLowerCase().includes(queryNorm) ||
          (c.displayName ?? "").toLowerCase().includes(queryNorm)
        );
      }),
    [requestContacts, queryNorm],
  );

  const filteredGlobalPeers = useMemo(
    () =>
      globalPeers.filter((p) => {
        if (!queryNorm) return true;
        return (
          p.peerId.toLowerCase().includes(queryNorm) ||
          p.displayLabel.toLowerCase().includes(queryNorm)
        );
      }),
    [globalPeers, queryNorm],
  );

  useEffect(() => {
    if (!showBootstrapBox && nodeStatus?.internetStatus) {
      setBootstrapDraft(
        nodeStatus.internetStatus.configuredBootstrapAddrs.join("\n"),
      );
    }
  }, [showBootstrapBox, nodeStatus?.internetStatus]);

  useEffect(() => {
    if (
      selectedPeerId &&
      acceptedContacts.some((c) => c.peerId === selectedPeerId)
    ) {
      return;
    }
    if (acceptedContacts.length > 0) {
      setSelectedPeerId(acceptedContacts[0].peerId);
    } else {
      setSelectedPeerId(null);
    }
  }, [acceptedContacts, selectedPeerId]);

  const selectedContact = useMemo(
    () =>
      selectedPeerId
        ? acceptedContacts.find((c) => c.peerId === selectedPeerId) ?? null
        : null,
    [acceptedContacts, selectedPeerId],
  );

  const selectedContactGlobalPeer = useMemo(
    () =>
      selectedContact
        ? globalPeers.find((p) => p.peerId === selectedContact.peerId) ?? null
        : null,
    [globalPeers, selectedContact],
  );

  const selectedMessages = useMemo(() => {
    if (!selectedContact || !messagingState) return [];
    return messagingState.messagesByPeer[selectedContact.peerId] ?? [];
  }, [messagingState, selectedContact]);

  useEffect(() => {
    if (selectedContact && selectedContact.unreadCount > 0) {
      void onMarkConversationRead(selectedContact.peerId);
    }
  }, [
    selectedContact?.peerId,
    selectedContact?.unreadCount,
    onMarkConversationRead,
  ]);

  useEffect(() => {
    if (activeTab !== "global") {
      threadEndRef.current?.scrollIntoView({ behavior: "smooth", block: "end" });
    }
  }, [selectedContact?.peerId, selectedMessages.length, activeTab]);

  const handleSelectConversation = (peerId: string) => {
    setSelectedPeerId(peerId);
    setActiveTab("conversations");
    setLocalError(null);
    void onMarkConversationRead(peerId);
  };

  const handleOneClickRequest = async (
    peerId: string,
    label: string | null = null,
  ) => {
    setLocalError(null);
    setRequestingPeerId(peerId);
    const ok = await onAddContactRequest(peerId, label);
    setRequestingPeerId(null);
    if (ok) {
      setShowAddModal(false);
    }
  };

  const handleSubmitAddContact = async (e: React.FormEvent) => {
    e.preventDefault();
    setLocalError(null);
    const trimmed = newContactPeerId.trim();
    if (!trimmed) {
      setLocalError("Enter a valid SHADOWSHARE Peer ID.");
      return;
    }
    await handleOneClickRequest(trimmed, newContactLabel.trim() || null);
  };

  const handleSaveBootstrap = async (e: React.FormEvent) => {
    e.preventDefault();
    setBootstrapNote(null);
    const lines = bootstrapDraft
      .split(/\r?\n/)
      .map((l) => l.trim())
      .filter((l) => l.length > 0);
    try {
      await onConfigureBootstrap(lines);
      await onRefreshGlobalPresence();
      setBootstrapNote("Bootstrap peers saved & directory refresh triggered.");
    } catch (err) {
      setBootstrapNote(err instanceof Error ? err.message : String(err));
    }
  };

  const handleSendMessage = async () => {
    if (!selectedContact || sendingMessage) return;
    const text = composerText;
    if (!text.trim()) return;
    setLocalError(null);
    setSendingMessage(true);
    const ok = await onSendDirectMessage(selectedContact.peerId, text);
    setSendingMessage(false);
    if (ok) {
      setComposerText("");
    }
  };

  const handleCopyPeerId = async (peerId: string) => {
    try {
      await navigator.clipboard.writeText(peerId);
      setCopiedPeerId(true);
      window.setTimeout(() => setCopiedPeerId(false), 1800);
    } catch {
      // Clipboard fallback ignored
    }
  };

  const effectiveError = localError ?? messagingError;

  return (
    <div className="page-grid" style={{ gap: 16 }}>
      {effectiveError ? (
        <div
          className="surface-card"
          style={{
            borderColor: "rgba(218, 108, 122, 0.45)",
            backgroundColor: "rgba(92, 30, 42, 0.25)",
            padding: "10px 14px",
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            gap: 12,
          }}
        >
          <span style={{ fontSize: 12.5, color: "#f6c7cd" }}>
            {effectiveError}
          </span>
          <button
            type="button"
            className="btn btn-secondary"
            style={{ padding: "4px 10px", fontSize: 11.5 }}
            onClick={() => setLocalError(null)}
          >
            Dismiss
          </button>
        </div>
      ) : null}

      <div
        className="split-grid"
        style={{
          gridTemplateColumns: "360px minmax(0, 1fr)",
          minHeight: "560px",
        }}
      >
        {/* Left pane: Contacts, Requests & Global Online Users selector */}
        <section
          className="surface-card"
          style={{ display: "flex", flexDirection: "column", gap: 12 }}
        >
          <div
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 10,
            }}
          >
            <div>
              <h2 className="card-title">Direct Messages</h2>
              <p className="card-subtitle" style={{ marginTop: 2 }}>
                {globalPresenceState?.localPresenceActive
                  ? "Online · Auto-discoverable"
                  : "Presence initializing"}
              </p>
            </div>
            <button
              type="button"
              className="btn btn-primary"
              style={{ padding: "7px 11px", fontSize: 12 }}
              onClick={() => {
                setLocalError(null);
                setShowAddModal(true);
              }}
            >
              + By Peer ID
            </button>
          </div>

          <input
            type="text"
            className="form-input"
            placeholder="Search conversations, requests, or global peers..."
            aria-label="Search conversations or global peers"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
          />

          <div style={{ display: "flex", gap: 6 }}>
            <button
              type="button"
              className={`btn ${activeTab === "conversations" ? "btn-primary" : "btn-secondary"}`}
              style={{ flex: 1, padding: "7px 8px", fontSize: 12 }}
              onClick={() => setActiveTab("conversations")}
            >
              Chats ({acceptedContacts.length})
              {(messagingState?.totalUnreadCount ?? 0) > 0 ? (
                <span className="dm-pill-count">
                  {messagingState?.totalUnreadCount}
                </span>
              ) : null}
            </button>
            <button
              type="button"
              className={`btn ${activeTab === "requests" ? "btn-primary" : "btn-secondary"}`}
              style={{ flex: 1, padding: "7px 8px", fontSize: 12 }}
              onClick={() => setActiveTab("requests")}
            >
              Requests ({requestContacts.length})
              {incomingRequestCount > 0 ? (
                <span className="dm-pill-count dm-pill-gold">
                  {incomingRequestCount}
                </span>
              ) : null}
            </button>
            <button
              type="button"
              className={`btn ${activeTab === "global" ? "btn-primary" : "btn-secondary"}`}
              style={{ flex: 1, padding: "7px 8px", fontSize: 12 }}
              onClick={() => setActiveTab("global")}
            >
              Global ({globalPresenceState?.onlineUserCount ?? 0})
            </button>
          </div>

          <div
            style={{
              flex: 1,
              display: "flex",
              flexDirection: "column",
              gap: 8,
              overflowY: "auto",
              maxHeight: "430px",
              paddingRight: 2,
            }}
          >
            {activeTab === "conversations" ? (
              filteredAccepted.length === 0 ? (
                <div style={{ flex: 1, display: "flex", alignItems: "center" }}>
                  <EmptyState
                    icon={<MessagesIcon />}
                    title="No accepted contacts yet"
                    description="Open the Global tab to discover peers automatically and send a one-click contact request."
                    action={
                      <button
                        type="button"
                        className="btn btn-primary"
                        onClick={() => setActiveTab("global")}
                      >
                        Browse Global Online Users
                      </button>
                    }
                  />
                </div>
              ) : (
                filteredAccepted.map((contact) => {
                  const active = selectedContact?.peerId === contact.peerId;
                  return (
                    <button
                      key={contact.peerId}
                      type="button"
                      className={`dm-contact-row ${active ? "is-selected" : ""}`}
                      onClick={() => handleSelectConversation(contact.peerId)}
                    >
                      <div className="dm-contact-top">
                        <div className="dm-contact-name-wrap">
                          <span
                            className={`dm-presence-dot ${contact.isOnline ? "is-online" : "is-offline"}`}
                            title={
                              contact.isOnline
                                ? "Connected directly"
                                : "Offline locally"
                            }
                          />
                          <span className="dm-contact-name">
                            {contact.displayName || shortPeerId(contact.peerId)}
                          </span>
                        </div>
                        <div className="dm-contact-meta">
                          {contact.unreadCount > 0 ? (
                            <span className="dm-pill-count">
                              {contact.unreadCount}
                            </span>
                          ) : null}
                          <span className="dm-contact-time">
                            {formatClockTime(contact.lastMessageAtMs)}
                          </span>
                        </div>
                      </div>
                      <div className="dm-contact-peer">
                        {shortPeerId(contact.peerId)}
                      </div>
                      <div className="dm-contact-preview">
                        {contact.lastMessagePreview ??
                          (contact.isOnline
                            ? "Ready for direct encrypted messages"
                            : "Offline locally — reconnect when online")}
                      </div>
                    </button>
                  );
                })
              )
            ) : activeTab === "requests" ? (
              filteredRequests.length === 0 ? (
                <div style={{ flex: 1, display: "flex", alignItems: "center" }}>
                  <EmptyState
                    icon={<MessagesIcon />}
                    title="No pending requests"
                    description="Incoming contact requests always require your explicit acceptance before direct messaging starts."
                  />
                </div>
              ) : (
                filteredRequests.map((req) => (
                  <div key={req.peerId} className="dm-request-card">
                    <div className="dm-contact-top">
                      <span className="dm-contact-name">
                        {req.displayName || shortPeerId(req.peerId)}
                      </span>
                      <StatusBadge
                        label={
                          req.status === "PendingIncoming"
                            ? "Incoming"
                            : "Awaiting Peer"
                        }
                        tone={req.status === "PendingIncoming" ? "gold" : "purple"}
                      />
                    </div>
                    <div
                      className="dm-contact-peer"
                      style={{ wordBreak: "break-all" }}
                    >
                      Verified Peer ID: {req.peerId}
                    </div>
                    <div style={{ display: "flex", gap: 6, marginTop: 6 }}>
                      {req.status === "PendingIncoming" ? (
                        <>
                          <button
                            type="button"
                            className="btn btn-primary"
                            style={{ flex: 1, padding: "6px 10px", fontSize: 12 }}
                            disabled={messagingBusy}
                            onClick={() => void onAcceptContactRequest(req.peerId)}
                          >
                            {messagingBusy ? "Connecting..." : "Accept"}
                          </button>
                          <button
                            type="button"
                            className="btn btn-secondary"
                            style={{ flex: 1, padding: "6px 10px", fontSize: 12 }}
                            disabled={messagingBusy}
                            onClick={() => void onRejectContactRequest(req.peerId)}
                          >
                            Reject
                          </button>
                        </>
                      ) : (
                        <button
                          type="button"
                          className="btn btn-secondary"
                          style={{ flex: 1, padding: "6px 10px", fontSize: 12 }}
                          disabled={messagingBusy}
                          onClick={() => void onRemoveContact(req.peerId, false)}
                        >
                          Cancel Request
                        </button>
                      )}
                    </div>
                  </div>
                ))
              )
            ) : (
              <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                <div className="info-item" style={{ padding: "10px 12px" }}>
                  <div>
                    <div className="info-item-label">Global Online Users</div>
                    <div className="info-item-sub">
                      Select a discovered peer in the directory on the right to
                      connect directly and send a contact request.
                    </div>
                  </div>
                  <StatusBadge
                    label={`${globalPresenceState?.onlineUserCount ?? 0} Live`}
                    tone="gold"
                  />
                </div>
                {filteredGlobalPeers.slice(0, 8).map((peer) => (
                  <div
                    key={peer.peerId}
                    className="dm-contact-row"
                    style={{ gap: 5 }}
                  >
                    <div className="dm-contact-top">
                      <span className="dm-contact-name">{peer.displayLabel}</span>
                      <StatusBadge
                        label={peer.status}
                        tone={globalStatusTone(peer.status)}
                      />
                    </div>
                    <div className="dm-contact-peer">
                      {shortPeerId(peer.peerId)}
                    </div>
                    <div style={{ fontSize: 11, color: "var(--text-muted)" }}>
                      {discoverySourceLabel(peer.discoverySource)} · Seen{" "}
                      {formatRelativeAge(peer.lastSeenAtMs)}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </section>

        {/* Right pane: Global Online Users Directory OR Active Conversation Thread */}
        <section
          className="surface-card"
          style={{
            display: "flex",
            flexDirection: "column",
            justifyContent: "space-between",
            gap: 14,
            minHeight: "560px",
          }}
        >
          {activeTab === "global" || (!selectedContact && globalPeers.length > 0) ? (
            <div
              style={{
                display: "flex",
                flexDirection: "column",
                gap: 14,
                flex: 1,
              }}
            >
              {/* Global Online Users Header */}
              <div className="dm-thread-header">
                <div style={{ minWidth: 0, flex: 1 }}>
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      gap: 10,
                      flexWrap: "wrap",
                    }}
                  >
                    <h3 className="card-title" style={{ fontSize: 16 }}>
                      Global Online Users
                    </h3>
                    <StatusBadge
                      label={
                        globalPresenceState
                          ? `${globalPresenceState.onlineUserCount} Measurable Online`
                          : "Checking..."
                      }
                      tone="gold"
                    />
                    <StatusBadge
                      label={
                        globalPresenceState?.localPresenceActive
                          ? "Local Node Online"
                          : "Local Node Offline"
                      }
                      tone={
                        globalPresenceState?.localPresenceActive
                          ? "purple"
                          : "neutral"
                      }
                    />
                  </div>
                  <p className="card-subtitle" style={{ marginTop: 4 }}>
                    Expiring signed peer presence across LAN mDNS, connected
                    peers, and configured Bootstrap/Rendezvous helpers. Zero
                    private info or raw IP addresses shown.
                  </p>
                </div>
                <div style={{ display: "flex", gap: 8, flexShrink: 0 }}>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    style={{ padding: "6px 12px", fontSize: 12 }}
                    onClick={() => setShowBootstrapBox((v) => !v)}
                  >
                    {showBootstrapBox ? "Hide Bootstrap" : "Bootstrap Helpers"}
                  </button>
                  <button
                    type="button"
                    className="btn btn-primary"
                    style={{ padding: "6px 12px", fontSize: 12 }}
                    disabled={messagingBusy}
                    onClick={() => void onRefreshGlobalPresence()}
                  >
                    {messagingBusy ? "Refreshing..." : "Refresh"}
                  </button>
                </div>
              </div>

              {showBootstrapBox ? (
                <form
                  onSubmit={(e) => void handleSaveBootstrap(e)}
                  className="dm-request-card"
                  style={{ gap: 8 }}
                >
                  <div className="info-item-label">
                    Bootstrap / Rendezvous Helper Multiaddresses (Zero Message Relay)
                  </div>
                  <div className="info-item-sub">
                    Add one or more `shadowshare-relay` multiaddresses to publish
                    and discover signed online presence across different internet
                    networks and coordinate NAT hole punching.
                  </div>
                  <textarea
                    className="form-input"
                    rows={2}
                    placeholder="/ip4/<PublicHost>/tcp/4001/p2p/<BootstrapPeerId>"
                    value={bootstrapDraft}
                    onChange={(e) => setBootstrapDraft(e.target.value)}
                  />
                  <div
                    style={{
                      display: "flex",
                      justifyContent: "space-between",
                      alignItems: "center",
                      gap: 10,
                    }}
                  >
                    <span style={{ fontSize: 11.5, color: "var(--gold-main)" }}>
                      {bootstrapNote ??
                        `Connected helpers: ${globalPresenceState?.bootstrapConnectedCount ?? 0} / ${globalPresenceState?.bootstrapConfiguredCount ?? 0}`}
                    </span>
                    <button
                      type="submit"
                      className="btn btn-primary"
                      style={{ padding: "6px 12px", fontSize: 12 }}
                    >
                      Save &amp; Sync
                    </button>
                  </div>
                </form>
              ) : null}

              {/* Honest architecture notice when zero bootstrap helpers are connected */}
              {(globalPresenceState?.bootstrapConnectedCount ?? 0) === 0 ? (
                <div className="dm-offline-banner">
                  <span>
                    {(globalPresenceState?.bootstrapConfiguredCount ?? 0) === 0
                      ? "Internet bootstrap helpers are not configured yet. LAN peers appear automatically via mDNS; cross-network peer discovery requires at least one reachable Bootstrap/Rendezvous helper (`shadowshare-relay`)."
                      : "Waiting to connect to configured Bootstrap/Rendezvous helper(s). LAN peers still appear automatically via mDNS."}
                  </span>
                </div>
              ) : null}

              {/* Global Peer List */}
              <div
                style={{
                  flex: 1,
                  display: "flex",
                  flexDirection: "column",
                  gap: 10,
                  overflowY: "auto",
                  maxHeight: "360px",
                }}
              >
                {filteredGlobalPeers.length === 0 ? (
                  <div style={{ flex: 1, display: "flex", alignItems: "center" }}>
                    <EmptyState
                      icon={<MessagesIcon />}
                      title="No online peers currently detected"
                      description="SHADOWSHARE never invents simulated users. Peers appear here when detected on your local network or via an active global presence directory."
                      action={
                        <button
                          type="button"
                          className="btn btn-secondary"
                          onClick={() => void onRefreshGlobalPresence()}
                        >
                          Refresh Discovery
                        </button>
                      }
                    />
                  </div>
                ) : (
                  filteredGlobalPeers.map((peer) => {
                    const isRequestingThis = requestingPeerId === peer.peerId;
                    const rowStatus: GlobalPeerPresenceStatus = isRequestingThis
                      ? "Connecting"
                      : peer.status;
                    return (
                      <div key={peer.peerId} className="info-item">
                        <div style={{ minWidth: 0, flex: 1 }}>
                          <div
                            style={{
                              display: "flex",
                              alignItems: "center",
                              gap: 8,
                              flexWrap: "wrap",
                            }}
                          >
                            <span
                              className={`dm-presence-dot ${rowStatus === "Connected" || rowStatus === "Online" ? "is-online" : "is-offline"}`}
                            />
                            <span className="info-item-label">
                              {peer.displayLabel}
                            </span>
                            <StatusBadge
                              label={rowStatus}
                              tone={globalStatusTone(rowStatus)}
                            />
                            <StatusBadge
                              label={discoverySourceLabel(peer.discoverySource)}
                              tone="neutral"
                            />
                          </div>
                          <div
                            className="dm-contact-peer"
                            style={{ marginTop: 4, wordBreak: "break-all" }}
                          >
                            {peer.peerId}
                          </div>
                          <div className="info-item-sub" style={{ marginTop: 4 }}>
                            {peer.statusDetail} · Last seen{" "}
                            {formatRelativeAge(peer.lastSeenAtMs)}
                          </div>
                        </div>

                        <div style={{ display: "flex", gap: 6, flexShrink: 0 }}>
                          {peer.contactStatus === "Accepted" ? (
                            <button
                              type="button"
                              className="btn btn-primary"
                              style={{ padding: "7px 12px", fontSize: 12 }}
                              onClick={() => handleSelectConversation(peer.peerId)}
                            >
                              Open Chat
                            </button>
                          ) : peer.contactStatus === "PendingOutgoing" ? (
                            <StatusBadge label="Request Sent" tone="purple" />
                          ) : peer.contactStatus === "PendingIncoming" ? (
                            <button
                              type="button"
                              className="btn btn-primary"
                              style={{ padding: "7px 12px", fontSize: 12 }}
                              onClick={() => setActiveTab("requests")}
                            >
                              Review Request
                            </button>
                          ) : (
                            <button
                              type="button"
                              className="btn btn-primary"
                              style={{ padding: "7px 12px", fontSize: 12 }}
                              disabled={messagingBusy || isRequestingThis}
                              onClick={() =>
                                void handleOneClickRequest(peer.peerId, null)
                              }
                            >
                              {isRequestingThis
                                ? "Connecting..."
                                : "Send Request"}
                            </button>
                          )}
                        </div>
                      </div>
                    );
                  })
                )}
              </div>

              <div
                style={{
                  fontSize: 11.5,
                  color: "var(--text-muted)",
                  borderTop: "1px solid var(--border-subtle)",
                  paddingTop: 10,
                }}
              >
                {globalPresenceState?.natLimitationNote ??
                  "Direct P2P only: discovery never relays private chats or files. Peers behind symmetric NAT or CGNAT may report Unreachable."}
              </div>
            </div>
          ) : selectedContact ? (
            <>
              {/* Conversation Header */}
              <div className="dm-thread-header">
                <div style={{ minWidth: 0, flex: 1 }}>
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      gap: 10,
                      flexWrap: "wrap",
                    }}
                  >
                    <h3 className="card-title" style={{ fontSize: 16 }}>
                      {selectedContact.displayName ||
                        shortPeerId(selectedContact.peerId)}
                    </h3>
                    <StatusBadge
                      label={
                        selectedContact.isOnline
                          ? "Connected · Direct P2P"
                          : selectedContactGlobalPeer
                            ? "Online (Reconnect Required)"
                            : "Offline"
                      }
                      tone={selectedContact.isOnline ? "purple" : "neutral"}
                    />
                    {selectedContact.peerIdentityVerified ? (
                      <StatusBadge label="Ed25519 Verified" tone="gold" />
                    ) : null}
                  </div>
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      gap: 8,
                      marginTop: 4,
                      flexWrap: "wrap",
                    }}
                  >
                    <code className="dm-peer-code">
                      {selectedContact.peerId}
                    </code>
                    <button
                      type="button"
                      className="btn btn-secondary"
                      style={{ padding: "2px 8px", fontSize: 11 }}
                      onClick={() =>
                        void handleCopyPeerId(selectedContact.peerId)
                      }
                    >
                      {copiedPeerId ? "Copied" : "Copy Peer ID"}
                    </button>
                  </div>
                  <div
                    style={{
                      fontSize: 11.5,
                      color: "var(--text-muted)",
                      marginTop: 4,
                    }}
                  >
                    {selectedContact.transportSecurity}
                  </div>
                </div>
                <div style={{ display: "flex", gap: 8 }}>
                  {!selectedContact.isOnline && selectedContactGlobalPeer ? (
                    <button
                      type="button"
                      className="btn btn-primary"
                      style={{ padding: "6px 12px", fontSize: 12 }}
                      disabled={messagingBusy}
                      onClick={() =>
                        void onConnectAcceptedContact(selectedContact.peerId)
                      }
                    >
                      {messagingBusy ? "Connecting..." : "Reconnect Direct"}
                    </button>
                  ) : null}
                  <button
                    type="button"
                    className="btn btn-secondary"
                    style={{ padding: "6px 12px", fontSize: 12 }}
                    disabled={messagingBusy}
                    onClick={() => {
                      setDeleteHistoryOnRemove(false);
                      setConfirmRemovePeer(selectedContact);
                    }}
                  >
                    Remove Contact
                  </button>
                </div>
              </div>

              {/* Message List */}
              <div className="dm-message-thread">
                {selectedMessages.length === 0 ? (
                  <EmptyState
                    icon={<MessagesIcon />}
                    title="Verified channel established"
                    description="Messages sent here travel directly over your Noise-encrypted libp2p session and are persisted locally in SQLite."
                  />
                ) : (
                  selectedMessages.map((msg) => {
                    const isOutbound = msg.direction === "Outbound";
                    return (
                      <div
                        key={msg.messageId}
                        className={`dm-bubble-row ${isOutbound ? "is-outbound" : "is-inbound"}`}
                      >
                        <div
                          className={`dm-bubble ${isOutbound ? "is-outbound" : "is-inbound"}`}
                        >
                          <div className="dm-bubble-body">{msg.body}</div>
                          <div className="dm-bubble-meta">
                            <span>{formatClockTime(msg.sentAtMs)}</span>
                            {isOutbound ? (
                              <span
                                className={`dm-status-${msg.deliveryStatus.toLowerCase()}`}
                              >
                                ·{" "}
                                {msg.deliveryStatus === "Sending"
                                  ? "Sending..."
                                  : msg.deliveryStatus === "Delivered"
                                    ? "Delivered"
                                    : `Failed${msg.errorReason ? `: ${msg.errorReason}` : ""}`}
                              </span>
                            ) : (
                              <span>· Verified Peer</span>
                            )}
                          </div>
                        </div>
                      </div>
                    );
                  })
                )}
                <div ref={threadEndRef} />
              </div>

              {/* Offline warning + Composer */}
              <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                {!selectedContact.isOnline ? (
                  <div className="dm-offline-banner">
                    <span>
                      {selectedContactGlobalPeer
                        ? "This contact is online in Global Presence without an active direct link. Click Reconnect Direct above to resume chatting."
                        : "Contact is offline. SHADOWSHARE delivers direct messages strictly peer-to-peer in real time with zero offline queuing servers."}
                    </span>
                    <button
                      type="button"
                      className="btn btn-secondary"
                      style={{ padding: "4px 10px", fontSize: 11.5 }}
                      onClick={() => setActiveTab("global")}
                    >
                      Global Users
                    </button>
                  </div>
                ) : null}

                <div className="dm-composer-box">
                  <textarea
                    className="dm-composer-input"
                    rows={2}
                    placeholder={
                      selectedContact.isOnline
                        ? "Write a direct encrypted message... (Enter to send, Shift+Enter for newline)"
                        : "Direct connection required for real-time delivery"
                    }
                    disabled={!selectedContact.isOnline || sendingMessage}
                    value={composerText}
                    onChange={(e) => setComposerText(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter" && !e.shiftKey) {
                        e.preventDefault();
                        void handleSendMessage();
                      }
                    }}
                  />
                  <div className="dm-composer-actions">
                    <div style={{ display: "flex", gap: 6 }}>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "6px 10px", fontSize: 11.5, opacity: 0.55 }}
                        disabled
                        title="File & magnet link attachments arrive in Stage 07B"
                      >
                        Attach File (Stage 07B)
                      </button>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "6px 10px", fontSize: 11.5, opacity: 0.55 }}
                        disabled
                        title="Direct magnet link sharing arrives in Stage 07B"
                      >
                        Share Magnet (Stage 07B)
                      </button>
                    </div>
                    <button
                      type="button"
                      className="btn btn-primary"
                      style={{ padding: "8px 18px" }}
                      disabled={
                        !selectedContact.isOnline ||
                        sendingMessage ||
                        composerText.trim().length === 0
                      }
                      onClick={() => void handleSendMessage()}
                    >
                      {sendingMessage ? "Sending..." : "Send"}
                    </button>
                  </div>
                </div>
              </div>
            </>
          ) : (
            <div
              style={{
                flex: 1,
                display: "flex",
                flexDirection: "column",
                justifyContent: "space-between",
                gap: 16,
              }}
            >
              <div
                style={{
                  flex: 1,
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "center",
                }}
              >
                <EmptyState
                  icon={<MessagesIcon />}
                  title="Discover online peers or add by Peer ID"
                  description="Open Global Users to send a one-click contact request to any discovered peer, or enter a SHADOWSHARE Peer ID directly."
                  action={
                    <div style={{ display: "flex", gap: 10 }}>
                      <button
                        type="button"
                        className="btn btn-primary"
                        onClick={() => setActiveTab("global")}
                      >
                        Open Global Online Users
                      </button>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        onClick={() => setShowAddModal(true)}
                      >
                        Add by Peer ID
                      </button>
                    </div>
                  }
                />
              </div>

              <div className="info-list">
                <div className="info-item">
                  <div>
                    <div className="info-item-label">
                      Security &amp; Encryption Guarantee
                    </div>
                    <div className="info-item-sub">
                      {messagingState?.securityGuarantee ??
                        "Noise-encrypted in transit with mutual Ed25519 PeerId authentication over direct peer-to-peer TCP links. Never relayed and never sent through central servers."}
                    </div>
                  </div>
                  <StatusBadge label="Direct Noise P2P" tone="gold" />
                </div>
                <div className="info-item">
                  <div>
                    <div className="info-item-label">
                      Explore &amp; Network Diagnostics
                    </div>
                    <div className="info-item-sub">
                      Manage LAN discovery, NAT reachability checks, and
                      bootstrap helpers in Settings or Explore.
                    </div>
                  </div>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    style={{ padding: "5px 10px", fontSize: 11.5 }}
                    onClick={() => onNavigate("diagnostics")}
                  >
                    Diagnostics
                  </button>
                </div>
              </div>
            </div>
          )}
        </section>
      </div>

      {/* Add Contact Modal */}
      {showAddModal ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal-card">
            <h3 className="modal-title">Send Contact Request by Peer ID</h3>
            <p className="modal-body" style={{ marginTop: 6 }}>
              SHADOWSHARE will resolve available routes, establish an
              authenticated direct Noise connection automatically, and deliver
              your contact request.
            </p>

            <form
              onSubmit={(e) => void handleSubmitAddContact(e)}
              style={{
                display: "flex",
                flexDirection: "column",
                gap: 12,
                marginTop: 14,
              }}
            >
              <div>
                <label
                  htmlFor="dm-peer-id-input"
                  style={{
                    display: "block",
                    fontSize: 12,
                    color: "var(--text-secondary)",
                    marginBottom: 5,
                  }}
                >
                  Remote Peer ID (Ed25519)
                </label>
                <input
                  id="dm-peer-id-input"
                  type="text"
                  className="form-input"
                  placeholder="12D3KooW..."
                  value={newContactPeerId}
                  onChange={(e) => setNewContactPeerId(e.target.value)}
                  autoFocus
                />
              </div>

              <div>
                <label
                  htmlFor="dm-label-input"
                  style={{
                    display: "block",
                    fontSize: 12,
                    color: "var(--text-secondary)",
                    marginBottom: 5,
                  }}
                >
                  Local Contact Nickname (optional)
                </label>
                <input
                  id="dm-label-input"
                  type="text"
                  className="form-input"
                  placeholder="e.g. Studio Node"
                  value={newContactLabel}
                  onChange={(e) => setNewContactLabel(e.target.value)}
                />
              </div>

              <div
                style={{
                  display: "flex",
                  justifyContent: "flex-end",
                  gap: 10,
                  marginTop: 6,
                }}
              >
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={() => setShowAddModal(false)}
                >
                  Cancel
                </button>
                <button
                  type="submit"
                  className="btn btn-primary"
                  disabled={messagingBusy}
                >
                  {messagingBusy ? "Connecting..." : "Connect & Send Request"}
                </button>
              </div>
            </form>
          </div>
        </div>
      ) : null}

      {/* Confirm Remove Contact Modal */}
      {confirmRemovePeer ? (
        <div className="modal-backdrop" role="dialog" aria-modal="true">
          <div className="modal-card">
            <h3 className="modal-title">Remove Contact?</h3>
            <p className="modal-body" style={{ marginTop: 8 }}>
              Removing{" "}
              <strong>
                {confirmRemovePeer.displayName ||
                  shortPeerId(confirmRemovePeer.peerId)}
              </strong>{" "}
              revokes direct messaging trust immediately. Future messages from
              this Peer ID will be rejected until a new contact request is
              accepted.
            </p>
            <label
              style={{
                display: "flex",
                alignItems: "center",
                gap: 8,
                marginTop: 14,
                fontSize: 12.5,
                color: "var(--text-secondary)",
                cursor: "pointer",
              }}
            >
              <input
                type="checkbox"
                checked={deleteHistoryOnRemove}
                onChange={(e) => setDeleteHistoryOnRemove(e.target.checked)}
              />
              Also delete local SQLite message history for this contact
            </label>
            <div
              style={{
                display: "flex",
                justifyContent: "flex-end",
                gap: 10,
                marginTop: 18,
              }}
            >
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => setConfirmRemovePeer(null)}
              >
                Keep Contact
              </button>
              <button
                type="button"
                className="btn btn-primary"
                disabled={messagingBusy}
                onClick={() => {
                  const target = confirmRemovePeer.peerId;
                  const erase = deleteHistoryOnRemove;
                  setConfirmRemovePeer(null);
                  void onRemoveContact(target, erase);
                }}
              >
                Remove Contact
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </div>
  );
}
