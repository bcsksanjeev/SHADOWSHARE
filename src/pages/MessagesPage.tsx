import { useEffect, useMemo, useRef, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { MessagesIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus } from "../types/network";
import type { ContactSummary, MessagingSnapshot } from "../types/messaging";

interface MessagesPageProps {
  nodeStatus: NetworkNodeStatus | null;
  messagingState: MessagingSnapshot | null;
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

export function MessagesPage({
  nodeStatus,
  messagingState,
  messagingBusy,
  messagingError,
  onAddContactRequest,
  onAcceptContactRequest,
  onRejectContactRequest,
  onRemoveContact,
  onSendDirectMessage,
  onMarkConversationRead,
  onNavigate,
}: MessagesPageProps) {
  const [activeTab, setActiveTab] = useState<"conversations" | "requests">(
    "conversations",
  );
  const [searchQuery, setSearchQuery] = useState("");
  const [selectedPeerId, setSelectedPeerId] = useState<string | null>(null);
  const [composerText, setComposerText] = useState("");
  const [sendingMessage, setSendingMessage] = useState(false);
  const [localError, setLocalError] = useState<string | null>(null);
  const [copiedPeerId, setCopiedPeerId] = useState(false);

  const [showAddModal, setShowAddModal] = useState(false);
  const [newContactPeerId, setNewContactPeerId] = useState("");
  const [newContactLabel, setNewContactLabel] = useState("");

  const [confirmRemovePeer, setConfirmRemovePeer] = useState<ContactSummary | null>(
    null,
  );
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

  // Auto-select first accepted contact if nothing valid is selected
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

  const selectedMessages = useMemo(() => {
    if (!selectedContact || !messagingState) return [];
    return messagingState.messagesByPeer[selectedContact.peerId] ?? [];
  }, [messagingState, selectedContact]);

  // Clear unread counter whenever viewing a conversation that has unread messages
  useEffect(() => {
    if (selectedContact && selectedContact.unreadCount > 0) {
      void onMarkConversationRead(selectedContact.peerId);
    }
  }, [selectedContact?.peerId, selectedContact?.unreadCount, onMarkConversationRead]);

  // Keep latest message scrolled into view
  useEffect(() => {
    threadEndRef.current?.scrollIntoView({ behavior: "smooth", block: "end" });
  }, [selectedContact?.peerId, selectedMessages.length]);

  const connectedUnaddedPeers = useMemo(() => {
    const existingSet = new Set(
      acceptedContacts.map((c) => c.peerId),
    );
    return (nodeStatus?.connectedPeerDetails ?? []).filter(
      (p) => !existingSet.has(p.peerId),
    );
  }, [nodeStatus?.connectedPeerDetails, acceptedContacts]);

  const handleSelectConversation = (peerId: string) => {
    setSelectedPeerId(peerId);
    setLocalError(null);
    void onMarkConversationRead(peerId);
  };

  const handleSubmitAddContact = async (e: React.FormEvent) => {
    e.preventDefault();
    setLocalError(null);
    const trimmed = newContactPeerId.trim();
    if (!trimmed) {
      setLocalError("Enter a valid SHADOWSHARE Peer ID.");
      return;
    }
    const ok = await onAddContactRequest(
      trimmed,
      newContactLabel.trim() || null,
    );
    if (ok) {
      setNewContactPeerId("");
      setNewContactLabel("");
      setShowAddModal(false);
      setActiveTab("requests");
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
          gridTemplateColumns: "340px minmax(0, 1fr)",
          minHeight: "540px",
        }}
      >
        {/* Left pane: Contacts & Requests */}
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
                Noise-encrypted · Zero relay
              </p>
            </div>
            <button
              type="button"
              className="btn btn-primary"
              style={{ padding: "7px 12px", fontSize: 12.5 }}
              onClick={() => {
                setLocalError(null);
                setShowAddModal(true);
              }}
            >
              + Add Contact
            </button>
          </div>

          <input
            type="text"
            className="form-input"
            placeholder="Filter contacts by Peer ID or label..."
            aria-label="Search conversations"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
          />

          <div style={{ display: "flex", gap: 8 }}>
            <button
              type="button"
              className={`btn ${activeTab === "conversations" ? "btn-primary" : "btn-secondary"}`}
              style={{ flex: 1, padding: "7px 10px", fontSize: 12.5 }}
              onClick={() => setActiveTab("conversations")}
            >
              Conversations ({acceptedContacts.length})
              {(messagingState?.totalUnreadCount ?? 0) > 0 ? (
                <span className="dm-pill-count">
                  {messagingState?.totalUnreadCount}
                </span>
              ) : null}
            </button>
            <button
              type="button"
              className={`btn ${activeTab === "requests" ? "btn-primary" : "btn-secondary"}`}
              style={{ flex: 1, padding: "7px 10px", fontSize: 12.5 }}
              onClick={() => setActiveTab("requests")}
            >
              Requests ({requestContacts.length})
              {incomingRequestCount > 0 ? (
                <span className="dm-pill-count dm-pill-gold">
                  {incomingRequestCount}
                </span>
              ) : null}
            </button>
          </div>

          <div
            style={{
              flex: 1,
              display: "flex",
              flexDirection: "column",
              gap: 8,
              overflowY: "auto",
              maxHeight: "420px",
              paddingRight: 2,
            }}
          >
            {activeTab === "conversations" ? (
              filteredAccepted.length === 0 ? (
                <div style={{ flex: 1, display: "flex", alignItems: "center" }}>
                  <EmptyState
                    icon={<MessagesIcon />}
                    title="No accepted contacts yet"
                    description="Add a peer using their SHADOWSHARE Peer ID. Unknown peers are never trusted automatically."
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
                            title={contact.isOnline ? "Online (Direct)" : "Offline"}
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
                            : "Offline — real-time delivery requires direct link")}
                      </div>
                    </button>
                  );
                })
              )
            ) : filteredRequests.length === 0 ? (
              <div style={{ flex: 1, display: "flex", alignItems: "center" }}>
                <EmptyState
                  icon={<MessagesIcon />}
                  title="No pending requests"
                  description="Incoming contact requests require your explicit approval before direct messages can be received."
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
                  <div className="dm-contact-peer" style={{ wordBreak: "break-all" }}>
                    Verified Peer ID: {req.peerId}
                  </div>
                  <div style={{ display: "flex", gap: 6, marginTop: 6 }}>
                    {req.status === "PendingIncoming" ? (
                      <>
                        <button
                          type="button"
                          className="btn btn-primary"
                          style={{ flex: 1, padding: "6px 10px", fontSize: 12 }}
                          disabled={messagingBusy || !req.isOnline}
                          onClick={() => void onAcceptContactRequest(req.peerId)}
                        >
                          {req.isOnline ? "Accept" : "Offline"}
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
            )}
          </div>
        </section>

        {/* Right pane: Active conversation thread */}
        <section
          className="surface-card"
          style={{
            display: "flex",
            flexDirection: "column",
            justifyContent: "space-between",
            gap: 14,
            minHeight: "540px",
          }}
        >
          {selectedContact ? (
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
                          ? "Online · Direct P2P"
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
                      onClick={() => void handleCopyPeerId(selectedContact.peerId)}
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

              {/* Message List */}
              <div className="dm-message-thread">
                {selectedMessages.length === 0 ? (
                  <EmptyState
                    icon={<MessagesIcon />}
                    title="Verified channel established"
                    description="Messages sent here travel directly over your Noise-encrypted libp2p session and are persisted locally in SQLite. Both peers must be online for real-time delivery."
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
                      {nodeStatus?.state !== "Running"
                        ? "Local network node is stopped. Start your node and connect directly to message this peer."
                        : "Contact is currently offline. SHADOWSHARE delivers messages strictly peer-to-peer in real time with zero offline queuing servers."}
                    </span>
                    <button
                      type="button"
                      className="btn btn-secondary"
                      style={{ padding: "4px 10px", fontSize: 11.5 }}
                      onClick={() => onNavigate("explore")}
                    >
                      Open Explore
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
                        : "Peer is offline — direct P2P delivery requires an active connection"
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
                  title="Select or verify a contact to start messaging"
                  description="All SHADOWSHARE direct messages use Noise encryption, Ed25519 Peer ID authentication, and explicit contact acceptance over direct connections."
                  action={
                    <div style={{ display: "flex", gap: 10 }}>
                      <button
                        type="button"
                        className="btn btn-primary"
                        onClick={() => setShowAddModal(true)}
                      >
                        Add Contact by Peer ID
                      </button>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        onClick={() => onNavigate("explore")}
                      >
                        Discover &amp; Connect Peers
                      </button>
                    </div>
                  }
                />
              </div>

              <div className="info-list">
                <div className="info-item">
                  <div>
                    <div className="info-item-label">Security &amp; Encryption Guarantee</div>
                    <div className="info-item-sub">
                      {messagingState?.securityGuarantee ??
                        "Noise-encrypted in transit with mutual Ed25519 PeerId authentication over direct peer-to-peer TCP links. Never relayed and never sent through central servers."}
                    </div>
                  </div>
                  <StatusBadge label="Direct Noise P2P" tone="gold" />
                </div>
                <div className="info-item">
                  <div>
                    <div className="info-item-label">Local Conversation Persistence</div>
                    <div className="info-item-sub">
                      {messagingState?.storageStatus ?? "SQLite persistent local history"}
                    </div>
                  </div>
                  <StatusBadge label="SQLite Local" tone="purple" />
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
            <h3 className="modal-title">Add SHADOWSHARE Contact</h3>
            <p className="modal-body" style={{ marginTop: 6 }}>
              Send an explicit contact request to an authenticated peer ID. Both
              peers must share a direct libp2p connection and the recipient must
              explicitly accept before messaging starts.
            </p>

            {connectedUnaddedPeers.length > 0 ? (
              <div style={{ marginTop: 14 }}>
                <div
                  style={{
                    fontSize: 11.5,
                    color: "var(--text-secondary)",
                    marginBottom: 6,
                  }}
                >
                  Quick-fill from directly connected peers:
                </div>
                <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
                  {connectedUnaddedPeers.map((peer) => (
                    <button
                      key={peer.peerId}
                      type="button"
                      className="btn btn-secondary"
                      style={{ padding: "4px 10px", fontSize: 11.5 }}
                      onClick={() => setNewContactPeerId(peer.peerId)}
                    >
                      {shortPeerId(peer.peerId)} (Online)
                    </button>
                  ))}
                </div>
              </div>
            ) : null}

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
                  placeholder="e.g. Workstation B"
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
                  {messagingBusy ? "Sending..." : "Send Contact Request"}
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
