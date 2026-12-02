import { useEffect, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { RoomsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import { NetworkExplorerPage } from "./NetworkExplorerPage";
import {
  createLocalIdentity,
  getLocalIdentity,
} from "../services/identityService";
import type { PublicIdentityInfo } from "../types/identity";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus } from "../types/network";
import type { AppRuntimeInfo } from "../types/system";
import type { TransfersSnapshot } from "../types/transfer";

export type SettingsTabId = "general" | "identity" | "storage" | "advanced";

interface SettingsPageProps {
  initialTab?: SettingsTabId;
  runtimeInfo: AppRuntimeInfo | null;
  nodeStatus: NetworkNodeStatus | null;
  transfersState: TransfersSnapshot | null;
  networkActionBusy: boolean;
  connectingPeerIds: Record<string, boolean>;
  networkError: string | null;
  onIdentityUpdated?: (info: PublicIdentityInfo) => void;
  onStartNode: () => void;
  onStopNode: () => void;
  onStartDiscovery: () => void;
  onStopDiscovery: () => void;
  onEnableInternet: () => void;
  onDisableInternet: () => void;
  onConfigureBootstrap: (bootstrapAddrs: string[]) => Promise<void>;
  onLookupInternetPeer: (target: string) => Promise<void>;
  onRefreshInternet: () => void;
  onConnectPeer: (peerId: string) => void;
  onDisconnectPeer: (peerId: string) => void;
  onNavigate: (section: NavSectionId) => void;
}

export function SettingsPage({
  initialTab = "general",
  runtimeInfo,
  nodeStatus,
  transfersState,
  networkActionBusy,
  connectingPeerIds,
  networkError,
  onIdentityUpdated,
  onStartNode,
  onStopNode,
  onStartDiscovery,
  onStopDiscovery,
  onEnableInternet,
  onDisableInternet,
  onConfigureBootstrap,
  onLookupInternetPeer,
  onRefreshInternet,
  onConnectPeer,
  onDisconnectPeer,
  onNavigate,
}: SettingsPageProps) {
  const [activeTab, setActiveTab] = useState<SettingsTabId>(initialTab);
  const [identity, setIdentity] = useState<PublicIdentityInfo | null>(null);
  const [identityError, setIdentityError] = useState<string | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [isCreating, setIsCreating] = useState(false);
  const [copied, setCopied] = useState(false);

  useEffect(() => {
    setActiveTab(initialTab);
  }, [initialTab]);

  useEffect(() => {
    let mounted = true;
    setIsLoading(true);

    getLocalIdentity()
      .then((info) => {
        if (mounted) {
          setIdentity(info);
          setIdentityError(null);
          onIdentityUpdated?.(info);
        }
      })
      .catch((err) => {
        if (mounted) {
          setIdentityError(err instanceof Error ? err.message : String(err));
        }
      })
      .finally(() => {
        if (mounted) {
          setIsLoading(false);
        }
      });

    return () => {
      mounted = false;
    };
  }, []);

  const handleCreateIdentity = async () => {
    setIsCreating(true);
    setIdentityError(null);
    try {
      const created = await createLocalIdentity();
      setIdentity(created);
      onIdentityUpdated?.(created);
    } catch (err) {
      setIdentityError(err instanceof Error ? err.message : String(err));
    } finally {
      setIsCreating(false);
    }
  };

  const handleCopyPeerId = async () => {
    if (!identity?.peerId) return;
    try {
      await navigator.clipboard.writeText(identity.peerId);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1800);
    } catch {
      setCopied(false);
    }
  };

  const identityBadge = identityError
    ? { label: "Storage Error", tone: "neutral" as const }
    : isLoading
      ? { label: "Checking...", tone: "neutral" as const }
      : identity?.created
        ? { label: "Active", tone: "purple" as const }
        : { label: "Not Created", tone: "gold" as const };

  const tabs: Array<{ id: SettingsTabId; label: string }> = [
    { id: "general", label: "General" },
    { id: "identity", label: "Identity" },
    { id: "storage", label: "Storage" },
    { id: "advanced", label: "Advanced" },
  ];

  return (
    <div className="stack-lg">
      {/* Settings Section Tabs */}
      <section className="card" style={{ padding: "14px 18px" }}>
        <div
          style={{
            display: "flex",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 12,
          }}
        >
          <div style={{ display: "flex", flexWrap: "wrap", gap: 8 }}>
            {tabs.map((tab) => {
              const active = activeTab === tab.id;
              return (
                <button
                  key={tab.id}
                  type="button"
                  className={active ? "btn btn-primary" : "btn btn-secondary"}
                  style={{ padding: "7px 14px", fontSize: 12.5 }}
                  onClick={() => setActiveTab(tab.id)}
                >
                  {tab.label}
                </button>
              );
            })}
          </div>

          <span style={{ fontSize: 12, color: "var(--text-muted)" }}>
            {activeTab === "advanced"
              ? "Settings → Advanced → Network Diagnostics"
              : `Settings → ${tabs.find((t) => t.id === activeTab)?.label}`}
          </span>
        </div>
      </section>

      {/* General */}
      {activeTab === "general" ? (
        <div className="stack-lg">
          <section className="card">
            <div className="card-header">
              <div>
                <h2 className="card-title">Appearance &amp; Preferences</h2>
                <p className="card-description">
                  Visual theme, startup behavior, and desktop application
                  settings.
                </p>
              </div>
              <StatusBadge label="ShadowGhost Dark" tone="purple" />
            </div>

            <div className="info-list">
              <div className="info-row">
                <span className="info-key">Appearance</span>
                <span className="info-value">
                  Charcoal · Deep Purple · Antique Gold
                </span>
              </div>
              <div className="info-row">
                <span className="info-key">Launch at System Startup</span>
                <StatusBadge label="Managed by OS (Upcoming)" tone="neutral" />
              </div>
              <div className="info-row">
                <span className="info-key">Transfer Consent Prompts</span>
                <StatusBadge label="Always Required" tone="purple" />
              </div>
            </div>
          </section>

          <section className="card">
            <div className="card-header">
              <div>
                <h2 className="card-title">Application &amp; Runtime</h2>
                <p className="card-description">
                  Verified environment details from the desktop core.
                </p>
              </div>
            </div>

            <div className="info-list">
              <div className="info-row">
                <span className="info-key">Product Name</span>
                <span className="info-value">
                  {runtimeInfo ? runtimeInfo.appName : "SHADOWSHARE"}
                </span>
              </div>
              <div className="info-row">
                <span className="info-key">Version</span>
                <span className="info-value">
                  {runtimeInfo ? `v${runtimeInfo.version}` : "0.1.0"}
                </span>
              </div>
              <div className="info-row">
                <span className="info-key">Operating System / Arch</span>
                <span className="info-value">
                  {runtimeInfo
                    ? `${runtimeInfo.os} / ${runtimeInfo.arch}`
                    : "Unknown"}
                </span>
              </div>
            </div>
          </section>
        </div>
      ) : null}

      {/* Identity */}
      {activeTab === "identity" ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Device Identity</h2>
              <p className="card-description">
                Persistent cryptographic identity stored in your operating
                system&apos;s secure keyring. Private keys never leave the Rust
                backend.
              </p>
            </div>
            <StatusBadge
              label={identityBadge.label}
              tone={identityBadge.tone}
            />
          </div>

          {identityError ? (
            <p className="card-description" style={{ color: "#e5989b" }}>
              {identityError}
            </p>
          ) : isLoading ? (
            <p className="card-description">
              Reading local identity from secure storage...
            </p>
          ) : identity?.created ? (
            <div className="info-list">
              <div className="info-row">
                <span className="info-key">Identity Status</span>
                <span className="info-value">Initialized</span>
              </div>

              <div className="info-row">
                <span className="info-key">Peer ID</span>
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    gap: 10,
                    minWidth: 0,
                  }}
                >
                  <span
                    className="info-value"
                    style={{
                      userSelect: "text",
                      wordBreak: "break-all",
                      textAlign: "right",
                    }}
                  >
                    {identity.peerId}
                  </span>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    style={{ padding: "5px 10px", fontSize: 12, flexShrink: 0 }}
                    onClick={handleCopyPeerId}
                  >
                    {copied ? "Copied" : "Copy Peer ID"}
                  </button>
                </div>
              </div>

              <div className="info-row">
                <span className="info-key">Public Key Fingerprint</span>
                <span
                  className="info-value"
                  style={{
                    userSelect: "text",
                    wordBreak: "break-all",
                    textAlign: "right",
                  }}
                >
                  {identity.publicKeyFingerprint}
                </span>
              </div>

              <div className="info-row">
                <span className="info-key">Key Algorithm</span>
                <span className="info-value">{identity.algorithm}</span>
              </div>

              <div className="info-row">
                <span className="info-key">Secure Storage Status</span>
                <span className="info-value">{identity.storageStatus}</span>
              </div>
            </div>
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
              <EmptyState
                icon={<RoomsIcon />}
                title="No device identity created yet"
                description="Generate a persistent cryptographic keypair to identify your device securely. Your private key is stored in the OS keyring."
                action={
                  <button
                    type="button"
                    className="btn btn-primary"
                    onClick={handleCreateIdentity}
                    disabled={isCreating}
                  >
                    {isCreating ? "Creating Identity..." : "Create Identity"}
                  </button>
                }
              />

              <div className="info-list">
                <div className="info-row">
                  <span className="info-key">Key Algorithm</span>
                  <span className="info-value">
                    {identity?.algorithm ?? "Ed25519"}
                  </span>
                </div>
                <div className="info-row">
                  <span className="info-key">Secure Storage Status</span>
                  <span className="info-value">
                    {identity?.storageStatus ??
                      "OS Secure Keyring (No identity stored)"}
                  </span>
                </div>
              </div>
            </div>
          )}
        </section>
      ) : null}

      {/* Storage */}
      {activeTab === "storage" ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Storage &amp; Downloads</h2>
              <p className="card-description">
                Where received files are verified and saved on your computer.
              </p>
            </div>
            <StatusBadge label="Protected Saves" tone="purple" />
          </div>

          <div className="info-list">
            <div className="info-row">
              <span className="info-key">Download Location</span>
              <span
                className="info-value"
                style={{
                  userSelect: "text",
                  wordBreak: "break-all",
                  textAlign: "right",
                }}
              >
                {transfersState?.downloadDir ?? "Default Downloads\\ShadowShare"}
              </span>
            </div>

            <div className="info-row">
              <span className="info-key">Transfer History Database</span>
              <span className="info-value">
                {transfersState?.historyDbStatus ?? "Active"}
              </span>
            </div>

            <div className="info-row">
              <span className="info-key">Integrity Verification</span>
              <StatusBadge label="SHA-256 Required" tone="purple" />
            </div>

            <div className="info-row">
              <span className="info-key">Overwrite &amp; Auto-Run Protection</span>
              <StatusBadge label="Enabled" tone="purple" />
            </div>

            <div className="info-row">
              <span className="info-key">Custom Folder Picker</span>
              <StatusBadge label="Upcoming" tone="neutral" />
            </div>
          </div>
        </section>
      ) : null}

      {/* Advanced -> Network Diagnostics */}
      {activeTab === "advanced" ? (
        <div className="stack-lg">
          <section className="card" style={{ padding: "14px 18px" }}>
            <div className="card-header" style={{ marginBottom: 0 }}>
              <div>
                <h2 className="card-title">Network Diagnostics</h2>
                <p className="card-description">
                  Advanced libp2p controls: Kademlia DHT peer lookup, AutoNAT
                  reachability, Bootstrap helpers, DCUtR NAT traversal,
                  multiaddresses, and connection lifecycle logs.
                </p>
              </div>
              <StatusBadge label="Advanced" tone="gold" />
            </div>
          </section>

          <NetworkExplorerPage
            identityInfo={identity ?? null}
            nodeStatus={nodeStatus}
            networkActionBusy={networkActionBusy}
            connectingPeerIds={connectingPeerIds}
            networkError={networkError}
            onStartNode={onStartNode}
            onStopNode={onStopNode}
            onStartDiscovery={onStartDiscovery}
            onStopDiscovery={onStopDiscovery}
            onEnableInternet={onEnableInternet}
            onDisableInternet={onDisableInternet}
            onConfigureBootstrap={onConfigureBootstrap}
            onLookupInternetPeer={onLookupInternetPeer}
            onRefreshInternet={onRefreshInternet}
            onConnectPeer={onConnectPeer}
            onDisconnectPeer={onDisconnectPeer}
            onNavigate={onNavigate}
          />
        </div>
      ) : null}
    </div>
  );
}
