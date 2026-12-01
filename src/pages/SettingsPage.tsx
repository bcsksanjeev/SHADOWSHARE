import { useEffect, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { RoomsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import {
  createLocalIdentity,
  getLocalIdentity,
} from "../services/identityService";
import type { PublicIdentityInfo } from "../types/identity";
import type { AppRuntimeInfo } from "../types/system";

interface SettingsPageProps {
  runtimeInfo: AppRuntimeInfo | null;
  onIdentityUpdated?: (info: PublicIdentityInfo) => void;
}

export function SettingsPage({
  runtimeInfo,
  onIdentityUpdated,
}: SettingsPageProps) {
  const [identity, setIdentity] = useState<PublicIdentityInfo | null>(null);
  const [identityError, setIdentityError] = useState<string | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [isCreating, setIsCreating] = useState(false);
  const [copied, setCopied] = useState(false);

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

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Local Identity</h2>
            <p className="card-description">
              Persistent Ed25519 node identity stored in the OS secure keyring.
              Private keys never leave the Rust backend.
            </p>
          </div>
          <StatusBadge label={identityBadge.label} tone={identityBadge.tone} />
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
              title="No local cryptographic identity yet"
              description="Generate a persistent Ed25519 keypair to derive your libp2p Peer ID. Your private key will be stored securely in the OS keyring."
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
                  {identity?.storageStatus ?? "OS Secure Keyring (No identity stored)"}
                </span>
              </div>
            </div>
          </div>
        )}
      </section>

      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Application &amp; Runtime</h2>
            <p className="card-description">
              Verified environment details from the Tauri Rust backend.
            </p>
          </div>
          <StatusBadge label="Stage 2.1" tone="gold" />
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
              {runtimeInfo ? `${runtimeInfo.os} / ${runtimeInfo.arch}` : "Unknown"}
            </span>
          </div>
        </div>
      </section>

      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Upcoming Configuration Modules</h2>
            <p className="card-description">
              Settings below will become interactive as each backend subsystem is
              added.
            </p>
          </div>
        </div>

        <div className="info-list">
          <div className="info-row">
            <span className="info-key">Local Database</span>
            <span className="info-value">
              {runtimeInfo ? runtimeInfo.storageStatus : "Not initialized"} (SQLite)
            </span>
          </div>
          <div className="info-row">
            <span className="info-key">Default Download Directory</span>
            <span className="info-value">Not configured</span>
          </div>
          <div className="info-row">
            <span className="info-key">P2P Transport &amp; Ports</span>
            <span className="info-value">
              {runtimeInfo ? runtimeInfo.p2pStatus : "Not initialized"} (libp2p)
            </span>
          </div>
        </div>
      </section>
    </div>
  );
}
