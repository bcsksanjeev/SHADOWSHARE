import { invoke, isTauri } from "@tauri-apps/api/core";
import type {
  GlobalPresenceSnapshot,
  MessagingSnapshot,
} from "../types/messaging";
import type { NetworkNodeStatus } from "../types/network";

function ensureTauriRuntime(): void {
  if (!isTauri()) {
    throw new Error(
      "Browser preview detected (Tauri WebView runtime unavailable). Open the native SHADOWSHARE desktop window via `npm run tauri dev`.",
    );
  }
}

export async function getMessagingState(): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("get_messaging_state");
}

export async function addContactRequest(
  peerId: string,
  displayName?: string | null,
): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("add_contact_request", {
    peerId,
    displayName: displayName && displayName.trim() ? displayName.trim() : null,
  });
}

export async function acceptContactRequest(
  peerId: string,
): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("accept_contact_request", { peerId });
}

export async function rejectContactRequest(
  peerId: string,
): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("reject_contact_request", { peerId });
}

export async function removeContact(
  peerId: string,
  deleteHistory = false,
): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("remove_contact", {
    peerId,
    deleteHistory,
  });
}

export async function sendDirectMessage(
  peerId: string,
  body: string,
): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("send_direct_message", { peerId, body });
}

export async function markConversationRead(
  peerId: string,
): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("mark_conversation_read", { peerId });
}

export async function startAutoPresence(): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("start_auto_presence");
}

export async function getGlobalPresenceState(): Promise<GlobalPresenceSnapshot> {
  ensureTauriRuntime();
  return invoke<GlobalPresenceSnapshot>("get_global_presence_state");
}

export async function refreshGlobalPresence(): Promise<GlobalPresenceSnapshot> {
  ensureTauriRuntime();
  return invoke<GlobalPresenceSnapshot>("refresh_global_presence");
}

export async function connectAcceptedContact(
  peerId: string,
): Promise<MessagingSnapshot> {
  ensureTauriRuntime();
  return invoke<MessagingSnapshot>("connect_accepted_contact", { peerId });
}
