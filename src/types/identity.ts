export interface PublicIdentityInfo {
  peerId: string | null;
  publicKey: string | null;
  publicKeyFingerprint: string | null;
  algorithm: string;
  identityType: string;
  created: boolean;
  storageStatus: string;
}
