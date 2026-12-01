# SHADOWSHARE — Pop!_OS & Linux Setup Guide

This guide covers building and running **SHADOWSHARE** on **Pop!_OS** (22.04 LTS `jammy` / 24.04 LTS `noble`, Ubuntu-based) for Windows ↔ Linux P2P interoperability.

## 1. Check Pop!_OS / Ubuntu Base Version

```bash
cat /etc/os-release
```

SHADOWSHARE automatically reads `/etc/os-release` (`NAME`, `VERSION_ID`, `UBUNTU_CODENAME`) to report Pop!_OS / Ubuntu base diagnostics when inspecting secure storage.

## 2. Official Tauri 2 Build Dependencies (Pop!_OS / Ubuntu / Debian)

Install the official Tauri 2 Linux prerequisites:

```bash
sudo apt update
sudo apt install -y \
  libwebkit2gtk-4.1-dev \
  build-essential \
  curl \
  wget \
  file \
  libxdo-dev \
  libssl-dev \
  libayatana-appindicator3-dev \
  librsvg2-dev \
  pkg-config
```

## 3. Toolchains (Node.js & Rust)

- **Node.js** (v20+ LTS) and **npm**
- **Rust & Cargo** (`rustup`):
  ```bash
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
  source "$HOME/.cargo/env"
  ```

## 4. D-Bus Session & Secret Service Provider (No Plaintext Fallback)

On Pop!_OS and other Linux distributions, SHADOWSHARE stores its Ed25519 keypair in the **freedesktop.org Secret Service** (`org.freedesktop.secrets`) via `keyring` (`sync-secret-service` + `crypto-rust`). It **never** falls back to plaintext files on disk.

### Verify your D-Bus session and Secret Service provider

1. Check that a user D-Bus session is active:
   ```bash
   echo "$DBUS_SESSION_BUS_ADDRESS"
   ```
   (Or verify `/run/user/$(id -u)/bus` exists.)

2. Check which `org.freedesktop.secrets` provider is registered (do not assume GNOME Keyring is installed—Pop!_OS COSMIC/custom setups may use another provider or none at all):
   ```bash
   busctl --user status org.freedesktop.secrets
   ```
   Or check activatable providers:
   ```bash
   grep -rn "org.freedesktop.secrets" /usr/share/dbus-1/services/ 2>/dev/null
   ```

### If no Secret Service provider is installed or running
Install a Secret Service-compatible keyring (for example `gnome-keyring` + `libsecret-1-0`, or configure KWallet / KeePassXC Secret Service integration):

```bash
sudo apt install -y gnome-keyring libsecret-1-0 dbus-user-session
```

Ensure your keyring is unlocked when logging into your desktop session. If D-Bus or `org.freedesktop.secrets` is unavailable or locked, SHADOWSHARE reports the exact error and refuses to store private keys in plaintext.

## 5. Build, Test, and Run on Pop!_OS

```bash
npm install
cd src-tauri && cargo test && cd ..
npm run tauri dev
```
