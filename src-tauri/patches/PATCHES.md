# Local Upstream `librqbit` 9.1.0 Patches

These minimal local patches live under `src-tauri/patches/` and are wired via `[patch.crates-io]` in `src-tauri/Cargo.toml`.

## 1. `librqbit-9.1.0`
- **`src/create_torrent_file.rs`**:
  - Fixed exact-multiple piece hashing bug where `remaining_piece_length` reset to `piece_length` at EOF (`total_size % piece_length == 0`) caused `create_torrent` to append an extra bogus 20-byte empty `SHA1("")` hash to `info.pieces`.
  - Tracked `bytes_in_current_piece` across files instead of per-file `length` so multi-file folders ending with a `0`-byte file still emit the final real piece's SHA-1 hash.
  - Sorted walked directory entries deterministically before hashing and building `info.files`.
- **`src/torrent_state/live/mod.rs`**:
  - Added handling for `Message::Port(dht_port)` in `on_received_message` so BEP-5 DHT Port messages from peers (e.g. qBittorrent) are accepted/logged without dropping the connection.

## 2. `librqbit-peer-protocol-9.1.0`
- **`src/lib.rs`**:
  - Added `MSGID_PORT = 9` and `Message::Port(u16)` serialization/deserialization (`2`-byte big-endian port payload) per BEP-5 instead of returning `UnsupportedMessageId(9)`.

## 3. `librqbit-dht-9.1.0`
- **`src/dht.rs`**:
  - Replaced the overly strict XOR distance threshold (`min_distance_to_announce = 0000ffff...`, matching only 1 in 65,536 nodes) with `should_announce_closest_node` tracking the top `K = 8` closest responding nodes with valid tokens per lookup (refresh window 50s), and increased `max_depth` from `4` to `6`. This ensures newly created torrents actually announce to the closest reachable DHT nodes.

## 4. `librqbit-tracker-comms-9.1.0`
- **`src/tracker_comms.rs`**:
  - Fixed `task_single_tracker_monitor_udp` / `tracker_one_request_udp` to send `EVENT_STARTED` on the first live announce, `EVENT_COMPLETED` at most once when transitioning from incomplete to complete, and `EVENT_NONE (0)` on subsequent periodic re-announces (instead of repeating `EVENT_COMPLETED` on every interval while seeding).
