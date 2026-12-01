use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;

use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt as TokioAsyncReadExt, AsyncWriteExt as TokioAsyncWriteExt};

use super::security::{encode_hex_lower, verify_transfer_integrity};

pub const CHUNK_SIZE: usize = 64 * 1024;
const MAX_TRANSFER_ID_BYTES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamOutcome {
    pub bytes_transferred: u64,
    pub sha256: String,
}

/// Reads the stream header `(transfer_id, expected_file_size)` before checking approval,
/// ensuring unauthorized streams write zero bytes to disk.
pub async fn read_stream_header<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<(String, u64), String> {
    let mut len_buf = [0u8; 4];
    reader
        .read_exact(&mut len_buf)
        .await
        .map_err(|e| format!("Failed reading transfer header length: {e}"))?;
    let id_len = u32::from_be_bytes(len_buf) as usize;
    if id_len == 0 || id_len > MAX_TRANSFER_ID_BYTES {
        return Err("Invalid transfer ID length in stream header.".to_string());
    }

    let mut id_buf = vec![0u8; id_len];
    reader
        .read_exact(&mut id_buf)
        .await
        .map_err(|e| format!("Failed reading transfer ID header: {e}"))?;
    let transfer_id =
        String::from_utf8(id_buf).map_err(|_| "Transfer ID is not valid UTF-8.".to_string())?;

    let mut size_buf = [0u8; 8];
    reader
        .read_exact(&mut size_buf)
        .await
        .map_err(|e| format!("Failed reading expected file size header: {e}"))?;
    let expected_size = u64::from_be_bytes(size_buf);

    Ok((transfer_id, expected_size))
}

/// Streams a local file in bounded 64 KB chunks over `writer` while computing SHA-256.
/// Never loads the entire file into memory.
pub async fn send_file_over_stream<W, F>(
    writer: &mut W,
    transfer_id: &str,
    file_path: &Path,
    expected_size: u64,
    cancel_flag: &Arc<AtomicBool>,
    mut on_progress: F,
) -> Result<StreamOutcome, String>
where
    W: AsyncWrite + Unpin,
    F: FnMut(u64, u64),
{
    let id_bytes = transfer_id.as_bytes();
    if id_bytes.is_empty() || id_bytes.len() > MAX_TRANSFER_ID_BYTES {
        return Err("Invalid transfer ID length.".to_string());
    }

    let mut file = tokio::fs::File::open(file_path)
        .await
        .map_err(|e| format!("Failed to open source file: {e}"))?;

    let meta = file
        .metadata()
        .await
        .map_err(|e| format!("Failed to inspect source file: {e}"))?;
    if meta.len() != expected_size {
        return Err("Source file size changed before streaming started.".to_string());
    }

    writer
        .write_all(&(id_bytes.len() as u32).to_be_bytes())
        .await
        .map_err(|e| format!("Failed writing header length: {e}"))?;
    writer
        .write_all(id_bytes)
        .await
        .map_err(|e| format!("Failed writing transfer ID: {e}"))?;
    writer
        .write_all(&expected_size.to_be_bytes())
        .await
        .map_err(|e| format!("Failed writing file size header: {e}"))?;

    let mut buffer = vec![0u8; CHUNK_SIZE];
    let mut hasher = Sha256::new();
    let mut sent: u64 = 0;
    let started_at = Instant::now();
    let mut last_reported = Instant::now();

    loop {
        if cancel_flag.load(Ordering::Relaxed) {
            let _ = writer.write_all(&[0u8]).await;
            let _ = writer.flush().await;
            let _ = writer.close().await;
            return Err("Transfer cancelled by sender.".to_string());
        }

        let read_bytes = file
            .read(&mut buffer)
            .await
            .map_err(|e| format!("Failed reading source file: {e}"))?;
        if read_bytes == 0 {
            break;
        }

        hasher.update(&buffer[..read_bytes]);
        writer
            .write_all(&buffer[..read_bytes])
            .await
            .map_err(|e| format!("Connection interrupted while sending file: {e}"))?;

        sent = sent.saturating_add(read_bytes as u64);
        if sent > expected_size {
            let _ = writer.write_all(&[0u8]).await;
            let _ = writer.close().await;
            return Err("Source file grew unexpectedly during transfer.".to_string());
        }

        if last_reported.elapsed().as_millis() >= 150 || sent == expected_size {
            let elapsed = started_at.elapsed().as_secs_f64();
            let speed = if elapsed > 0.05 {
                (sent as f64 / elapsed) as u64
            } else {
                0
            };
            on_progress(sent, speed);
            last_reported = Instant::now();
        }
    }

    if sent != expected_size {
        let _ = writer.write_all(&[0u8]).await;
        let _ = writer.close().await;
        return Err(format!(
            "Source file size mismatch during send: expected {expected_size}, read {sent}."
        ));
    }

    let digest = hasher.finalize();
    let sha_hex = encode_hex_lower(&digest);

    writer
        .write_all(&[1u8])
        .await
        .map_err(|e| format!("Failed writing completion marker: {e}"))?;
    writer
        .write_all(&digest)
        .await
        .map_err(|e| format!("Failed writing SHA-256 digest: {e}"))?;
    writer
        .flush()
        .await
        .map_err(|e| format!("Failed flushing file stream: {e}"))?;
    let _ = writer.close().await;

    let elapsed = started_at.elapsed().as_secs_f64();
    let speed = if elapsed > 0.01 {
        (sent as f64 / elapsed) as u64
    } else {
        sent
    };
    on_progress(sent, speed);

    Ok(StreamOutcome {
        bytes_transferred: sent,
        sha256: sha_hex,
    })
}

/// Receives a file into `temp_part_path` in bounded 64 KB chunks, verifies exact size
/// and SHA-256 against the stream trailer, and atomically moves to `final_path`.
/// Cleans up `temp_part_path` on any cancellation, interruption, or integrity failure.
pub async fn receive_file_from_stream<R, F>(
    reader: &mut R,
    expected_size: u64,
    temp_part_path: &Path,
    final_path: &Path,
    cancel_flag: &Arc<AtomicBool>,
    mut on_progress: F,
) -> Result<StreamOutcome, String>
where
    R: AsyncRead + Unpin,
    F: FnMut(u64, u64),
{
    let result = receive_inner(
        reader,
        expected_size,
        temp_part_path,
        final_path,
        cancel_flag,
        &mut on_progress,
    )
    .await;

    if result.is_err() {
        let _ = tokio::fs::remove_file(temp_part_path).await;
    }

    result
}

async fn receive_inner<R, F>(
    reader: &mut R,
    expected_size: u64,
    temp_part_path: &Path,
    final_path: &Path,
    cancel_flag: &Arc<AtomicBool>,
    on_progress: &mut F,
) -> Result<StreamOutcome, String>
where
    R: AsyncRead + Unpin,
    F: FnMut(u64, u64),
{
    if final_path.exists() {
        return Err("Destination file already exists. Refusing to overwrite.".to_string());
    }

    let mut file = tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(temp_part_path)
        .await
        .map_err(|e| format!("Failed creating temporary file: {e}"))?;

    let mut buffer = vec![0u8; CHUNK_SIZE];
    let mut hasher = Sha256::new();
    let mut received: u64 = 0;
    let started_at = Instant::now();
    let mut last_reported = Instant::now();

    while received < expected_size {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err("Transfer cancelled by receiver.".to_string());
        }

        let remaining = (expected_size - received) as usize;
        let to_read = remaining.min(CHUNK_SIZE);
        let n = reader
            .read(&mut buffer[..to_read])
            .await
            .map_err(|e| format!("Connection interrupted while receiving file: {e}"))?;
        if n == 0 {
            return Err(format!(
                "Transfer interrupted prematurely ({received} of {expected_size} bytes received)."
            ));
        }

        hasher.update(&buffer[..n]);
        file.write_all(&buffer[..n])
            .await
            .map_err(|e| format!("Failed writing temporary file: {e}"))?;

        received = received.saturating_add(n as u64);
        if last_reported.elapsed().as_millis() >= 150 || received == expected_size {
            let elapsed = started_at.elapsed().as_secs_f64();
            let speed = if elapsed > 0.05 {
                (received as f64 / elapsed) as u64
            } else {
                0
            };
            on_progress(received, speed);
            last_reported = Instant::now();
        }
    }

    if cancel_flag.load(Ordering::Relaxed) {
        return Err("Transfer cancelled by receiver.".to_string());
    }

    file.flush()
        .await
        .map_err(|e| format!("Failed flushing temporary file: {e}"))?;
    drop(file);

    let mut status_flag = [0u8; 1];
    reader
        .read_exact(&mut status_flag)
        .await
        .map_err(|e| format!("Missing transfer completion trailer: {e}"))?;
    if status_flag[0] != 1 {
        return Err("Transfer was aborted by sender before completion.".to_string());
    }

    let mut sender_digest = [0u8; 32];
    reader
        .read_exact(&mut sender_digest)
        .await
        .map_err(|e| format!("Missing sender SHA-256 verification digest: {e}"))?;

    let actual_digest = hasher.finalize();
    let expected_hex = encode_hex_lower(&sender_digest);
    let actual_hex = encode_hex_lower(&actual_digest);

    verify_transfer_integrity(expected_size, received, &expected_hex, &actual_hex)?;

    if final_path.exists() {
        return Err("Destination file appeared before rename. Refusing to overwrite.".to_string());
    }

    tokio::fs::rename(temp_part_path, final_path)
        .await
        .map_err(|e| format!("Failed finalizing verified file: {e}"))?;

    let elapsed = started_at.elapsed().as_secs_f64();
    let speed = if elapsed > 0.01 {
        (received as f64 / elapsed) as u64
    } else {
        received
    };
    on_progress(received, speed);

    Ok(StreamOutcome {
        bytes_transferred: received,
        sha256: actual_hex,
    })
}

#[cfg(test)]
mod tests {
    use futures::io::Cursor;

    use super::*;

    #[tokio::test]
    async fn streams_small_and_multi_chunk_files_and_verifies_sha256() {
        let dir =
            std::env::temp_dir().join(format!("shadowshare-proto-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let src_path = dir.join("source.bin");
        // > 3 chunks (210 KB) to exercise chunked streaming without loading whole file
        let payload: Vec<u8> = (0..210_000).map(|i| (i % 251) as u8).collect();
        std::fs::write(&src_path, &payload).unwrap();

        let mut wire = Vec::new();
        let cancel = Arc::new(AtomicBool::new(false));
        let send_out = send_file_over_stream(
            &mut wire,
            "tx-stream-1",
            &src_path,
            payload.len() as u64,
            &cancel,
            |_, _| {},
        )
        .await
        .unwrap();

        let mut cursor = Cursor::new(wire);
        let (rx_id, rx_size) = read_stream_header(&mut cursor).await.unwrap();
        assert_eq!(rx_id, "tx-stream-1");
        assert_eq!(rx_size, payload.len() as u64);

        let part_path = dir.join(".rx.sspart");
        let final_path = dir.join("received.bin");
        let recv_out = receive_file_from_stream(
            &mut cursor,
            rx_size,
            &part_path,
            &final_path,
            &cancel,
            |_, _| {},
        )
        .await
        .unwrap();

        assert_eq!(send_out.sha256, recv_out.sha256);
        assert_eq!(std::fs::read(&final_path).unwrap(), payload);
        assert!(!part_path.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn corrupted_hash_cleans_up_temp_file_and_fails() {
        let dir =
            std::env::temp_dir().join(format!("shadowshare-corrupt-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let src_path = dir.join("source.bin");
        let payload = b"authentic-shadowshare-payload".to_vec();
        std::fs::write(&src_path, &payload).unwrap();

        let mut wire = Vec::new();
        let cancel = Arc::new(AtomicBool::new(false));
        send_file_over_stream(
            &mut wire,
            "tx-bad-hash",
            &src_path,
            payload.len() as u64,
            &cancel,
            |_, _| {},
        )
        .await
        .unwrap();

        // Corrupt last byte of SHA-256 trailer
        let last_idx = wire.len() - 1;
        wire[last_idx] ^= 0xFF;

        let mut cursor = Cursor::new(wire);
        let (_, rx_size) = read_stream_header(&mut cursor).await.unwrap();
        let part_path = dir.join(".bad.sspart");
        let final_path = dir.join("bad.bin");

        let err = receive_file_from_stream(
            &mut cursor,
            rx_size,
            &part_path,
            &final_path,
            &cancel,
            |_, _| {},
        )
        .await
        .unwrap_err();

        assert!(err.contains("SHA-256 integrity verification failed"));
        assert!(!part_path.exists());
        assert!(!final_path.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn truncated_stream_cleans_up_temp_file_and_fails() {
        let dir =
            std::env::temp_dir().join(format!("shadowshare-trunc-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let src_path = dir.join("source.bin");
        let payload = vec![42u8; 4096];
        std::fs::write(&src_path, &payload).unwrap();

        let mut wire = Vec::new();
        let cancel = Arc::new(AtomicBool::new(false));
        send_file_over_stream(
            &mut wire,
            "tx-trunc",
            &src_path,
            payload.len() as u64,
            &cancel,
            |_, _| {},
        )
        .await
        .unwrap();

        wire.truncate(wire.len() - 500);
        let mut cursor = Cursor::new(wire);
        let (_, rx_size) = read_stream_header(&mut cursor).await.unwrap();
        let part_path = dir.join(".trunc.sspart");
        let final_path = dir.join("trunc.bin");

        let err = receive_file_from_stream(
            &mut cursor,
            rx_size,
            &part_path,
            &final_path,
            &cancel,
            |_, _| {},
        )
        .await
        .unwrap_err();

        assert!(err.contains("interrupted"));
        assert!(!part_path.exists());
        assert!(!final_path.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn cancellation_aborts_receive_and_cleans_temp_file() {
        let dir =
            std::env::temp_dir().join(format!("shadowshare-cancel-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let src_path = dir.join("source.bin");
        let payload = vec![9u8; 1024];
        std::fs::write(&src_path, &payload).unwrap();

        let mut wire = Vec::new();
        let send_cancel = Arc::new(AtomicBool::new(false));
        send_file_over_stream(
            &mut wire,
            "tx-cancel",
            &src_path,
            payload.len() as u64,
            &send_cancel,
            |_, _| {},
        )
        .await
        .unwrap();

        let mut cursor = Cursor::new(wire);
        let (_, rx_size) = read_stream_header(&mut cursor).await.unwrap();
        let rx_cancel = Arc::new(AtomicBool::new(true));
        let part_path = dir.join(".cancel.sspart");
        let final_path = dir.join("cancel.bin");

        let err = receive_file_from_stream(
            &mut cursor,
            rx_size,
            &part_path,
            &final_path,
            &rx_cancel,
            |_, _| {},
        )
        .await
        .unwrap_err();

        assert!(err.contains("cancelled"));
        assert!(!part_path.exists());
        assert!(!final_path.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
