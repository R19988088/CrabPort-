//! Protocol-agnostic staging transport.
//!
//! Every CrabPort transfer is staged the same way: the payload is compressed
//! (file) or tarred (directory / batch) on the source side, moved as a **single
//! regular file**, then expanded on the destination side. That makes the byte
//! movement a drop-in swap between two wire protocols:
//!
//! - [`Wire::Sftp`] — the existing `russh-sftp` streaming path, which can
//!   compress in flight and parallel-下载 plain files.
//! - [`Wire::Scp`] — the legacy SCP protocol over `ssh exec scp`, see
//!   [`crabport_sftp::scp_send`] / [`crabport_sftp::scp_recv`]. SCP needs the
//!   payload size up front, so this path materialises a local `.gz` before
//!   sending (and a local `.gz` before decompressing on download).
//!
//! [`resolve`] picks the protocol once per transfer:
//!
//! - `[transfer] protocol = "sftp"` → always SFTP;
//! - `"scp"` → always SCP;
//! - `"auto"` (default) → SFTP when the server offers the `sftp` subsystem,
//!   SCP otherwise.
//!
//! The staging archive naming / remote tmp cleanup stays in the callers
//! (`file.rs`, `dir.rs`, `transfer.rs`); this module only moves one file.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use crabport_core::config::TransferProtocol;
use crabport_sftp::{gunzip_to_file, gzip_to_file, local_tmp_path};
use russh::Channel;

use super::handle::SftpTransferHandle;
use super::path::{shell_quote, split_parent_basename};
use russh::client::Msg;

/// Byte progress callback used by both wire protocols. `total` may be 0 when
/// the SFTP path could not stat the staged archive — the UI renders that as
/// an indeterminate bar.
pub(crate) type WireProgress = Arc<dyn Fn(u64, u64) + Send + Sync>;

/// Which protocol a given transfer is using.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wire {
    Sftp,
    Scp,
}

impl Wire {
    /// Whether this transfer runs over the legacy SCP protocol. Used by
    /// logging / UI text; the transfer code itself always matches on the enum.
    #[allow(dead_code)]
    pub(crate) fn is_scp(self) -> bool {
        matches!(self, Self::Scp)
    }
}

/// Resolve the protocol for one transfer from the user setting and, in
/// `auto` mode, from whether the server actually offers SFTP.
///
/// Note that this may open (and cache) an SFTP session as a probe. That is
/// deliberate: the probe result is exactly the session the SFTP path is about
/// to use, so it costs no extra handshake.
pub(crate) async fn resolve(backend: &SftpTransferHandle) -> Wire {
    match crabport_core::config::with(|cfg| cfg.transfer.protocol) {
        TransferProtocol::Sftp => Wire::Sftp,
        TransferProtocol::Scp => Wire::Scp,
        TransferProtocol::Auto => {
            if backend.sftp_available().await {
                Wire::Sftp
            } else {
                Wire::Scp
            }
        }
    }
}

/// Move one local file to `remote_path` over the selected wire.
///
/// `compress_inline` is honored only by SFTP, which can gzip straight into the
/// network stream. SCP has to build a local `.gz` first (the protocol needs
/// the exact byte count in its `C` header), then sends it; the temp file is
/// removed afterwards.
pub(crate) async fn send_staged(
    backend: &SftpTransferHandle,
    wire: Wire,
    local_path: &str,
    remote_path: &str,
    compress_inline: bool,
    progress: Option<WireProgress>,
) -> Result<()> {
    match wire {
        Wire::Sftp => {
            let session = backend.take_or_open_sftp().await?;
            let total = std::fs::metadata(local_path).map(|m| m.len()).unwrap_or(0);
            if let Some(cb) = progress.as_ref() {
                cb(0, total);
            }
            let fixed = progress.as_ref().map(|cb| {
                let cb = cb.clone();
                Arc::new(move |done: u64| cb(done, total)) as Arc<dyn Fn(u64) + Send + Sync>
            });
            let control = backend.control.as_deref();
            let result = if compress_inline {
                session
                    .upload_file_gz(local_path, remote_path, fixed, control)
                    .await
            } else {
                session
                    .upload_file(local_path, remote_path, fixed, control)
                    .await
            };
            if backend.cancelled() {
                // Keep the session alive for a retry: the transfer was
                // interrupted by the user, not by a broken channel.
                backend.return_sftp(session, Ok(())).await.ok();
                return Err(anyhow!("transfer cancelled"));
            }
            backend.return_sftp(session, result).await
        }
        Wire::Scp => {
            if compress_inline {
                let gz = local_tmp_path(".gz");
                let src = local_path.to_string();
                let dst = gz.clone();
                let built =
                    tokio::task::spawn_blocking(move || gzip_to_file(Path::new(&src), &dst))
                        .await
                        .context("scp: compression task panicked")?;
                if let Err(err) = built {
                    let _ = std::fs::remove_file(&gz);
                    return Err(err).context("scp: failed to compress locally");
                }
                let total = std::fs::metadata(&gz).map(|m| m.len()).unwrap_or(0);
                if let Some(cb) = progress.as_ref() {
                    cb(0, total);
                }
                let result = scp_send_to(backend, &gz, remote_path, progress).await;
                let _ = std::fs::remove_file(&gz);
                result
            } else {
                let total = std::fs::metadata(local_path).map(|m| m.len()).unwrap_or(0);
                if let Some(cb) = progress.as_ref() {
                    cb(0, total);
                }
                scp_send_to(backend, Path::new(local_path), remote_path, progress).await
            }
        }
    }
}

/// Move the single file at `remote_path` into `local_path` over the selected
/// wire. `decompress_inline` means the remote file is a gzip stream that
/// should be expanded locally: SFTP does it inside `download_file_gz`, SCP
/// downloads to a local `.gz` then expands it.
pub(crate) async fn recv_staged(
    backend: &SftpTransferHandle,
    wire: Wire,
    remote_path: &str,
    local_path: &str,
    decompress_inline: bool,
    progress: Option<WireProgress>,
) -> Result<()> {
    match wire {
        Wire::Sftp => {
            let session = backend.take_or_open_sftp().await?;
            let total = match session.metadata(remote_path).await {
                Ok(meta) => meta.size.unwrap_or(0),
                Err(err) => {
                    tracing::debug!("SFTP: stat {remote_path} failed before download: {err}");
                    0
                }
            };
            if let Some(cb) = progress.as_ref() {
                cb(0, total);
            }
            let fixed = progress.as_ref().map(|cb| {
                let cb = cb.clone();
                Arc::new(move |done: u64| cb(done, total)) as Arc<dyn Fn(u64) + Send + Sync>
            });
            let control = backend.control.as_deref();
            let result = if decompress_inline {
                session
                    .download_file_gz(remote_path, local_path, fixed, control)
                    .await
            } else {
                session
                    .download_file(remote_path, local_path, fixed, control)
                    .await
            };
            if backend.cancelled() {
                backend.return_sftp(session, Ok(())).await.ok();
                return Err(anyhow!("transfer cancelled"));
            }
            backend.return_sftp(session, result).await
        }
        Wire::Scp => {
            if decompress_inline {
                let gz = local_tmp_path(".gz");
                let gz_str = gz.to_string_lossy().into_owned();
                let result = scp_recv_to(backend, remote_path, &gz_str, progress).await;
                if let Err(err) = result {
                    let _ = std::fs::remove_file(&gz);
                    return Err(err);
                }
                let src = gz.clone();
                let dst = local_path.to_string();
                let decompressed =
                    tokio::task::spawn_blocking(move || gunzip_to_file(&src, Path::new(&dst)))
                        .await
                        .context("scp: decompression task panicked")?;
                let _ = std::fs::remove_file(&gz);
                decompressed.map(|_| ())
            } else {
                scp_recv_to(backend, remote_path, local_path, progress)
                    .await
                    .map(|_| ())
            }
        }
    }
}

/// Start `scp -t` in the destination directory and stream one file into it.
async fn scp_send_to(
    backend: &SftpTransferHandle,
    local_path: &Path,
    remote_path: &str,
    progress: Option<WireProgress>,
) -> Result<()> {
    let (parent, base) = split_parent_basename(remote_path)?;
    let cmd = format!("cd -- {} && exec scp -q -t .", shell_quote(&parent));
    let channel = exec_scp(backend, cmd).await?;
    let local = local_path
        .to_str()
        .ok_or_else(|| anyhow!("scp: local path is not UTF-8: {}", local_path.display()))?
        .to_string();

    let mut stream = channel.into_stream();
    let control = backend.control.as_deref();
    let result = crabport_sftp::scp_send(&mut stream, &local, &base, progress, control).await;
    let _ = tokio::io::AsyncWriteExt::shutdown(&mut stream).await;
    result.map(|_| ())
}

/// Start `scp -f` for one remote file and stream it into `local_path`.
async fn scp_recv_to(
    backend: &SftpTransferHandle,
    remote_path: &str,
    local_path: &str,
    progress: Option<WireProgress>,
) -> Result<(u64, String)> {
    let (parent, base) = split_parent_basename(remote_path)?;
    let cmd = format!(
        "cd -- {} && exec scp -q -f ./{}",
        shell_quote(&parent),
        shell_quote(&base)
    );
    let channel = exec_scp(backend, cmd).await?;
    let mut stream = channel.into_stream();
    let control = backend.control.as_deref();
    let result = crabport_sftp::scp_recv(&mut stream, local_path, progress, control).await;
    let _ = tokio::io::AsyncWriteExt::shutdown(&mut stream).await;
    result
}

/// Open an SSH channel and run `scp` on it. The command is expected to
/// `exec scp` (i.e. `cd … && exec scp …`) so the channel's stdout carries
/// nothing but the SCP protocol stream.
async fn exec_scp(backend: &SftpTransferHandle, command: String) -> Result<Channel<Msg>> {
    let handle = backend.ssh_handle().await?;
    let guard = handle.lock().await;
    let channel = guard
        .channel_open_session()
        .await
        .context("scp: cannot open an SSH channel")?;
    channel
        .exec(true, command)
        .await
        .context("scp: the server refused to run scp")?;
    Ok(channel)
}
