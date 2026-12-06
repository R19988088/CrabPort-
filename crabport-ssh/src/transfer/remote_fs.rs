//! Remote filesystem operations with an SFTP → shell fallback.
//!
//! Navigation, delete, rename and mkdir must keep working on hosts without
//! an `sftp` subsystem (SCP-only servers). Each helper below first tries the
//! normal SFTP session; when the subsystem cannot be opened at all, it runs
//! the equivalent POSIX shell command through [`crate::scp_fs`].
//!
//! The fallback is only entered on **connect** failure. Once an SFTP session
//! exists, protocol-level errors (permission denied, missing file, …) are
//! surfaced unchanged instead of being retried through the shell — the shell
//! would give a different, less precise error and could silently succeed
//! where SFTP's stricter semantics are what the caller relies on.

use anyhow::{Result, anyhow};
use crabport_sftp::{CrabPortSftp, FileEntry};

use super::handle::SftpTransferHandle;
use crate::scp_fs::{self, RemoteKind};

/// Open (or take the cached) SFTP session, but only when this connection is
/// known to have a usable subsystem.
///
/// `sftp_available` caches both outcomes in the shared flag: once a server
/// has been found to lack SFTP, later delete/rename/mkdir calls go straight
/// to the shell instead of waiting out the subsystem handshake deadline on
/// every operation. When it succeeds, the session it opened is in the cache
/// and `take_or_open_sftp` hands it back without another handshake.
async fn open_sftp(backend: &SftpTransferHandle) -> Result<crabport_sftp::SftpBackend> {
    if !backend.sftp_available().await {
        return Err(anyhow!("SFTP subsystem unavailable"));
    }
    backend.take_or_open_sftp().await
}

/// Canonicalise a path and list it in one go. Used by the SFTP panel's
/// navigation, which needs both the resolved cwd and the entries.
pub(crate) async fn canonicalize_and_list(
    backend: &SftpTransferHandle,
    path: &str,
) -> Result<(String, Vec<FileEntry>)> {
    match open_sftp(backend).await {
        Ok(session) => {
            let result = async {
                let resolved = session.canonicalize(path).await?;
                let entries = session.read_dir(&resolved).await?;
                Ok::<_, anyhow::Error>((resolved, entries))
            }
            .await;
            match result {
                Ok(value) => {
                    backend.return_sftp(session, Ok(())).await?;
                    Ok(value)
                }
                Err(err) => {
                    let message = format!("remote navigation '{path}' failed: {err}");
                    backend
                        .return_sftp(session, Err(anyhow!(message.clone())))
                        .await
                        .ok();
                    Err(anyhow!(message))
                }
            }
        }
        Err(err) => {
            tracing::info!(
                error = %err,
                "SFTP subsystem unavailable; navigating with shell listing"
            );
            let handle = backend.ssh_handle().await?;
            let guard = handle.lock().await;
            scp_fs::list_dir(&guard, path).await
        }
    }
}

/// List a directory. Used by the recursive fallback when the remote lacks
/// `tar`.
pub(crate) async fn list_dir(backend: &SftpTransferHandle, path: &str) -> Result<Vec<FileEntry>> {
    match open_sftp(backend).await {
        Ok(session) => {
            let result = session.read_dir(path).await;
            match result {
                Ok(entries) => {
                    backend.return_sftp(session, Ok(())).await.ok();
                    Ok(entries)
                }
                Err(err) => {
                    let message = format!("read_dir '{path}' failed: {err}");
                    backend
                        .return_sftp(session, Err(anyhow!(message.clone())))
                        .await
                        .ok();
                    Err(anyhow!(message))
                }
            }
        }
        Err(err) => {
            tracing::info!(
                error = %err,
                "SFTP subsystem unavailable; listing with shell"
            );
            let handle = backend.ssh_handle().await?;
            let guard = handle.lock().await;
            scp_fs::list_dir(&guard, path)
                .await
                .map(|(_resolved, entries)| entries)
        }
    }
}

/// What kind of object a remote path is. Prefers SFTP metadata and falls back
/// to `test -d` / `test -e` on SCP-only hosts.
pub(crate) async fn kind(backend: &SftpTransferHandle, path: &str) -> Result<RemoteKind> {
    match open_sftp(backend).await {
        Ok(session) => {
            let result = session.metadata(path).await;
            match result {
                Ok(meta) => {
                    backend.return_sftp(session, Ok(())).await.ok();
                    Ok(if meta.file_type().is_dir() {
                        RemoteKind::Dir
                    } else {
                        RemoteKind::File
                    })
                }
                Err(err) => {
                    let message = format!("remote stat '{path}' failed: {err}");
                    backend
                        .return_sftp(session, Err(anyhow!(message.clone())))
                        .await
                        .ok();
                    Err(anyhow!(message))
                }
            }
        }
        Err(err) => {
            tracing::info!(
                error = %err,
                "SFTP subsystem unavailable; statting with shell"
            );
            let handle = backend.ssh_handle().await?;
            let guard = handle.lock().await;
            scp_fs::kind(&guard, path).await
        }
    }
}

/// Create a directory. Existing directories are accepted, matching the old
/// SFTP-based behaviour (`create_dir` errors, then a re-stat confirms a dir).
pub(crate) async fn create_dir(backend: &SftpTransferHandle, path: &str) -> Result<()> {
    match open_sftp(backend).await {
        Ok(session) => {
            let created = session.create_dir(path).await;
            if created.is_ok() {
                backend.return_sftp(session, Ok(())).await.ok();
                return Ok(());
            }
            let meta = session.metadata(path).await;
            let already_dir = matches!(meta, Ok(ref m) if m.file_type().is_dir());
            backend.return_sftp(session, Ok(())).await.ok();
            if already_dir {
                return Ok(());
            }
            Err(anyhow!("mkdir '{path}' failed"))
        }
        Err(err) => {
            tracing::info!(
                error = %err,
                "SFTP subsystem unavailable; mkdir with shell"
            );
            let handle = backend.ssh_handle().await?;
            let guard = handle.lock().await;
            scp_fs::create_dir(&guard, path).await
        }
    }
}

/// Rename a remote path. SFTP's `rename` fails when the destination exists;
/// the shell fallback mirrors that instead of silently overwriting.
pub(crate) async fn rename(
    backend: &SftpTransferHandle,
    old_path: &str,
    new_path: &str,
) -> Result<()> {
    match open_sftp(backend).await {
        Ok(session) => {
            let result = session
                .rename(old_path, new_path)
                .await
                .map_err(|err| anyhow!("rename '{old_path}' -> '{new_path}' failed: {err}"));
            backend.return_sftp(session, result).await
        }
        Err(err) => {
            tracing::info!(
                error = %err,
                "SFTP subsystem unavailable; rename with shell"
            );
            let handle = backend.ssh_handle().await?;
            let guard = handle.lock().await;
            scp_fs::rename(&guard, old_path, new_path).await
        }
    }
}
