use std::path::PathBuf;

use crabport_sftp::{build_tar_gz, local_tmp_path, unpack_tar_gz, validate_gzip};
use crabport_terminal::terminal::{SftpTransferKind, SftpTransferStage};

use super::file::{sftp_download_file_impl, sftp_upload_file_impl};
use super::handle::SftpTransferHandle;
use super::path::{join_remote_path, remote_tmp_path, shell_quote, split_parent_basename};
use super::remote_fs;
use super::wire;
use crate::monitor::exec_with_status;

/// Conventional shell exit code for "command not found". Used to detect
/// when the remote lacks `tar` so we can fall back to recursive transfers.
const EXIT_COMMAND_NOT_FOUND: u32 = 127;

/// Download a remote directory into `local_path`.
///
/// Primary path: `tar czf` remotely → move the `.tar.gz` with the selected
/// wire protocol → client-side unpack.
///
/// Fallback: if the remote `tar` is missing (exit 127), recurse per file
/// (SFTP or SCP depending on availability).
pub(crate) async fn sftp_download_dir_impl(
    backend: &SftpTransferHandle,
    remote_path: &str,
    local_path: &str,
) -> anyhow::Result<()> {
    match sftp_download_dir_via_tar(backend, remote_path, local_path).await {
        Ok(()) => Ok(()),
        Err(e) if e.downcast_ref::<RemoteCommandNotFound>().is_some() => {
            tracing::warn!(
                "transfer download: remote tar unavailable, falling back to recursive transfer ({e})"
            );
            sftp_download_dir_recursive(backend, remote_path, local_path).await
        }
        Err(e) => Err(e),
    }
}

/// Upload a local directory to `remote_path`.
///
/// Primary path: client `tar+gz` → move the `.tar.gz` remotely → `tar xzf`.
/// Fallback: if the remote `tar` is missing (exit 127), recurse per file.
pub(crate) async fn sftp_upload_dir_impl(
    backend: &SftpTransferHandle,
    local_path: &str,
    remote_path: &str,
) -> anyhow::Result<()> {
    match sftp_upload_dir_via_tar(backend, local_path, remote_path).await {
        Ok(()) => Ok(()),
        Err(e) if e.downcast_ref::<RemoteCommandNotFound>().is_some() => {
            tracing::warn!(
                "transfer upload: remote tar unavailable, falling back to recursive transfer ({e})"
            );
            sftp_upload_dir_recursive(backend, local_path, remote_path).await
        }
        Err(e) => Err(e),
    }
}

/// Marker error type for "the remote shell reported command not found",
/// used to trigger the recursive fallback. We implement `Error` manually
/// (rather than pulling in `thiserror`) so the dependency surface stays
/// minimal.
#[derive(Debug)]
pub(crate) struct RemoteCommandNotFound(pub String);

impl std::fmt::Display for RemoteCommandNotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "remote command not found (exit 127): {}", self.0)
    }
}

impl std::error::Error for RemoteCommandNotFound {}

/// Directory download via remote `tar czf` + client unpack.
async fn sftp_download_dir_via_tar(
    backend: &SftpTransferHandle,
    remote_path: &str,
    local_path: &str,
) -> anyhow::Result<()> {
    let wire = wire::resolve(backend).await;
    let tmp = remote_tmp_path();

    // Split remote_path into parent + basename so we can run
    // `tar czf tmp -C <parent> <basename>`, which packs the directory
    // without its absolute path prefix.
    let (remote_parent, remote_base) = split_parent_basename(remote_path)?;

    // 1. Compress the remote directory into a tmp .tar.gz.
    backend
        .emit_progress(
            SftpTransferKind::Download,
            SftpTransferStage::Compress,
            remote_path,
        )
        .await;
    let ssh = backend.ssh_handle().await?;
    let h = ssh.lock().await;
    let cmd = format!(
        "tar czf {tmp_q} -C {parent_q} {base_q} && printf ok",
        tmp_q = shell_quote(&tmp),
        parent_q = shell_quote(&remote_parent),
        base_q = shell_quote(&remote_base),
    );
    tracing::info!("transfer download dir: tar czf cmd={cmd} wire={wire:?}");
    let (code, out) = exec_with_status(&h, &cmd).await;
    drop(h);
    if code == EXIT_COMMAND_NOT_FOUND {
        return Err(RemoteCommandNotFound(out).into());
    }
    if code != 0 || !out.ends_with("ok") {
        return Err(anyhow::anyhow!(
            "remote tar czf failed (exit {code}): {out}"
        ));
    }

    // 2. Move the archive with the selected protocol.
    let local_archive = local_tmp_path(".tar.gz");
    let archive_str = local_archive.to_string_lossy().into_owned();
    let progress = backend.make_progress_cb(
        SftpTransferKind::Download,
        SftpTransferStage::Transfer,
        local_path.to_string(),
    );
    let mut result =
        wire::recv_staged(backend, wire, &tmp, &archive_str, false, Some(progress)).await;

    // 3. Validate + unpack locally. The archive's top-level entry is the
    //    remote basename, so unpack into `local_path`'s parent to avoid one
    //    extra nesting level.
    if result.is_ok() {
        let unpack_dir = std::path::Path::new(local_path)
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        let archive = local_archive.clone();
        let unpacked = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            validate_gzip(&archive)?;
            unpack_tar_gz(&archive, &unpack_dir)
        })
        .await
        .unwrap_or_else(|join_err| Err(anyhow::anyhow!("unpack task failed: {join_err}")));
        if let Err(err) = unpacked {
            tracing::warn!("transfer download dir: unpack failed: {err:#}");
            result = Err(err);
        }
    }

    // 4. Always remove the local archive and the remote tmp.
    let _ = std::fs::remove_file(&local_archive);
    backend
        .emit_progress(SftpTransferKind::Download, SftpTransferStage::CleanUp, &tmp)
        .await;
    let h = ssh.lock().await;
    let _ = exec_with_status(&h, &format!("rm -f -- {}", shell_quote(&tmp))).await;
    result
}

/// Directory upload via client `tar+gz` + remote `tar xzf`.
async fn sftp_upload_dir_via_tar(
    backend: &SftpTransferHandle,
    local_path: &str,
    remote_path: &str,
) -> anyhow::Result<()> {
    let wire = wire::resolve(backend).await;
    let tmp = remote_tmp_path();

    // The archive's top-level entry is the remote basename so that
    // `tar xzf tmp -C <remote_parent>` extracts to `<remote_parent>/<remote_base>`.
    let (remote_parent, remote_base) = split_parent_basename(remote_path)?;

    // 1. Build the tar.gz locally — `tar` is blocking, keep it off the
    //    async runtime.
    backend
        .emit_progress(
            SftpTransferKind::Upload,
            SftpTransferStage::Compress,
            local_path,
        )
        .await;
    let local_archive = local_tmp_path(".tar.gz");
    let archive_for_task = local_archive.clone();
    let source = local_path.to_string();
    let archive_name = remote_base.clone();
    let built = tokio::task::spawn_blocking(move || {
        build_tar_gz(&source, &archive_name, &archive_for_task)
    })
    .await
    .unwrap_or_else(|join_err| Err(anyhow::anyhow!("tar task failed: {join_err}")));
    if let Err(err) = built {
        let _ = std::fs::remove_file(&local_archive);
        return Err(err);
    }

    // 2. Move the archive to the remote tmp.
    let progress = backend.make_progress_cb(
        SftpTransferKind::Upload,
        SftpTransferStage::Transfer,
        local_path.to_string(),
    );
    let archive_str = local_archive.to_string_lossy().into_owned();
    let upload_result =
        wire::send_staged(backend, wire, &archive_str, &tmp, false, Some(progress)).await;
    let _ = std::fs::remove_file(&local_archive);

    let ssh = backend.ssh_handle().await?;
    if let Err(err) = upload_result {
        backend
            .emit_progress(SftpTransferKind::Upload, SftpTransferStage::CleanUp, &tmp)
            .await;
        let h = ssh.lock().await;
        let _ = exec_with_status(&h, &format!("rm -f -- {}", shell_quote(&tmp))).await;
        return Err(err);
    }

    // 3. Remote: ensure the target parent exists, then extract.
    backend
        .emit_progress(
            SftpTransferKind::Upload,
            SftpTransferStage::Decompress,
            remote_path,
        )
        .await;
    let h = ssh.lock().await;
    let cmd = format!(
        "mkdir -p {parent_q} && tar xzf {tmp_q} -C {parent_q} && rm -f -- {tmp_q} && printf ok",
        parent_q = shell_quote(&remote_parent),
        tmp_q = shell_quote(&tmp),
    );
    let (code, out) = exec_with_status(&h, &cmd).await;
    if code == EXIT_COMMAND_NOT_FOUND {
        // Best-effort cleanup of the tmp file before falling back.
        backend
            .emit_progress(SftpTransferKind::Upload, SftpTransferStage::CleanUp, &tmp)
            .await;
        let _ = exec_with_status(&h, &format!("rm -f -- {}", shell_quote(&tmp))).await;
        return Err(RemoteCommandNotFound(out).into());
    }
    if code != 0 || !out.ends_with("ok") {
        backend
            .emit_progress(SftpTransferKind::Upload, SftpTransferStage::CleanUp, &tmp)
            .await;
        let _ = exec_with_status(&h, &format!("rm -f -- {}", shell_quote(&tmp))).await;
        return Err(anyhow::anyhow!(
            "remote tar xzf failed (exit {code}): {out}"
        ));
    }

    Ok(())
}

/// Fallback directory download: recurse per file, no remote `tar`.
async fn sftp_download_dir_recursive(
    backend: &SftpTransferHandle,
    remote_path: &str,
    local_path: &str,
) -> anyhow::Result<()> {
    std::fs::create_dir_all(local_path)?;

    let entries = remote_fs::list_dir(backend, remote_path).await?;
    for entry in entries {
        if entry.name == "." || entry.name == ".." {
            continue;
        }
        let remote_child = join_remote_path(remote_path, &entry.name);
        let local_child = std::path::Path::new(local_path).join(&entry.name);
        if entry.is_dir {
            Box::pin(sftp_download_dir_recursive(
                backend,
                &remote_child,
                local_child.to_str().unwrap(),
            ))
            .await?;
        } else {
            // Recursive fallback: we don't pre-stat each child, so pass 0
            // as the size — the progress bar renders indeterminate (no total)
            // for these per-file transfers.
            sftp_download_file_impl(backend, &remote_child, local_child.to_str().unwrap(), 0)
                .await?;
        }
    }
    Ok(())
}

/// Fallback directory upload: recurse per file, no remote `tar`.
async fn sftp_upload_dir_recursive(
    backend: &SftpTransferHandle,
    local_path: &str,
    remote_path: &str,
) -> anyhow::Result<()> {
    // Ensure the remote target directory exists.
    remote_fs::create_dir(backend, remote_path).await?;

    let mut entries = tokio::fs::read_dir(local_path).await?;
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name().to_string_lossy().into_owned();
        let local_child = entry.path();
        let remote_child = join_remote_path(remote_path, &name);
        let file_type = entry.file_type().await?;
        if file_type.is_dir() {
            Box::pin(sftp_upload_dir_recursive(
                backend,
                local_child.to_str().unwrap(),
                &remote_child,
            ))
            .await?;
        } else if file_type.is_file() {
            sftp_upload_file_impl(backend, local_child.to_str().unwrap(), &remote_child).await?;
        }
        // Symlinks and other types are skipped.
    }
    Ok(())
}
