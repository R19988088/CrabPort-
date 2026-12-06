use crabport_terminal::terminal::{SftpTransferKind, SftpTransferStage};

use super::handle::SftpTransferHandle;
use super::path::{remote_tmp_path, shell_quote};
use super::wire;
use crate::monitor::exec_with_status;

/// Download a single remote file into `local_path` using gzip staging.
///
/// Steps:
///   1. `ssh exec`: `gzip -c -- <remote> > /tmp/crabport-XXXX.gz`
///   2. Move the `.gz` with the selected wire protocol (SFTP streaming +
///      in-flight gunzip, or SCP + local gunzip) into `local_path`.
///   3. `ssh exec`: `rm -f -- /tmp/crabport-XXXX.gz`
pub(crate) async fn sftp_download_file_impl(
    backend: &SftpTransferHandle,
    remote_path: &str,
    local_path: &str,
    _original_size: u64,
) -> anyhow::Result<()> {
    // Resolve the wire once: in `auto` mode this also probes (and caches)
    // the SFTP subsystem, so the actual transfer does not repeat the handshake.
    let wire = wire::resolve(backend).await;
    let tmp = remote_tmp_path();

    // 1. Compress remotely into the tmp file.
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
        "gzip -c -- {remote_q} > {tmp_q} && printf ok",
        remote_q = shell_quote(remote_path),
        tmp_q = shell_quote(&tmp),
    );
    tracing::info!("transfer download file: compress cmd={cmd} wire={wire:?}");
    let (code, out) = exec_with_status(&h, &cmd).await;
    drop(h);
    if code != 0 || !out.ends_with("ok") {
        return Err(anyhow::anyhow!("remote gzip failed (exit {code}): {out}"));
    }

    // 2. Move the .gz. The progress callback receives a real total: SFTP
    //    stats the staged archive, SCP learns it from the `C` header.
    let progress = backend.make_progress_cb(
        SftpTransferKind::Download,
        SftpTransferStage::Transfer,
        local_path.to_string(),
    );
    let result = wire::recv_staged(backend, wire, &tmp, local_path, true, Some(progress)).await;
    if let Err(ref e) = result {
        tracing::warn!("transfer download file: failed: {e}");
    }

    // 3. Clean up the remote tmp regardless of step 2's outcome.
    backend
        .emit_progress(SftpTransferKind::Download, SftpTransferStage::CleanUp, &tmp)
        .await;
    let h = ssh.lock().await;
    let _ = exec_with_status(&h, &format!("rm -f -- {}", shell_quote(&tmp))).await;
    result
}

/// Upload a single local file to `remote_path` using gzip staging.
///
/// Steps:
///   1. Move the local file, gzip-compressed, to
///      `/tmp/crabport-XXXX.gz` (SFTP compresses in flight; SCP compresses to
///      a local tmp first because the protocol needs the size up front).
///   2. `ssh exec`: `gunzip -c -- /tmp/crabport-XXXX.gz > <remote>`
///   3. `ssh exec`: `rm -f -- /tmp/crabport-XXXX.gz` (folded into step 2 on
///      success, run separately on failure)
pub(crate) async fn sftp_upload_file_impl(
    backend: &SftpTransferHandle,
    local_path: &str,
    remote_path: &str,
) -> anyhow::Result<()> {
    let wire = wire::resolve(backend).await;
    let tmp = remote_tmp_path();

    tracing::info!("transfer upload file: local={local_path} remote_tmp={tmp} wire={wire:?}");

    // 1. Move the compressed payload to the remote tmp.
    let progress = backend.make_progress_cb(
        SftpTransferKind::Upload,
        SftpTransferStage::Transfer,
        local_path.to_string(),
    );
    let upload_result =
        wire::send_staged(backend, wire, local_path, &tmp, true, Some(progress)).await;

    let ssh = backend.ssh_handle().await?;
    if let Err(err) = upload_result {
        backend
            .emit_progress(SftpTransferKind::Upload, SftpTransferStage::CleanUp, &tmp)
            .await;
        let h = ssh.lock().await;
        let _ = exec_with_status(&h, &format!("rm -f -- {}", shell_quote(&tmp))).await;
        return Err(err);
    }

    // 2. Decompress remotely into the final destination.
    backend
        .emit_progress(
            SftpTransferKind::Upload,
            SftpTransferStage::Decompress,
            remote_path,
        )
        .await;
    let h = ssh.lock().await;
    let cmd = format!(
        "gunzip -c -- {tmp_q} > {remote_q} && rm -f -- {tmp_q} && printf ok",
        tmp_q = shell_quote(&tmp),
        remote_q = shell_quote(remote_path),
    );
    let (code, out) = exec_with_status(&h, &cmd).await;
    if code != 0 || !out.ends_with("ok") {
        // Best-effort cleanup of the tmp file on failure.
        backend
            .emit_progress(SftpTransferKind::Upload, SftpTransferStage::CleanUp, &tmp)
            .await;
        let _ = exec_with_status(&h, &format!("rm -f -- {}", shell_quote(&tmp))).await;
        return Err(anyhow::anyhow!("remote gunzip failed (exit {code}): {out}"));
    }

    Ok(())
}
