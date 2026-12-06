//! Shell-based remote filesystem fallback for servers without SFTP.
//!
//! Some SSH servers expose no `sftp` subsystem at all (busybox / embedded
//! sshd, old appliances) but still run a POSIX shell and `scp`. For those
//! hosts CrabPort can still browse and manage files by running ordinary
//! shell commands over `ssh exec`:
//!
//! - listing: `cd … && pwd -P && ls -lA` (GNU `--time-style=+%s` when
//!   available, plain `ls -l` otherwise);
//! - type checks: `test -d` / `test -e`;
//! - mutations: `mkdir`, `rm`, `mv`.
//!
//! This is deliberately a **fallback**, never the primary path: parsing
//! human-oriented `ls` output cannot be as precise as SFTP's `readdir`
//! (filenames containing newlines are not supported, and the owner / group
//! columns are ignored). It is only used when the SFTP subsystem is
//! unavailable, where the alternative is no file panel at all.
//!
//! All commands are single-quoted with [`shell_quote`], so spaces, quotes and
//! other shell metacharacters in paths are safe.

use anyhow::{Result, bail};
use crabport_sftp::{FileEntry, parse_ls_line};
use russh::client::Handle;

use crate::handler::SshHandler;
use crate::monitor::exec_with_status;
use crate::transfer::path::shell_quote;

/// What a remote path currently is. `Missing` lets the download dispatcher
/// produce an actionable error instead of blindly running `gzip`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RemoteKind {
    Missing,
    File,
    Dir,
}

/// Canonicalise a remote path and list its entries in one shell round-trip.
///
/// Returns `(resolved_path, entries)` exactly like the SFTP navigation path:
/// the resolved path comes from `pwd -P`, so symlinked directories are
/// resolved the same way `SftpBackend::canonicalize` would.
pub(crate) async fn list_dir(
    handle: &Handle<SshHandler>,
    path: &str,
) -> Result<(String, Vec<FileEntry>)> {
    let q = shell_quote(path);
    // `--time-style=+%s` is a GNU extension; busybox/BSD `ls` reject it with
    // a non-zero exit, so retry with plain `ls -l`. The `2>/dev/null` keeps
    // the rejected first attempt from polluting the combined output.
    let cmd = format!(
        "cd -- {q} && pwd -P && {{ LC_ALL=C TZ=UTC ls -lA --time-style=+%s 2>/dev/null || LC_ALL=C TZ=UTC ls -lA; }}"
    );
    let (code, out) = exec_with_status(handle, &cmd).await;
    if code != 0 {
        bail!(
            "shell listing of '{path}' failed (exit {code}): {}",
            out.trim()
        );
    }

    let mut lines = out.lines();
    let resolved = lines
        .next()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| path.to_string());

    // `.`/`..` are omitted: the UI prepends its own `..` row, and SFTP's
    // dot entries are never actionable.
    let entries: Vec<FileEntry> = lines.filter_map(parse_ls_line).collect();
    Ok((resolved, entries))
}

/// `test -d` / `test -e` in one round-trip.
pub(crate) async fn kind(handle: &Handle<SshHandler>, path: &str) -> Result<RemoteKind> {
    let q = shell_quote(path);
    let cmd = format!(
        "if [ -d {q} ]; then printf dir; elif [ -e {q} ]; then printf file; else printf missing; fi"
    );
    let (code, out) = exec_with_status(handle, &cmd).await;
    if code != 0 {
        bail!(
            "cannot stat remote path '{path}' (exit {code}): {}",
            out.trim()
        );
    }
    match out.trim() {
        "dir" => Ok(RemoteKind::Dir),
        "file" => Ok(RemoteKind::File),
        "missing" => Ok(RemoteKind::Missing),
        other => bail!("unexpected shell stat result for '{path}': {other}"),
    }
}

/// Create a directory; existing directories are accepted (mirrors
/// [`crabport_sftp::CrabPortSftp::create_dir`]'s "already exists is ok"
/// behaviour used by the upload orchestrator).
pub(crate) async fn create_dir(handle: &Handle<SshHandler>, path: &str) -> Result<()> {
    let q = shell_quote(path);
    let cmd = format!("if [ -d {q} ]; then printf exists; else mkdir -- {q} && printf ok; fi");
    let (code, out) = exec_with_status(handle, &cmd).await;
    let out = out.trim();
    if code != 0 || (out != "ok" && out != "exists") {
        bail!("remote mkdir '{path}' failed (exit {code}): {out}");
    }
    Ok(())
}

/// Remove a file or a whole directory tree.
///
/// `rm -rf` matches what the SFTP path does for non-empty directories
/// (recursive depth-first delete); there is no cheap `unlink`-only mode on
/// the shell.
pub(crate) async fn remove(handle: &Handle<SshHandler>, path: &str) -> Result<()> {
    if path.is_empty() || path == "/" || path == "." || path == ".." {
        bail!("refusing to delete remote path '{path}'");
    }
    let q = shell_quote(path);
    let cmd = format!("rm -rf -- {q} && printf ok");
    let (code, out) = exec_with_status(handle, &cmd).await;
    if code != 0 || !out.trim_end().ends_with("ok") {
        bail!("remote rm '{path}' failed (exit {code}): {}", out.trim());
    }
    Ok(())
}

/// Rename / move. Fails when the destination already exists, matching SFTP
/// `rename` (the UI checks existence first; this keeps the shell path honest).
pub(crate) async fn rename(
    handle: &Handle<SshHandler>,
    old_path: &str,
    new_path: &str,
) -> Result<()> {
    let old_q = shell_quote(old_path);
    let new_q = shell_quote(new_path);
    let cmd = format!(
        "if [ -e {new_q} ]; then printf exists; else mv -- {old_q} {new_q} && printf ok; fi"
    );
    let (code, out) = exec_with_status(handle, &cmd).await;
    let out = out.trim();
    if out == "exists" {
        bail!("remote rename: destination already exists: {new_path}");
    }
    if code != 0 || out != "ok" {
        bail!("remote mv '{old_path}' -> '{new_path}' failed (exit {code}): {out}");
    }
    Ok(())
}
