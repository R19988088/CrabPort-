//! Legacy SCP (secure copy) protocol client.
//!
//! SCP is the pre-SFTP transfer protocol: instead of a dedicated subsystem it
//! runs `scp -t` (sink) or `scp -f` (source) on the remote host and speaks a
//! tiny line-oriented protocol over the channel's stdin/stdout:
//!
//! ```text
//! sink  → "\0"                                  (ready)
//! send  → "C0644 <size> <name>\n"
//! sink  → "\0"                                  (header accepted)
//! send  → <size bytes of file data>
//! send  → "\0"
//! sink  → "\0"                                  (data accepted)
//! ```
//!
//! Downloading is the mirror image with `scp -f`: the client sends the first
//! ack, the source answers with `C…`, the client acks, reads the payload, then
//! the source sends `\0` and the client acks it. Errors are delivered inline
//! as `\x01<message>\n` (warning) or `\x02<message>\n` (fatal).
//!
//! This module is transport-agnostic: it takes any `AsyncRead + AsyncWrite`
//! stream. In the app that is a russh channel's `into_stream()`; in the unit
//! tests it is a `tokio::io::duplex` pair or a real local `scp` process.
//!
//! SCP has no notion of directories, symlinks, or metadata beyond the mode
//! on the `C` line, which is why CrabPort keeps staging directories through a
//! `tar.gz` (see `crabport-ssh::transfer`) and only uses SCP to move the
//! resulting single archive. That also lets SCP reuse the same compressed
//! wire format as the SFTP path.

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::control::TransferControl;

/// Read/write buffer size for file payloads. Larger buffers mean fewer
/// protocol round-trips; 64 KiB is a middle ground that keeps memory small
/// while still letting a gigabit link run at line speed.
const SCP_CHUNK: usize = 64 * 1024;

/// Maximum length of a protocol line (`C…`/`T…`/error message). Anything
/// longer means the peer is not speaking SCP (or is trying to exhaust our
/// memory), so the transfer is aborted.
const MAX_LINE: usize = 4096;

/// Progress callback: `(bytes_transferred, total_bytes)`. `total` is known
/// up front for uploads (the local file size) and arrives with the `C` header
/// on downloads, so the callback is always given a real total.
pub type ScpProgress = Arc<dyn Fn(u64, u64) + Send + Sync>;

/// Upload `local_path` into the directory the sink (`scp -t`) is running in,
/// storing it under `remote_name`.
///
/// The caller is responsible for starting the remote sink in the right
/// directory (CrabPort uses `cd -- <parent> && exec scp -q -t .`), and for
/// closing the channel afterwards. Returns the number of bytes sent.
pub async fn scp_send<S>(
    stream: S,
    local_path: &str,
    remote_name: &str,
    progress: Option<ScpProgress>,
    control: Option<&TransferControl>,
) -> Result<u64>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if remote_name.is_empty() {
        bail!("scp: remote file name is empty");
    }
    if remote_name.contains('\n') || remote_name.contains('\r') {
        bail!("scp: remote file name contains a newline");
    }

    let meta = tokio::fs::metadata(local_path)
        .await
        .with_context(|| format!("scp: cannot stat local file {local_path}"))?;
    if !meta.is_file() {
        bail!("scp: {local_path} is not a regular file");
    }
    let total = meta.len();

    let mut io = ScpIo::new(stream);

    // Check before the first blocking read: a transfer cancelled while it was
    // still waiting for the sink's initial ack must not hang here forever.
    if let Some(c) = control {
        c.checkpoint().await?;
    }

    // The sink announces it is ready before it accepts the first header.
    io.read_ack()
        .await
        .context("scp: remote sink did not start (is `scp` installed on the server?)")?;

    // `C` line: mode, decimal size, name. Names may contain spaces; the
    // trailing part of the line is the name, newlines are rejected above.
    let header = format!("C{:04o} {} {}\n", 0o644, total, remote_name);
    io.write_all(header.as_bytes()).await?;
    io.flush().await?;
    io.read_ack()
        .await
        .context("scp: remote sink rejected the file header")?;

    if let Some(cb) = progress.as_ref() {
        cb(0, total);
    }

    let mut file = tokio::fs::File::open(local_path)
        .await
        .with_context(|| format!("scp: cannot open local file {local_path}"))?;
    let mut buf = vec![0u8; SCP_CHUNK];
    let mut done: u64 = 0;
    loop {
        if let Some(c) = control {
            c.checkpoint().await?;
        }
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        io.write_all(&buf[..n]).await?;
        done += n as u64;
        if let Some(cb) = progress.as_ref() {
            cb(done, total);
        }
    }
    io.flush().await?;

    if done != total {
        // The file changed size while we were streaming it. The sink is
        // waiting for exactly `total` bytes, so sending the end-of-file
        // marker now would corrupt the stream — abort instead.
        bail!("scp: {local_path} changed size during upload ({done} of {total} bytes)");
    }

    // End-of-file marker, then the sink's acceptance.
    io.write_all(&[0u8]).await?;
    io.flush().await?;
    io.read_ack()
        .await
        .context("scp: remote sink did not accept the file data")?;

    Ok(done)
}

/// Download the single file the source (`scp -f`) is serving into
/// `local_path`. Returns `(bytes_received, remote_name)`.
///
/// The caller starts the source with `cd -- <parent> && exec scp -q -f
/// ./<basename>`. Only a regular file is handled; a directory answer (`D`)
/// is reported as an error because CrabPort always tars directories first.
pub async fn scp_recv<S>(
    stream: S,
    local_path: &str,
    progress: Option<ScpProgress>,
    control: Option<&TransferControl>,
) -> Result<(u64, String)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut io = ScpIo::new(stream);

    // A cancel issued before the source has even been asked for a file must
    // end the transfer here instead of waiting for its first byte.
    if let Some(c) = control {
        c.checkpoint().await?;
    }

    // Tell the source we are ready for the first command.
    io.write_ack().await?;
    io.flush().await?;

    let (size, name) = loop {
        let Some(first) = io.read_byte().await? else {
            bail!("scp: remote source closed the connection before sending a file");
        };
        match first {
            b'T' => {
                // Preserved timestamp (`T<mtime> 0 <atime> 0`). We do not
                // restore times locally (the staging archive carries them),
                // but the command must still be acknowledged.
                let _ = io.read_line().await.context("scp: malformed time header")?;
                io.write_ack().await?;
                io.flush().await?;
            }
            b'C' => {
                let line = io.read_line().await.context("scp: malformed file header")?;
                let (mode, size, name) = parse_c_line(&line)?;
                tracing::debug!("scp: receiving {name} ({size} bytes, mode {mode:04o})");

                // Create the destination before acking so a local permission
                // error aborts the source instead of buffering bytes nobody
                // can write.
                let mut out = tokio::fs::File::create(local_path)
                    .await
                    .with_context(|| format!("scp: cannot create {local_path}"))?;
                io.write_ack().await?;
                io.flush().await?;

                if let Some(cb) = progress.as_ref() {
                    cb(0, size);
                }

                let mut buf = vec![0u8; SCP_CHUNK];
                let mut remaining = size;
                let mut done: u64 = 0;
                while remaining > 0 {
                    if let Some(c) = control {
                        c.checkpoint().await?;
                    }
                    let want = SCP_CHUNK.min(remaining as usize);
                    let n = io
                        .read_some(&mut buf[..want])
                        .await
                        .context("scp: connection lost during download")?;
                    if n == 0 {
                        bail!("scp: remote source truncated {name} at {done} of {size} bytes");
                    }
                    out.write_all(&buf[..n]).await?;
                    done += n as u64;
                    remaining -= n as u64;
                    if let Some(cb) = progress.as_ref() {
                        cb(done, size);
                    }
                }
                out.flush().await?;

                // The source signals end-of-data with an ack of its own; we
                // must acknowledge that before it exits cleanly.
                io.read_ack()
                    .await
                    .context("scp: source did not finish the file cleanly")?;
                io.write_ack().await?;
                io.flush().await?;
                break (size, name);
            }
            b'D' => {
                let line = io.read_line().await.unwrap_or_default();
                // Ack so the source doesn't dump its whole tree at us, then
                // fail with an actionable message.
                let _ = io.write_ack().await;
                bail!(
                    "scp: remote path is a directory ({}); tar the directory first",
                    line.trim()
                );
            }
            b'E' => {
                let _ = io.read_line().await;
                let _ = io.write_ack().await;
                io.flush().await?;
                bail!("scp: remote source sent an end-of-directory marker with no file");
            }
            0 => {
                // Stray ack (some ancient scp clients emit a redundant one
                // after startup). Ignore it rather than failing the transfer.
                continue;
            }
            b'\x01' | b'\x02' => {
                let msg = io.read_line().await.unwrap_or_default();
                bail!("scp: remote error: {}", msg.trim());
            }
            other => bail!("scp: unexpected protocol byte 0x{other:02x}"),
        }
    };

    Ok((size, name))
}

/// Parse the part of a `C` line after the leading `C`: `<mode> <size> <name>`.
fn parse_c_line(line: &str) -> Result<(u32, u64, String)> {
    let mut parts = line.splitn(3, ' ');
    let mode = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("scp: malformed header (missing mode): {line}"))?;
    let size = parts
        .next()
        .ok_or_else(|| anyhow!("scp: malformed header (missing size): {line}"))?;
    let name = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("scp: malformed header (missing name): {line}"))?;

    let mode = u32::from_str_radix(mode, 8)
        .with_context(|| format!("scp: invalid file mode in header: {line}"))?;
    let size = size
        .parse::<u64>()
        .with_context(|| format!("scp: invalid file size in header: {line}"))?;
    Ok((mode, size, name.to_string()))
}

// ---------------------------------------------------------------------------
// Byte-level protocol I/O
// ---------------------------------------------------------------------------

struct ScpIo<S> {
    inner: S,
}

impl<S> ScpIo<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn new(inner: S) -> Self {
        Self { inner }
    }

    async fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        self.inner.write_all(buf).await?;
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await?;
        Ok(())
    }

    /// Send a single `\0` acknowledgement.
    async fn write_ack(&mut self) -> Result<()> {
        self.write_all(&[0u8]).await
    }

    async fn read_byte(&mut self) -> Result<Option<u8>> {
        let mut b = [0u8; 1];
        match self.inner.read(&mut b).await? {
            0 => Ok(None),
            _ => Ok(Some(b[0])),
        }
    }

    /// Read between 1 and `buf.len()` bytes. Returns 0 only at EOF.
    async fn read_some(&mut self, buf: &mut [u8]) -> Result<usize> {
        let n = self.inner.read(buf).await?;
        Ok(n)
    }

    /// Read until `\n`, returning the line without the terminator. A stray
    /// `\r` (some servers emit CRLF) is trimmed.
    async fn read_line(&mut self) -> Result<String> {
        let mut out: Vec<u8> = Vec::new();
        loop {
            match self.read_byte().await? {
                Some(b'\n') => break,
                Some(b'\r') => {
                    if out.is_empty() {
                        continue;
                    }
                    // Keep interior CRs; only a CR immediately before LF is
                    // trimmed below.
                    out.push(b'\r');
                }
                Some(b) => out.push(b),
                None => bail!("scp: unexpected end of stream while reading a response"),
            }
            if out.len() > MAX_LINE {
                bail!("scp: protocol line exceeds {MAX_LINE} bytes");
            }
        }
        while out.last() == Some(&b'\r') {
            out.pop();
        }
        Ok(String::from_utf8_lossy(&out).into_owned())
    }

    /// Read a single acknowledgement byte. `0` is success; `1`/`2` carry a
    /// human-readable error message; anything else is a protocol violation.
    async fn read_ack(&mut self) -> Result<()> {
        match self.read_byte().await? {
            None => bail!("scp: remote closed the connection"),
            Some(0) => Ok(()),
            Some(b) if b == 1 || b == 2 => {
                let msg = self.read_line().await.unwrap_or_default();
                let level = if b == 2 { "fatal" } else { "error" };
                bail!("scp: remote {level}: {}", msg.trim());
            }
            Some(b) => bail!("scp: unexpected response byte 0x{b:02x}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    fn tmp_path(tag: &str, name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("crabport-scp-test-{}-{tag}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        dir.join(name)
    }

    #[test]
    fn parse_c_line_accepts_spaces_in_name() {
        let (mode, size, name) = parse_c_line("0644 1234 a file with spaces.txt").unwrap();
        assert_eq!(mode, 0o644);
        assert_eq!(size, 1234);
        assert_eq!(name, "a file with spaces.txt");
    }

    #[test]
    fn parse_c_line_rejects_malformed_headers() {
        assert!(parse_c_line("").is_err());
        assert!(parse_c_line("0644").is_err());
        assert!(parse_c_line("0644 12").is_err());
        assert!(parse_c_line("9999 notanumber name").is_err());
    }

    /// Upload against an in-process fake sink: verifies the exact ack
    /// sequence and that all bytes arrive.
    #[tokio::test]
    async fn send_handshake_and_payload() {
        let src = tmp_path("send-src", "payload.bin");
        let payload: Vec<u8> = (0..(SCP_CHUNK * 2 + 17)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&src, &payload).unwrap();

        let (mut client, mut peer) = duplex(8 * 1024 * 1024);
        let expected_len = payload.len() as u64;
        let peer_task = tokio::spawn(async move {
            peer.write_all(&[0u8]).await.unwrap(); // initial ack
            let mut header = Vec::new();
            loop {
                let b = peer.read_u8().await.unwrap();
                if b == b'\n' {
                    break;
                }
                header.push(b);
            }
            let header = String::from_utf8(header).unwrap();
            assert_eq!(header, format!("C0644 {expected_len} payload.bin"));
            peer.write_all(&[0u8]).await.unwrap(); // header ack

            let mut data = vec![0u8; expected_len as usize];
            peer.read_exact(&mut data).await.unwrap();
            let mut trailer = [0u8; 1];
            peer.read_exact(&mut trailer).await.unwrap();
            assert_eq!(trailer[0], 0);
            peer.write_all(&[0u8]).await.unwrap(); // data ack
            data
        });

        let sent = scp_send(
            &mut client,
            src.to_str().unwrap(),
            "payload.bin",
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(sent, expected_len);
        let data = peer_task.await.unwrap();
        assert_eq!(data, payload);
        let _ = std::fs::remove_file(&src);
    }

    /// Download against an in-process fake source, including a preserved
    /// timestamp header.
    #[tokio::test]
    async fn recv_handshake_and_payload() {
        let dst = tmp_path("recv-dst", "downloaded.bin");
        let payload: Vec<u8> = (0..(SCP_CHUNK + 9)).map(|i| (i % 239) as u8).collect();
        let expected_len = payload.len() as u64;

        let (mut client, mut peer) = duplex(8 * 1024 * 1024);
        let payload_for_peer = payload.clone();
        let peer_task = tokio::spawn(async move {
            let mut start = [0u8; 1];
            peer.read_exact(&mut start).await.unwrap();
            assert_eq!(start[0], 0); // client's initial ack

            peer.write_all(b"T1765000000 0 1765000000 0\n")
                .await
                .unwrap();
            let mut ack = [0u8; 1];
            peer.read_exact(&mut ack).await.unwrap();

            peer.write_all(format!("C0644 {expected_len} down.bin\n").as_bytes())
                .await
                .unwrap();
            peer.read_exact(&mut ack).await.unwrap(); // header ack
            peer.write_all(&payload_for_peer).await.unwrap();
            peer.write_all(&[0u8]).await.unwrap(); // end-of-data
            peer.read_exact(&mut ack).await.unwrap(); // client's final ack
        });

        let (size, name) = scp_recv(&mut client, dst.to_str().unwrap(), None, None)
            .await
            .unwrap();
        assert_eq!(size, expected_len);
        assert_eq!(name, "down.bin");
        assert_eq!(std::fs::read(&dst).unwrap(), payload);
        peer_task.await.unwrap();
        let _ = std::fs::remove_file(&dst);
    }

    #[tokio::test]
    async fn recv_reports_remote_error_message() {
        let dst = tmp_path("recv-err", "nope.bin");
        let (mut client, mut peer) = duplex(64 * 1024);
        tokio::spawn(async move {
            let mut start = [0u8; 1];
            peer.read_exact(&mut start).await.unwrap();
            peer.write_all(b"\x01scp: no such file\n").await.unwrap();
        });
        let err = scp_recv(&mut client, dst.to_str().unwrap(), None, None)
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("no such file"), "{err}");
    }

    #[tokio::test]
    async fn cancelled_send_stops_before_payload() {
        let src = tmp_path("cancel", "big.bin");
        std::fs::write(&src, vec![7u8; 4096]).unwrap();
        let (mut client, _peer) = duplex(64 * 1024);
        let control = TransferControl::new();
        control.cancel();
        let err = scp_send(
            &mut client,
            src.to_str().unwrap(),
            "big.bin",
            None,
            Some(&control),
        )
        .await
        .unwrap_err();
        assert!(format!("{err}").contains("cancelled"), "{err}");
        let _ = std::fs::remove_file(&src);
    }

    // -----------------------------------------------------------------------
    // Integration tests against a real `scp` binary.
    //
    // These exercise the exact byte stream that OpenSSH's sink/source
    // implementation produces, instead of only our own fake peer. They are
    // skipped when no scp executable is installed (e.g. minimal CI images).
    // Set `CRABPORT_SCP_BIN` to override the binary path.
    // -----------------------------------------------------------------------

    use std::process::Stdio;
    use std::task::{Context as TaskContext, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::process::{Child, ChildStdin, ChildStdout, Command};

    struct StdioStream {
        stdout: ChildStdout,
        stdin: ChildStdin,
        /// Kept alive for the lifetime of the stream: dropping the child
        /// handle would terminate `scp` mid-protocol (`kill_on_drop`).
        #[allow(dead_code)]
        child: Child,
    }

    impl AsyncRead for StdioStream {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().stdout).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for StdioStream {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.get_mut().stdin).poll_write(cx, buf)
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().stdin).poll_flush(cx)
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().stdin).poll_shutdown(cx)
        }
    }

    fn scp_binary() -> Option<String> {
        if let Ok(bin) = std::env::var("CRABPORT_SCP_BIN") {
            return Some(bin);
        }
        // Windows OpenSSH ships scp.exe in System32; `Command::new("scp")`
        // resolves it via PATHEXT, but check first so a missing binary is
        // skipped rather than failing the test.
        let probe = std::process::Command::new("scp")
            .arg("-h")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status();
        probe.ok().map(|_| "scp".to_string())
    }

    async fn spawn_scp(args: &[&str]) -> Option<StdioStream> {
        let bin = scp_binary()?;
        let mut cmd = Command::new(bin);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = cmd.spawn().ok()?;
        let stdout = child.stdout.take()?;
        let stdin = child.stdin.take()?;
        Some(StdioStream {
            stdout,
            stdin,
            child,
        })
    }

    fn unique_test_dir(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "crabport-scp-proc-{}-{tag}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn process_send_roundtrip() {
        let dir = unique_test_dir("send");
        let src = dir.join("source.bin");
        let payload: Vec<u8> = (0..(SCP_CHUNK + 123)).map(|i| (i % 241) as u8).collect();
        std::fs::write(&src, &payload).unwrap();

        let Some(stream) = spawn_scp(&["-q", "-t", dir.to_str().unwrap()]).await else {
            return;
        };
        let result = scp_send(stream, src.to_str().unwrap(), "uploaded.bin", None, None).await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(std::fs::read(dir.join("uploaded.bin")).unwrap(), payload);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn process_recv_roundtrip() {
        let dir = unique_test_dir("recv");
        let src = dir.join("source.bin");
        let dst = dir.join("target.bin");
        let payload: Vec<u8> = (0..(SCP_CHUNK + 7)).map(|i| (i % 233) as u8).collect();
        std::fs::write(&src, &payload).unwrap();

        let Some(stream) = spawn_scp(&["-q", "-f", src.to_str().unwrap()]).await else {
            return;
        };
        let result = scp_recv(stream, dst.to_str().unwrap(), None, None).await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(std::fs::read(&dst).unwrap(), payload);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
