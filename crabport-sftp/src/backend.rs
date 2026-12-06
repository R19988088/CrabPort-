use anyhow::Result;
use russh::Channel;
use russh::client::{Handle, Msg};
use russh_sftp::client::SftpSession;

use crate::CrabPortSftp;

/// SFTP backend that runs over an existing SSH `client::Handle`.
///
/// Generic over the handler type so it works with any russh client
/// implementation (e.g. `crabport-ssh::backend::SshHandler`).
pub struct SftpBackend {
    pub(crate) session: SftpSession,
}

impl SftpBackend {
    /// Open an SFTP subsystem channel on an existing SSH connection.
    ///
    /// The `handle` is the russh `client::Handle` obtained after
    /// authenticating. This function requests the "sftp" subsystem,
    /// then initialises the SFTP protocol on that channel.
    pub async fn connect<H>(handle: &Handle<H>) -> Result<Self>
    where
        H: russh::client::Handler + Send,
    {
        let channel = Self::open_subsystem_channel(handle).await?;
        Self::from_channel(channel).await
    }

    /// Open the `sftp` subsystem channel and request the subsystem, without
    /// waiting for the SFTP version exchange. Callers that must not hold the
    /// SSH handle mutex during the (possibly long) version handshake can
    /// split the operation here and finish with [`Self::from_channel`].
    pub async fn open_subsystem_channel<H>(handle: &Handle<H>) -> Result<Channel<Msg>>
    where
        H: russh::client::Handler + Send,
    {
        let channel = handle.channel_open_session().await?;
        channel.request_subsystem(true, "sftp").await?;
        Ok(channel)
    }

    /// Finish opening an SFTP session on a channel produced by
    /// [`Self::open_subsystem_channel`].
    ///
    /// A server can accept the subsystem request and then never answer the
    /// SFTP version exchange (Dropbear without `sftp-server` closes the
    /// process but leaves the channel half-open from the client's point of
    /// view). Without a deadline the caller — including the connect sequence
    /// that builds the whole tab — would wait forever.
    pub async fn from_channel(channel: Channel<Msg>) -> Result<Self> {
        let sftp = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            SftpSession::new(channel.into_stream()),
        )
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "SFTP subsystem did not answer within 8s (is `sftp-server` installed on the server?)"
            )
        })??;
        Ok(Self { session: sftp })
    }

    /// Borrow the underlying session. Used by the segmented/compressing
    /// transfer helpers in [`crate::transfer`].
    pub(crate) fn session(&self) -> &SftpSession {
        &self.session
    }

    /// Stat a remote path. Used by the upload/download dispatch to decide
    /// whether to take the file or directory code path.
    pub async fn metadata(&self, remote_path: &str) -> Result<russh_sftp::client::fs::Metadata> {
        Ok(self.session.metadata(remote_path).await?)
    }
}

impl CrabPortSftp for SftpBackend {
    async fn write_file(&self, remote_path: &str, data: &[u8]) -> Result<()> {
        self.session.write(remote_path, data).await?;
        Ok(())
    }

    async fn read_file(&self, remote_path: &str) -> Result<Vec<u8>> {
        let data = self.session.read(remote_path).await?;
        Ok(data)
    }

    async fn remove_file(&self, remote_path: &str) -> Result<()> {
        self.session.remove_file(remote_path).await?;
        Ok(())
    }

    async fn read_dir(&self, remote_path: &str) -> Result<Vec<crate::FileEntry>> {
        let entries = self.session.read_dir(remote_path).await?;
        let mut result = Vec::new();
        for entry in entries {
            let name = entry.file_name();
            let metadata = entry.metadata();
            let is_dir = metadata.is_dir();
            let size = metadata.size;
            let permissions = metadata
                .permissions
                .map(|mode| russh_sftp::protocol::FilePermissions::from(mode).to_string());
            // mtime is u32 seconds since epoch; convert to i64.
            let modified = metadata.mtime.map(|t| t as i64);
            result.push(crate::FileEntry {
                name,
                is_dir,
                size,
                permissions,
                modified,
            });
        }
        Ok(result)
    }

    async fn create_dir(&self, remote_path: &str) -> Result<()> {
        self.session.create_dir(remote_path).await?;
        Ok(())
    }

    async fn remove_dir(&self, remote_path: &str) -> Result<()> {
        self.session.remove_dir(remote_path).await?;
        Ok(())
    }

    async fn exists(&self, remote_path: &str) -> Result<bool> {
        let exists = self.session.try_exists(remote_path).await?;
        Ok(exists)
    }

    async fn canonicalize(&self, remote_path: &str) -> Result<String> {
        let resolved = self.session.canonicalize(remote_path).await?;
        Ok(resolved)
    }

    async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        self.session.rename(old_path, new_path).await?;
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.session.close().await?;
        Ok(())
    }
}
