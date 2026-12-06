//! SFTP + SCP transport for CrabPort.
//!
//! Provides [`SftpBackend`], a thin wrapper over `russh-sftp` that adds
//! segmented / compressing file and directory transfers on top of the basic
//! SFTP operations defined by [`CrabPortSftp`], plus [`scp_send`] /
//! [`scp_recv`], the legacy SCP protocol for servers without an `sftp`
//! subsystem.

mod api;
mod archive;
mod backend;
mod control;
mod entry;
mod remote_ls;
mod scp;
mod transfer;

pub use api::CrabPortSftp;
pub use backend::SftpBackend;
pub use control::{
    STAGE_CLEANUP, STAGE_COMPRESS, STAGE_DECOMPRESS, STAGE_NONE, STAGE_TRANSFER, TransferControl,
};
pub use entry::FileEntry;
pub use remote_ls::parse_ls_line;
pub use scp::{ScpProgress, scp_recv, scp_send};

// Staging helpers shared with `crabport-ssh`'s protocol-agnostic transfer
// layer. They are local-file operations (gzip / tar), not SFTP operations.
pub use archive::{
    build_tar_gz, gunzip_to_file, gzip_to_file, local_tmp_path, unpack_tar_gz, validate_gzip,
};
