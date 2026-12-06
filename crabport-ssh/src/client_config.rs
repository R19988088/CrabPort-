//! Client-side transport configuration shared by all russh connections.

use std::borrow::Cow;

use russh::client;
use russh::keys::key;

/// Build the `russh` client configuration.
///
/// Besides the app's keepalive setting, this appends `ssh-rsa` as a
/// **last-resort** host key algorithm. A number of appliances (Dropbear on
/// routers/NAS boxes, old embedded SSH stacks) offer nothing newer than the
/// SHA-1 `ssh-rsa` host key; russh's default list starts at ed25519 and
/// rsa-sha2, so those boxes fail negotiation with "no acceptable host key"
/// before authentication even starts. Keeping `ssh-rsa` at the end preserves
/// the modern preference order for every server that offers anything better,
/// and still lets the user reach hardware that can't be upgraded.
pub(crate) fn build() -> client::Config {
    let mut config = client::Config::default();
    // Protocol-level keepalive (`keepalive@openssh.com` GLOBAL_REQUEST).
    // It exercises the transport without touching the remote PTY window
    // size — unlike a `window_change(0,0,0,0)` probe, which sets the remote
    // winsize to 0x0 and makes TUI apps redraw to a degenerate size.
    config.keepalive_interval = crabport_core::config::snapshot()
        .appearance
        .terminal
        .effective_keepalive();

    let mut host_key_algos = config.preferred.key.into_owned();
    if !host_key_algos.contains(&key::SSH_RSA) {
        host_key_algos.push(key::SSH_RSA);
    }
    config.preferred.key = Cow::Owned(host_key_algos);
    config
}
