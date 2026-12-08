//! SSH tunnels to a database behind a bastion host (`connection_method: ssh_tunnel`).
//!
//! [`Tunnel::open`] signs in to the bastion (a password, or a private key given as a file or
//! as its text, OpenSSH or PEM, with its passphrase), checks the bastion's host key, and
//! listens on a free port of 127.0.0.1: each connection to it is forwarded through the
//! bastion to the database (`direct-tcpip`). The SSH session sends keepalives, and is
//! opened again when it drops, so a database client that reconnects after a lost
//! connection finds the tunnel working. Dropping the tunnel closes it.
//!
//! Different from the Python programs' tunnel (sshtunnel): it listened on every interface
//! on the database's own port, so other hosts could reach the database through it and a
//! local server on that port made it fail; it never checked the bastion's host key. Here
//! the host key is checked against `ssh_host_key` (a `SHA256:` fingerprint or a public key
//! line) or a `known_hosts` file when one is given; otherwise it is accepted and its
//! fingerprint logged, so it can be pinned.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use russh::client;
use russh::keys::{HashAlg, PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

/// Why a tunnel could not be opened or used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct TunnelError {
    pub message: String,
    /// The bastion could not be reached: worth another try. Settings, keys and refused
    /// sign-ins are not.
    pub retryable: bool,
}

fn fatal(message: impl Into<String>) -> TunnelError {
    TunnelError {
        message: message.into(),
        retryable: false,
    }
}

fn retryable(message: impl Into<String>) -> TunnelError {
    TunnelError {
        message: message.into(),
        retryable: true,
    }
}

/// How the tunnel signs in to the bastion.
#[derive(Clone, PartialEq, Eq)]
pub enum Auth {
    Password(String),
    /// A private key: the path of its file, or its text; and its passphrase.
    Key {
        key: String,
        passphrase: Option<String>,
    },
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Auth::Password(_) => "Password(..)",
            Auth::Key { .. } => "Key(..)",
        })
    }
}

/// How the bastion's host key is checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostKey {
    /// Any key; its fingerprint is in [`Tunnel::host_key`] to be logged.
    Any,
    /// This key: a `SHA256:` fingerprint, or a public key line (`ssh-ed25519 AAAA...`).
    Pinned(String),
    /// A key a `known_hosts` file lists for the bastion.
    KnownHosts(PathBuf),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TunnelSettings {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub auth: Auth,
    pub host_key: HostKey,
    pub connect_timeout: Duration,
}

/// Checks the server's host key against the settings' [`HostKey`].
pub struct Checker {
    host: String,
    port: u16,
    host_key: HostKey,
    /// The key the bastion showed, as a `SHA256:` fingerprint.
    seen: Arc<std::sync::Mutex<Option<String>>>,
    /// Why the key was refused.
    refused: Arc<std::sync::Mutex<Option<String>>>,
}

fn fingerprint(key: &PublicKey) -> String {
    key.fingerprint(HashAlg::Sha256).to_string()
}

impl Checker {
    fn check(&self, key: &PublicKey) -> Result<(), String> {
        let seen = fingerprint(key);
        match &self.host_key {
            HostKey::Any => Ok(()),
            HostKey::Pinned(pinned) => {
                let pinned = pinned.trim();
                let matches = if pinned.starts_with("SHA256:") {
                    pinned == seen
                } else {
                    match PublicKey::from_openssh(pinned) {
                        Ok(expected) => expected.key_data() == key.key_data(),
                        Err(e) => {
                            return Err(format!(
                                "ssh_host_key is neither a SHA256: fingerprint nor a public \
                                 key line: {e}"
                            ));
                        }
                    }
                };
                if matches {
                    Ok(())
                } else {
                    Err(format!(
                        "The bastion {}:{} showed the host key {seen}, not the one in \
                         ssh_host_key: the connection may be intercepted, or the bastion's \
                         key changed.",
                        self.host, self.port
                    ))
                }
            }
            HostKey::KnownHosts(path) => {
                match russh::keys::check_known_hosts_path(&self.host, self.port, key, path) {
                    Ok(true) => Ok(()),
                    Ok(false) => Err(format!(
                        "{} does not list the bastion {}:{} (its host key is {seen}).",
                        path.display(),
                        self.host,
                        self.port
                    )),
                    Err(e) => Err(format!(
                        "The bastion {}:{} showed the host key {seen}, which {} does not \
                         hold: {e}",
                        self.host,
                        self.port,
                        path.display()
                    )),
                }
            }
        }
    }
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "russh's Handler trait has async methods"
)]
impl client::Handler for Checker {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        server: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let key = match server {
            PublicKeyOrCertificate::PublicKey { key, .. } => key.clone(),
            PublicKeyOrCertificate::Certificate(cert) => PublicKey::from(cert.public_key().clone()),
        };
        *self
            .seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(fingerprint(&key));
        match self.check(&key) {
            Ok(()) => Ok(true),
            Err(why) => {
                *self
                    .refused
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(why);
                Ok(false)
            }
        }
    }
}

fn private_key(key: &str, passphrase: Option<&str>) -> Result<PrivateKey, TunnelError> {
    let text = if Path::new(key).is_file() {
        std::fs::read_to_string(key)
            .map_err(|e| fatal(format!("Reading the SSH private key {key}: {e}")))?
    } else if key.contains("PRIVATE KEY") {
        key.to_string()
    } else {
        return Err(fatal(
            "ssh_pkey is neither a file nor a private key's text (-----BEGIN ... PRIVATE \
             KEY-----).",
        ));
    };
    russh::keys::decode_secret_key(&text, passphrase).map_err(|e| {
        fatal(match passphrase {
            None if e.to_string().to_lowercase().contains("encrypt") => {
                "The SSH private key is encrypted: give its passphrase as \
                 ssh_pkey_passphrase."
                    .to_string()
            }
            _ => format!("The SSH private key cannot be read: {e}"),
        })
    })
}

/// A signed-in session to the server, and the key it showed (a `SHA256:` fingerprint): for
/// other subsystems over SSH, such as SFTP.
pub async fn session(
    settings: &TunnelSettings,
) -> Result<(client::Handle<Checker>, String), TunnelError> {
    let config = Arc::new(client::Config {
        // A quiet tunnel (a long query) is kept open; a dead bastion is noticed.
        keepalive_interval: Some(Duration::from_secs(15)),
        keepalive_max: 4,
        inactivity_timeout: None,
        nodelay: true,
        ..Default::default()
    });
    let seen = Arc::new(std::sync::Mutex::new(None));
    let refused = Arc::new(std::sync::Mutex::new(None));
    let checker = Checker {
        host: settings.host.clone(),
        port: settings.port,
        host_key: settings.host_key.clone(),
        seen: seen.clone(),
        refused: refused.clone(),
    };
    let address = format!("{}:{}", settings.host, settings.port);
    let connecting = client::connect(config, (settings.host.as_str(), settings.port), checker);
    let mut handle = match tokio::time::timeout(settings.connect_timeout, connecting).await {
        Err(_) => {
            return Err(retryable(format!(
                "The SSH bastion {address} did not answer within {} seconds.",
                settings.connect_timeout.as_secs()
            )));
        }
        Ok(Err(e)) => {
            if let Some(why) = refused
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                return Err(fatal(why));
            }
            return Err(retryable(format!(
                "Connecting to the SSH bastion {address}: {e}"
            )));
        }
        Ok(Ok(handle)) => handle,
    };
    let user = settings.user.clone();
    let signed_in = match &settings.auth {
        Auth::Password(password) => handle.authenticate_password(user, password).await,
        Auth::Key { key, passphrase } => {
            let key = private_key(key, passphrase.as_deref())?;
            let hash = handle
                .best_supported_rsa_hash()
                .await
                .map_err(|e| retryable(format!("SSH bastion {address}: {e}")))?
                .flatten();
            handle
                .authenticate_publickey(user, PrivateKeyWithHashAlg::new(Arc::new(key), hash))
                .await
        }
    }
    .map_err(|e| retryable(format!("Signing in to the SSH bastion {address}: {e}")))?;
    if !signed_in.success() {
        return Err(fatal(format!(
            "The SSH bastion {address} refused {} as {}.",
            match settings.auth {
                Auth::Password(_) => "the password",
                Auth::Key { .. } => "the private key",
            },
            settings.user
        )));
    }
    let key = seen
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
        .unwrap_or_default();
    Ok((handle, key))
}

/// What tunnels opened in this process have to say (an unchecked host key), for the
/// program's log: [`take_notices`].
static NOTICES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// The notices since the last call, oldest first.
pub fn take_notices() -> Vec<String> {
    std::mem::take(
        &mut *NOTICES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    )
}

/// A local port forwarded through the bastion to the database.
pub struct Tunnel {
    local: SocketAddr,
    host_key: String,
    task: tokio::task::JoinHandle<()>,
    /// Why the last connection could not be forwarded (its socket was closed).
    failure: Arc<std::sync::Mutex<Option<TunnelError>>>,
}

impl Tunnel {
    /// Signs in to the bastion and listens on 127.0.0.1 for connections to forward to
    /// `target_host:target_port` (as the bastion resolves it).
    pub async fn open(
        settings: TunnelSettings,
        target_host: &str,
        target_port: u16,
    ) -> Result<Tunnel, TunnelError> {
        let (handle, host_key) = session(&settings).await?;
        if settings.host_key == HostKey::Any {
            NOTICES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(format!(
                    "The SSH bastion {}:{} has the host key {host_key}, taken unchecked: set \
                 ssh_host_key to it to refuse any other.",
                    settings.host, settings.port
                ));
        }
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(|e| fatal(format!("Listening on 127.0.0.1 for the SSH tunnel: {e}")))?;
        let local = listener
            .local_addr()
            .map_err(|e| fatal(format!("The SSH tunnel's local port: {e}")))?;
        let shared = Arc::new(Mutex::new(handle));
        let target = (target_host.to_string(), target_port);
        let failure = Arc::new(std::sync::Mutex::new(None));
        let failures = failure.clone();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let shared = shared.clone();
                let settings = settings.clone();
                let target = target.clone();
                let failures = failures.clone();
                tokio::spawn(async move {
                    // A failure is kept for the client, then its socket is closed: the
                    // client sees a lost connection.
                    match channel(&shared, &settings, &target, local).await {
                        Ok(channel) => {
                            let (mut socket, mut stream) = (socket, channel.into_stream());
                            let _ = tokio::io::copy_bidirectional(&mut socket, &mut stream).await;
                        }
                        Err(error) => {
                            *failures
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error);
                            drop(socket);
                        }
                    }
                });
            }
        });
        Ok(Tunnel {
            local,
            host_key,
            task,
            failure,
        })
    }

    /// The address database clients connect to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// The bastion's host key, as a `SHA256:` fingerprint.
    pub fn host_key(&self) -> &str {
        &self.host_key
    }

    /// Why the last connection that could not be forwarded was closed: the reason a client's
    /// "connection closed" stands for.
    pub fn take_failure(&self) -> Option<TunnelError> {
        self.failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Why the bastion did not open a channel to the target.
fn refused(target: &(String, u16), error: russh::Error) -> TunnelError {
    use russh::ChannelOpenFailure as Failure;

    let (host, port) = target;
    match error {
        russh::Error::ChannelOpenFailure(Failure::AdministrativelyProhibited) => fatal(format!(
            "The SSH bastion refused to forward connections to {host}:{port} \
             (administratively prohibited): its sshd needs AllowTcpForwarding yes (or local) \
             for this user, and PermitOpen to allow {host}:{port}."
        )),
        russh::Error::ChannelOpenFailure(Failure::ConnectFailed) => retryable(format!(
            "The SSH bastion could not connect to {host}:{port}: is the database reachable from \
             the bastion under that name?"
        )),
        other => retryable(format!(
            "The SSH bastion did not open a channel to {host}:{port}: {other}"
        )),
    }
}

/// A channel to the target for one client connection; the session opened again first if
/// it dropped.
async fn channel(
    shared: &Mutex<client::Handle<Checker>>,
    settings: &TunnelSettings,
    target: &(String, u16),
    local: SocketAddr,
) -> Result<russh::Channel<client::Msg>, TunnelError> {
    async fn open(
        handle: &client::Handle<Checker>,
        target: &(String, u16),
        local: SocketAddr,
    ) -> Result<russh::Channel<client::Msg>, russh::Error> {
        handle
            .channel_open_direct_tcpip(
                target.0.clone(),
                u32::from(target.1),
                local.ip().to_string(),
                u32::from(local.port()),
            )
            .await
    }
    let mut handle = shared.lock().await;
    if !handle.is_closed() {
        match open(&handle, target, local).await {
            Ok(channel) => return Ok(channel),
            // The session works: the bastion refused this channel.
            Err(error @ russh::Error::ChannelOpenFailure(_)) => return Err(refused(target, error)),
            Err(_) => {}
        }
    }
    *handle = session(settings).await?.0;
    open(&handle, target, local)
        .await
        .map_err(|error| refused(target, error))
}

#[cfg(test)]
mod tests;
