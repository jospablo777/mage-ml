//! Tunnels through an SSH server in the test process (russh's server), to an echo server.

use std::sync::Mutex as StdMutex;

use russh::Channel;
use russh::keys::ssh_key::LineEnding;
use russh::keys::{Algorithm, PrivateKey};
use russh::server::{self, Auth as ServerAuth, ChannelOpenHandle, Msg, Session};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::*;

fn key() -> PrivateKey {
    PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).unwrap()
}

struct Bastion {
    password: String,
    client_key: Option<PublicKey>,
    /// Whether it forwards connections (sshd's `AllowTcpForwarding`).
    forwards: bool,
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "russh's Handler trait has async methods"
)]
impl server::Handler for Bastion {
    type Error = russh::Error;

    async fn auth_password(
        &mut self,
        user: &str,
        password: &str,
    ) -> Result<ServerAuth, Self::Error> {
        Ok(if user == "mage" && password == self.password {
            ServerAuth::Accept
        } else {
            ServerAuth::reject()
        })
    }

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: server::VerifiedPublicKey<'_>,
    ) -> Result<ServerAuth, Self::Error> {
        let known = self
            .client_key
            .as_ref()
            .is_some_and(|k| k.key_data() == key.public_key.key_data());
        Ok(if user == "mage" && known {
            ServerAuth::Accept
        } else {
            ServerAuth::reject()
        })
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host: &str,
        port: u32,
        _: &str,
        _: u32,
        reply: ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<(), Self::Error> {
        if !self.forwards {
            reply
                .reject(russh::ChannelOpenFailure::AdministrativelyProhibited)
                .await;
            return Ok(());
        }
        reply.accept().await;
        let target = format!("{host}:{port}");
        tokio::spawn(async move {
            if let Ok(mut tcp) = TcpStream::connect(target).await {
                let mut stream = channel.into_stream();
                let _ = tokio::io::copy_bidirectional(&mut tcp, &mut stream).await;
            }
        });
        Ok(())
    }
}

/// A bastion on a free port: its address, its host key, and its connections (to cut them).
struct Running {
    port: u16,
    host_key: PublicKey,
    sessions: Arc<StdMutex<Vec<tokio::task::JoinHandle<()>>>>,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
}

async fn bastion(password: &str, client_key: Option<PublicKey>) -> Running {
    bastion_forwarding(password, client_key, true).await
}

async fn bastion_forwarding(
    password: &str,
    client_key: Option<PublicKey>,
    forwards: bool,
) -> Running {
    let server_key = key();
    let host_key = server_key.public_key().clone();
    let config = Arc::new(server::Config {
        keys: vec![server_key],
        auth_rejection_time: Duration::from_millis(1),
        auth_rejection_time_initial: Some(Duration::ZERO),
        ..Default::default()
    });
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let sessions = Arc::new(StdMutex::new(Vec::new()));
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (kept, count, password) = (sessions.clone(), accepted.clone(), password.to_string());
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let handler = Bastion {
                password: password.clone(),
                client_key: client_key.clone(),
                forwards,
            };
            let config = config.clone();
            // The session runs on its own task: a pipe between it and the socket, cut by
            // aborting its task, drops the connection.
            let (outer, inner) = tokio::io::duplex(1 << 16);
            kept.lock().unwrap().push(tokio::spawn(async move {
                let (mut socket, mut outer) = (socket, outer);
                let _ = tokio::io::copy_bidirectional(&mut socket, &mut outer).await;
            }));
            tokio::spawn(async move {
                if let Ok(running) = server::run_stream(config, inner, handler).await {
                    let _ = running.await;
                }
            });
        }
    });
    Running {
        port,
        host_key,
        sessions,
        accepted,
    }
}

/// A server answering each line with itself.
async fn echo() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                while let Ok(n) = socket.read(&mut buffer).await {
                    if n == 0 || socket.write_all(&buffer[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    port
}

fn settings(port: u16, auth: Auth, host_key: HostKey) -> TunnelSettings {
    TunnelSettings {
        host: "127.0.0.1".into(),
        port,
        user: "mage".into(),
        auth,
        host_key,
        connect_timeout: Duration::from_secs(5),
    }
}

async fn round_trip(tunnel: &Tunnel, text: &[u8]) {
    let mut client = TcpStream::connect(tunnel.local_addr()).await.unwrap();
    client.write_all(text).await.unwrap();
    let mut answer = vec![0u8; text.len()];
    tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut answer))
        .await
        .expect("no answer through the tunnel")
        .unwrap();
    assert_eq!(answer, text);
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_are_forwarded_with_a_password() {
    let (target, ssh) = (echo().await, bastion("secret", None).await);
    let tunnel = Tunnel::open(
        settings(ssh.port, Auth::Password("secret".into()), HostKey::Any),
        "127.0.0.1",
        target,
    )
    .await
    .unwrap();
    assert!(tunnel.local_addr().ip().is_loopback());
    assert_eq!(tunnel.host_key(), fingerprint(&ssh.host_key));
    // Several at once, and a large write.
    let big: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    tokio::join!(
        round_trip(&tunnel, b"one"),
        round_trip(&tunnel, b"two"),
        round_trip(&tunnel, &big)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn private_keys_sign_in_as_text_files_and_with_passphrases() {
    let client = key();
    let (target, ssh) = (
        echo().await,
        bastion("unused", Some(client.public_key().clone())).await,
    );
    let text = client.to_openssh(LineEnding::LF).unwrap().to_string();
    let file = std::env::temp_dir().join(format!("mage-tunnel-key-{}", std::process::id()));
    std::fs::write(&file, &text).unwrap();
    let encrypted = client
        .encrypt(&mut rand::rng(), "phrase")
        .unwrap()
        .to_openssh(LineEnding::LF)
        .unwrap()
        .to_string();
    for (key, passphrase) in [
        (text.clone(), None),
        (file.display().to_string(), None),
        (encrypted.clone(), Some("phrase".to_string())),
    ] {
        let auth = Auth::Key { key, passphrase };
        let tunnel = Tunnel::open(settings(ssh.port, auth, HostKey::Any), "127.0.0.1", target)
            .await
            .unwrap();
        round_trip(&tunnel, b"signed in").await;
    }
    std::fs::remove_file(&file).unwrap();
    let error = |key: String, passphrase: Option<&str>| {
        let auth = Auth::Key {
            key,
            passphrase: passphrase.map(str::to_string),
        };
        Tunnel::open(settings(ssh.port, auth, HostKey::Any), "127.0.0.1", target)
    };
    let missing = error(encrypted.clone(), None).await.err().unwrap();
    assert!(missing.message.contains("ssh_pkey_passphrase"), "{missing}");
    assert!(!missing.retryable);
    let wrong = error(encrypted, Some("other")).await.err().unwrap();
    assert!(wrong.message.contains("cannot be read"), "{wrong}");
    let neither = error("/no/such/key".into(), None).await.err().unwrap();
    assert!(neither.message.contains("neither a file"), "{neither}");
    let other = key().to_openssh(LineEnding::LF).unwrap().to_string();
    let refused = error(other, None).await.err().unwrap();
    assert!(
        refused.message.contains("refused the private key as mage"),
        "{refused}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_password_and_an_unreachable_bastion_say_so() {
    let ssh = bastion("secret", None).await;
    let error = Tunnel::open(
        settings(ssh.port, Auth::Password("wrong".into()), HostKey::Any),
        "127.0.0.1",
        1,
    )
    .await
    .err()
    .unwrap();
    assert!(
        error.message.contains("refused the password as mage"),
        "{error}"
    );
    assert!(!error.retryable);
    let closed = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = closed.local_addr().unwrap().port();
    drop(closed);
    let error = Tunnel::open(
        settings(port, Auth::Password("secret".into()), HostKey::Any),
        "127.0.0.1",
        1,
    )
    .await
    .err()
    .unwrap();
    assert!(error.retryable, "{error}");
    assert!(
        error.message.contains("Connecting to the SSH bastion"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_host_key_is_checked_when_one_is_given() {
    let (target, ssh) = (echo().await, bastion("secret", None).await);
    let open = |host_key| {
        Tunnel::open(
            settings(ssh.port, Auth::Password("secret".into()), host_key),
            "127.0.0.1",
            target,
        )
    };
    let line = ssh.host_key.to_openssh().unwrap();
    let known = std::env::temp_dir().join(format!("mage-known-hosts-{}", std::process::id()));
    std::fs::write(&known, format!("[127.0.0.1]:{} {line}\n", ssh.port)).unwrap();
    for host_key in [
        HostKey::Pinned(fingerprint(&ssh.host_key)),
        HostKey::Pinned(line.clone()),
        HostKey::KnownHosts(known.clone()),
    ] {
        round_trip(&open(host_key).await.unwrap(), b"checked").await;
    }
    let other = key().public_key().clone();
    std::fs::write(
        &known,
        format!("[127.0.0.1]:{} {}\n", ssh.port, other.to_openssh().unwrap()),
    )
    .unwrap();
    for (host_key, says) in [
        (
            HostKey::Pinned(fingerprint(&other)),
            "not the one in ssh_host_key",
        ),
        (
            HostKey::Pinned(other.to_openssh().unwrap()),
            "not the one in ssh_host_key",
        ),
        (
            HostKey::Pinned("not a key".into()),
            "neither a SHA256: fingerprint",
        ),
        (HostKey::KnownHosts(known.clone()), "does not hold"),
    ] {
        let error = open(host_key).await.err().unwrap();
        assert!(error.message.contains(says), "{error}");
        assert!(!error.retryable);
    }
    std::fs::write(&known, "").unwrap();
    let error = open(HostKey::KnownHosts(known.clone()))
        .await
        .err()
        .unwrap();
    assert!(
        error.message.contains("does not list the bastion"),
        "{error}"
    );
    std::fs::remove_file(&known).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_session_is_opened_again() {
    let (target, ssh) = (echo().await, bastion("secret", None).await);
    let tunnel = Tunnel::open(
        settings(ssh.port, Auth::Password("secret".into()), HostKey::Any),
        "127.0.0.1",
        target,
    )
    .await
    .unwrap();
    round_trip(&tunnel, b"before").await;
    for session in ssh.sessions.lock().unwrap().drain(..) {
        session.abort();
    }
    // The client notices the closed connection, then the next connection signs in again.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut client = TcpStream::connect(tunnel.local_addr()).await.unwrap();
        client.write_all(b"after").await.unwrap();
        let mut answer = [0u8; 5];
        let read = tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut answer));
        if matches!(read.await, Ok(Ok(_))) {
            assert_eq!(&answer, b"after");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the tunnel did not heal"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(ssh.accepted.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bastion_that_does_not_forward_says_how_to_allow_it() {
    let ssh = bastion_forwarding("secret", None, false).await;
    let tunnel = Tunnel::open(
        settings(ssh.port, Auth::Password("secret".into()), HostKey::Any),
        "db.internal",
        3306,
    )
    .await
    .unwrap();
    let mut client = TcpStream::connect(tunnel.local_addr()).await.unwrap();
    let mut buffer = [0u8; 1];
    // Closed: the client reads the end of the stream.
    let read = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buffer)).await;
    assert!(matches!(read, Ok(Ok(0) | Err(_))), "{read:?}");
    let failure = tunnel.take_failure().expect("the reason is kept");
    assert!(failure.message.contains("db.internal:3306"), "{failure}");
    assert!(failure.message.contains("AllowTcpForwarding"), "{failure}");
    assert!(!failure.retryable);
    assert!(tunnel.take_failure().is_none());
}

#[test]
fn passwords_and_keys_stay_out_of_debug_output() {
    let auth = Auth::Key {
        key: "-----BEGIN OPENSSH PRIVATE KEY-----".into(),
        passphrase: Some("phrase".into()),
    };
    let text = format!("{:?}", settings(22, auth, HostKey::Any));
    assert!(
        !text.contains("BEGIN") && !text.contains("phrase"),
        "{text}"
    );
    let text = format!("{:?}", Auth::Password("secret".into()));
    assert!(!text.contains("secret"));
}
