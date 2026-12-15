//! Socket options for accepted client connections, from `[server]`.
//!
//! A client that disappears without a FIN (a crashed host, a dropped NAT
//! mapping, a pulled cable) leaves its connection open on the server until the
//! kernel notices. With the OS defaults that takes about two hours, and in the
//! meantime the connection holds a `max_connections` slot, so a flapping
//! network can exhaust the pool. Keepalive probes with PostgreSQL-like timings
//! find such a peer in about two minutes.

use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};

use super::ServerConfig;

/// Platforms where socket2 can set the probe interval and count.
macro_rules! cfg_keepalive_interval_and_count {
    ($($item:tt)*) => {
        #[cfg(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "illumos",
            target_os = "ios",
            target_os = "linux",
            target_os = "macos",
            target_os = "netbsd",
            target_os = "windows",
        ))]
        $($item)*
    };
}

/// The keepalive settings `server` asks for; a 0 field keeps the OS default.
pub fn keepalive_for(server: &ServerConfig) -> TcpKeepalive {
    #[allow(unused_mut)]
    let mut ka = TcpKeepalive::new();
    if server.tcp_keepalives_idle_secs > 0 {
        ka = ka.with_time(Duration::from_secs(server.tcp_keepalives_idle_secs));
    }
    cfg_keepalive_interval_and_count! {
        {
            if server.tcp_keepalives_interval_secs > 0 {
                ka = ka.with_interval(Duration::from_secs(server.tcp_keepalives_interval_secs));
            }
            if server.tcp_keepalives_count > 0 {
                ka = ka.with_retries(server.tcp_keepalives_count);
            }
        }
    }
    ka
}

/// Apply `[server]`'s TCP options to an accepted client socket:
/// `SO_KEEPALIVE` with the configured idle time, interval and probe count,
/// and on Linux `TCP_USER_TIMEOUT`.
///
/// A failure is returned rather than dropping the connection; the caller logs
/// it and serves the client with whatever the OS default is.
pub fn configure_client_socket(
    stream: &tokio::net::TcpStream,
    server: &ServerConfig,
) -> std::io::Result<()> {
    ClientSocketOptions::from_server(server).apply(stream)
}

/// `[server]`'s TCP options, detached from the config so that the listeners
/// that take their own config struct (RESP, S3) can carry them. The default
/// applies nothing, which keeps the OS defaults.
#[derive(Clone, Debug, Default)]
pub struct ClientSocketOptions {
    keepalive: Option<TcpKeepalive>,
    user_timeout: Option<Duration>,
}

impl ClientSocketOptions {
    /// The options `[server]` asks for: keepalive always on, with its
    /// timings, and `TCP_USER_TIMEOUT` when set.
    pub fn from_server(server: &ServerConfig) -> Self {
        Self {
            keepalive: Some(keepalive_for(server)),
            user_timeout: (server.tcp_user_timeout_ms > 0)
                .then(|| Duration::from_millis(server.tcp_user_timeout_ms)),
        }
    }

    /// Apply the options to an accepted socket. `TCP_USER_TIMEOUT` applies
    /// on Linux only and is ignored elsewhere.
    pub fn apply(&self, stream: &tokio::net::TcpStream) -> std::io::Result<()> {
        let sock = SockRef::from(stream);
        if let Some(ka) = &self.keepalive {
            sock.set_tcp_keepalive(ka)?;
        }
        #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
        if let Some(t) = self.user_timeout {
            sock.set_tcp_user_timeout(Some(t))?;
        }
        #[cfg(not(any(target_os = "android", target_os = "fuchsia", target_os = "linux")))]
        let _ = self.user_timeout;
        Ok(())
    }
}

/// `server.idle_timeout_secs` as the idle-session timeout to hand the
/// connection loop; `None` when it is 0 (off).
pub fn idle_session_timeout(server: &ServerConfig) -> Option<Duration> {
    (server.idle_timeout_secs > 0).then(|| Duration::from_secs(server.idle_timeout_secs))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::{TcpListener, TcpStream};

    async fn accepted_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (server, client)
    }

    #[tokio::test]
    async fn options_are_set_on_an_accepted_socket() {
        let (server, _client) = accepted_pair().await;
        let cfg = ServerConfig {
            tcp_keepalives_idle_secs: 45,
            tcp_keepalives_interval_secs: 7,
            tcp_keepalives_count: 4,
            tcp_user_timeout_ms: 30_000,
            ..ServerConfig::default()
        };
        configure_client_socket(&server, &cfg).unwrap();

        let sock = SockRef::from(&server);
        assert!(sock.keepalive().unwrap(), "SO_KEEPALIVE must be on");
        assert_eq!(sock.tcp_keepalive_time().unwrap(), Duration::from_secs(45));
        cfg_keepalive_interval_and_count! {
            {
                assert_eq!(sock.tcp_keepalive_interval().unwrap(), Duration::from_secs(7));
                assert_eq!(sock.tcp_keepalive_retries().unwrap(), 4);
            }
        }
        #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
        assert_eq!(
            sock.tcp_user_timeout().unwrap(),
            Some(Duration::from_millis(30_000))
        );
    }

    #[tokio::test]
    async fn defaults_detect_a_dead_peer_in_about_two_minutes() {
        let (server, _client) = accepted_pair().await;
        configure_client_socket(&server, &ServerConfig::default()).unwrap();
        let sock = SockRef::from(&server);
        assert!(sock.keepalive().unwrap());
        assert_eq!(sock.tcp_keepalive_time().unwrap(), Duration::from_secs(60));
        cfg_keepalive_interval_and_count! {
            {
                assert_eq!(sock.tcp_keepalive_interval().unwrap(), Duration::from_secs(10));
                assert_eq!(sock.tcp_keepalive_retries().unwrap(), 6);
            }
        }
    }

    #[tokio::test]
    async fn zero_keeps_the_os_default() {
        let (server, _client) = accepted_pair().await;
        let sock = SockRef::from(&server);
        let os_time = sock.tcp_keepalive_time().unwrap();
        let cfg = ServerConfig {
            tcp_keepalives_idle_secs: 0,
            tcp_keepalives_interval_secs: 0,
            tcp_keepalives_count: 0,
            tcp_user_timeout_ms: 0,
            ..ServerConfig::default()
        };
        configure_client_socket(&server, &cfg).unwrap();
        assert!(
            sock.keepalive().unwrap(),
            "SO_KEEPALIVE is on even with OS timings"
        );
        assert_eq!(sock.tcp_keepalive_time().unwrap(), os_time);
    }

    #[test]
    fn idle_session_timeout_is_off_at_zero() {
        assert_eq!(idle_session_timeout(&ServerConfig::default()), None);
        let cfg = ServerConfig {
            idle_timeout_secs: 90,
            ..ServerConfig::default()
        };
        assert_eq!(idle_session_timeout(&cfg), Some(Duration::from_secs(90)));
    }
}
