#![cfg(all(feature = "server", unix))]
//! The RESP and S3 listeners set TCP keepalive on accepted sockets, as the
//! SQL listener does, so a client that vanished without a FIN frees its
//! connection slot in minutes rather than hours.
//!
//! The servers run in this process, so the test finds the server's end of
//! the connection among the process's file descriptors and reads its options.

use std::net::SocketAddr;
use std::os::fd::BorrowedFd;
use std::sync::Arc;
use std::time::Duration;

use nucleus::config::ServerConfig;
use nucleus::config::tcp::ClientSocketOptions;
use socket2::SockRef;
use tokio::net::{TcpListener, TcpStream};

fn options() -> ClientSocketOptions {
    ClientSocketOptions::from_server(&ServerConfig {
        tcp_keepalives_idle_secs: 45,
        ..ServerConfig::default()
    })
}

/// The keepalive idle time of the server-side socket connected to `client`,
/// or `None` if keepalive is off. Waits for the server to accept.
async fn server_keepalive(listen: SocketAddr, client: &TcpStream) -> Option<Duration> {
    let peer = client.local_addr().unwrap();
    for _ in 0..200 {
        for fd in 0..4096 {
            // SAFETY: the descriptor is only borrowed for these calls; an fd
            // that is not an open socket makes them fail, and it is skipped.
            let fd = unsafe { BorrowedFd::borrow_raw(fd) };
            let sock = SockRef::from(&fd);
            let (Ok(local), Ok(remote)) = (sock.local_addr(), sock.peer_addr()) else {
                continue;
            };
            if local.as_socket() == Some(listen) && remote.as_socket() == Some(peer) {
                // The server applies the options right after accept; give it
                // a moment if this ran first.
                if sock.keepalive().unwrap_or(false) {
                    return sock.tcp_keepalive_time().ok();
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    None
}

#[tokio::test]
async fn resp_sets_keepalive_on_accepted_sockets() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(tokio::sync::Notify::new());
    tokio::spawn(nucleus::resp::server::serve_resp_connections(
        listener,
        Arc::new(nucleus::kv::KvStore::new()),
        None,
        Arc::clone(&shutdown),
        nucleus::resp::server::RespServerConfig {
            socket_options: options(),
            ..Default::default()
        },
    ));
    let client = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        server_keepalive(addr, &client).await,
        Some(Duration::from_secs(45)),
        "the RESP server's socket has no keepalive"
    );
    shutdown.notify_waiters();
}

#[tokio::test]
async fn s3_sets_keepalive_on_accepted_sockets() {
    use nucleus::catalog::Catalog;
    use nucleus::executor::Executor;
    use nucleus::storage::{MvccStorageAdapter, StorageEngine};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let storage: Arc<dyn StorageEngine> = Arc::new(MvccStorageAdapter::new());
    let executor = Arc::new(Executor::new(Arc::new(Catalog::new()), storage));
    tokio::spawn(nucleus::s3::server::serve(
        listener,
        executor,
        Arc::new(nucleus::s3::S3Config {
            access_key: "test".into(),
            secret_key: "test-secret".into(),
            max_object_bytes: 1024,
        }),
        Arc::clone(&shutdown),
        nucleus::s3::S3ServerConfig {
            socket_options: options(),
            ..Default::default()
        },
    ));
    let client = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        server_keepalive(addr, &client).await,
        Some(Duration::from_secs(45)),
        "the S3 gateway's socket has no keepalive"
    );
    shutdown.notify_waiters();
}
