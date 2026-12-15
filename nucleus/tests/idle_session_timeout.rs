#![cfg(feature = "server")]
//! `server.idle_timeout_secs` ends a session that sends nothing for that long,
//! and only when it is set.
//!
//! The setting was parsed and documented (default 300 s) but read nowhere, so
//! it did nothing. It is now an idle-session timeout like PostgreSQL's
//! `idle_session_timeout`, off by default: enabling it at 300 s would have
//! started closing the healthy idle connections client pools keep.
//!
//! Raw sockets, as in `terminate_closes_socket.rs`: the observable contract is
//! "the server sends FATAL 57P05 and then FIN", and a driver would hide both
//! behind its own reconnect logic.

use std::sync::Arc;
use std::time::Duration;

use nucleus::catalog::Catalog;
use nucleus::executor::Executor;
use nucleus::storage::{MvccStorageAdapter, StorageEngine};
use nucleus::wire::{NucleusHandler, NucleusServer, process_socket_with_idle_timeout};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start(idle_timeout: Option<Duration>) -> u16 {
    let catalog = Arc::new(Catalog::new());
    let storage: Arc<dyn StorageEngine> = Arc::new(MvccStorageAdapter::new());
    let executor = Arc::new(Executor::new(catalog, storage));
    let handler = Arc::new(NucleusHandler::new(executor));
    let server = Arc::new(NucleusServer::new(handler));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((s, _)) = listener.accept().await else {
                break;
            };
            let srv = server.clone();
            tokio::spawn(async move {
                let _ = process_socket_with_idle_timeout(
                    s,
                    None::<pgwire::tokio::TlsAcceptor>,
                    srv,
                    idle_timeout,
                )
                .await;
            });
        }
    });
    port
}

/// Startup, then read until ReadyForQuery ('Z') so the connection is live.
async fn startup(sock: &mut TcpStream) {
    let params = b"user\0postgres\0database\0postgres\0\0";
    let mut body = Vec::new();
    body.extend_from_slice(&196_608i32.to_be_bytes()); // protocol 3.0
    body.extend_from_slice(params);
    let mut msg = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    msg.extend_from_slice(&body);
    sock.write_all(&msg).await.unwrap();
    read_until_ready(sock).await;
}

async fn read_until_ready(sock: &mut TcpStream) {
    let mut seen = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(10), sock.read(&mut buf))
            .await
            .expect("timed out waiting for ReadyForQuery")
            .unwrap();
        assert!(n > 0, "server closed before ReadyForQuery");
        seen.extend_from_slice(&buf[..n]);
        // ReadyForQuery is 'Z' + int32 len(5) + one status byte.
        if seen.len() >= 6 && seen[seen.len() - 6] == b'Z' {
            return;
        }
    }
}

async fn simple_query(sock: &mut TcpStream, sql: &str) {
    let mut msg = vec![b'Q'];
    msg.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
    msg.extend_from_slice(sql.as_bytes());
    msg.push(0);
    sock.write_all(&msg).await.unwrap();
    read_until_ready(sock).await;
}

/// Everything the server sends until it closes, or `None` if it is still open
/// after `within`.
async fn read_to_close(sock: &mut TcpStream, within: Duration) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [0u8; 1024];
    let deadline = tokio::time::Instant::now() + within;
    loop {
        match tokio::time::timeout_at(deadline, sock.read(&mut buf)).await {
            Err(_) => return None,
            Ok(Ok(0)) | Ok(Err(_)) => return Some(out),
            Ok(Ok(n)) => out.extend_from_slice(&buf[..n]),
        }
    }
}

#[tokio::test]
async fn an_idle_session_is_closed_when_the_timeout_is_set() {
    let port = start(Some(Duration::from_millis(400))).await;
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    startup(&mut sock).await;

    let sent = read_to_close(&mut sock, Duration::from_secs(10))
        .await
        .expect("an idle session must be closed once the idle timeout passes");
    assert_eq!(
        sent.first(),
        Some(&b'E'),
        "expected an ErrorResponse, got {sent:?}"
    );
    let text = String::from_utf8_lossy(&sent);
    assert!(text.contains("FATAL"), "{text}");
    assert!(text.contains("57P05"), "{text}");
}

#[tokio::test]
async fn activity_resets_the_idle_clock() {
    let port = start(Some(Duration::from_millis(800))).await;
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    startup(&mut sock).await;
    // Four queries 300 ms apart span 1.2 s, longer than the timeout, but no
    // single gap reaches it.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        simple_query(&mut sock, "SELECT 1").await;
    }
    // And once the client stops, the session is closed.
    assert!(
        read_to_close(&mut sock, Duration::from_secs(10))
            .await
            .is_some(),
        "the session must still time out after the activity stops"
    );
}

#[tokio::test]
async fn an_idle_session_stays_open_when_the_timeout_is_off() {
    let port = start(None).await;
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    startup(&mut sock).await;

    assert!(
        read_to_close(&mut sock, Duration::from_millis(1500))
            .await
            .is_none(),
        "with idle_timeout_secs = 0 an idle session must stay open"
    );
    // And it still works.
    simple_query(&mut sock, "SELECT 1").await;
}

/// Send one frontend message: a type byte and a body.
async fn send_msg(sock: &mut TcpStream, kind: u8, body: &[u8]) {
    let mut msg = vec![kind];
    msg.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    msg.extend_from_slice(body);
    sock.write_all(&msg).await.unwrap();
}

/// Read until the server has sent a message of type `kind`.
async fn read_until_kind(sock: &mut TcpStream, kind: u8) -> Vec<u8> {
    let mut seen = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(10), sock.read(&mut buf))
            .await
            .expect("timed out waiting for the server")
            .unwrap();
        assert!(n > 0, "server closed the connection: {seen:?}");
        seen.extend_from_slice(&buf[..n]);
        // Walk the complete messages received so far.
        let mut i = 0;
        while i + 5 <= seen.len() {
            let len = i32::from_be_bytes(seen[i + 1..i + 5].try_into().unwrap()) as usize;
            if i + 1 + len > seen.len() {
                break;
            }
            if seen[i] == kind {
                return seen;
            }
            i += 1 + len;
        }
    }
}

/// A COPY FROM STDIN waiting for the client's data is not idle: PostgreSQL
/// does not time it out, and a client streaming a large file in slow chunks
/// must not be cut off between them.
#[tokio::test]
async fn copy_from_stdin_is_not_idle() {
    let port = start(Some(Duration::from_millis(400))).await;
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    startup(&mut sock).await;
    simple_query(&mut sock, "CREATE TABLE copy_idle (a INT)").await;

    send_msg(&mut sock, b'Q', b"COPY copy_idle FROM STDIN\0").await;
    read_until_kind(&mut sock, b'G').await; // CopyInResponse

    // Two pauses, each longer than the idle timeout, between chunks.
    tokio::time::sleep(Duration::from_millis(1000)).await;
    send_msg(&mut sock, b'd', b"1\n").await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    send_msg(&mut sock, b'd', b"2\n").await;
    send_msg(&mut sock, b'c', b"").await; // CopyDone
    let reply = read_until_kind(&mut sock, b'Z').await;
    let text = String::from_utf8_lossy(&reply);
    assert!(!text.contains("57P05"), "COPY was timed out: {text}");
    assert!(text.contains("COPY 2"), "COPY did not complete: {text}");
}
