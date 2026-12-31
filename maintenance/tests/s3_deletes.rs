//! Exercise the real signed S3 client through the same table store as VACUUM.
//! Hold replies on loopback so the concurrency check is independent of S3 latency.

use std::fmt::Write as _;
use std::time::Duration;

use fireparq_maintenance::{Lake, S3Options};
use futures::{stream, StreamExt};
use object_store::path::Path;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;

type Results = Vec<object_store::Result<Path>>;

fn part(i: usize) -> Path {
    Path::from(format!("part-{i:05}.parquet"))
}

async fn start(count: usize) -> (TcpListener, JoinHandle<Results>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lake = Lake::s3(
        "fixture",
        "archive",
        &S3Options {
            region: "us-east-1".into(),
            endpoint: Some(format!("http://{}", listener.local_addr().unwrap())),
            allow_http: true,
            access_key_id: Some("test".into()),
            secret_access_key: Some("test".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let store = lake.log_store("logs").unwrap().object_store(None);
    let client = tokio::spawn(async move {
        let keys = stream::iter((0..count).map(|i| Ok(part(i)))).boxed();
        store.delete_stream(keys).collect().await
    });
    (listener, client)
}

struct Request {
    socket: TcpStream,
    keys: Vec<String>,
}

async fn receive(listener: &TcpListener) -> Request {
    let read = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut input = BufReader::new(socket);
        let mut line = String::new();
        input.read_line(&mut line).await.unwrap();
        assert_eq!(line, "POST /fixture?delete HTTP/1.1\r\n");
        let mut length = None;
        let mut signed = false;
        loop {
            line.clear();
            assert_ne!(input.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            } else if name.eq_ignore_ascii_case("authorization") {
                signed = value.trim().starts_with("AWS4-HMAC-SHA256 ");
            }
        }
        assert!(signed);
        let mut body = vec![0; length.unwrap()];
        input.read_exact(&mut body).await.unwrap();
        // The fixture uses only ASCII keys without XML metacharacters.
        let keys = std::str::from_utf8(&body)
            .unwrap()
            .split("<Key>")
            .skip(1)
            .map(|entry| entry.split_once("</Key>").unwrap().0.to_owned())
            .collect();
        Request {
            socket: input.into_inner(),
            keys,
        }
    };
    timeout(Duration::from_secs(10), read)
        .await
        .expect("expected DeleteObjects")
}

enum Reply {
    Success,
    DenyMiddle,
    Truncated,
}

impl Request {
    async fn send_headers(&mut self, reply: Reply) -> String {
        let mut body = String::from("<DeleteResult>");
        for (i, key) in self.keys.iter().enumerate() {
            if matches!(reply, Reply::DenyMiddle) && i == 1 {
                write!(body, "<Error><Key>{key}</Key><Code>AccessDenied</Code><Message>denied</Message></Error>").unwrap();
            } else {
                write!(body, "<Deleted><Key>{key}</Key></Deleted>").unwrap();
            }
        }
        body.push_str("</DeleteResult>");
        let length = body.len();
        if matches!(reply, Reply::Truncated) {
            // Drop the connection after 200 OK and a partial acknowledgement.
            body.truncate(length / 2);
        }
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
        );
        self.socket.write_all(headers.as_bytes()).await.unwrap();
        body
    }

    async fn send_body(mut self, body: &str) {
        self.socket.write_all(body.as_bytes()).await.unwrap();
        self.socket.shutdown().await.unwrap();
    }

    async fn respond(mut self, reply: Reply) {
        let body = self.send_headers(reply).await;
        self.send_body(&body).await;
    }
}

async fn finish(listener: TcpListener, client: JoinHandle<Results>) -> Results {
    tokio::select! {
        result = client => result.unwrap(),
        _ = listener.accept() => panic!("unexpected extra DeleteObjects request"),
        _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("delete stream did not finish"),
    }
}

#[tokio::test]
async fn limits_batches_and_concurrency_and_preserves_input_order() {
    let (listener, client) = start(2003).await;
    let mut sent = Vec::new();
    for _ in 0..5 {
        let mut wave = Vec::new();
        for _ in 0..4 {
            let mut request = receive(&listener).await;
            assert_eq!(request.keys.len(), 100);
            let body = request.send_headers(Reply::Success).await;
            wave.push((request, body));
        }
        // All four returned 200. The per-key response bodies are still pending.
        assert!(timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err());
        wave.sort_by(|(a, _), (b, _)| b.keys[0].cmp(&a.keys[0]));
        for (request, body) in wave {
            sent.extend_from_slice(&request.keys);
            request.send_body(&body).await;
        }
    }
    let tail = receive(&listener).await;
    assert_eq!(tail.keys.len(), 3);
    sent.extend_from_slice(&tail.keys);
    tail.respond(Reply::Success).await;
    let results = finish(listener, client).await;
    let paths: Vec<_> = results.into_iter().map(Result::unwrap).collect();
    assert_eq!(paths, (0..2003).map(part).collect::<Vec<_>>());
    sent.sort();
    let expected: Vec<_> = paths.iter().map(|p| format!("archive/logs/{p}")).collect();
    assert_eq!(sent, expected);
}

#[tokio::test]
async fn reports_per_key_denial_in_place_without_replay() {
    let (listener, client) = start(3).await;
    receive(&listener).await.respond(Reply::DenyMiddle).await;
    let results = finish(listener, client).await;
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap(), &part(0));
    let error = results[1].as_ref().unwrap_err().to_string();
    assert!(error.contains("AccessDenied") && error.contains("part-00001.parquet"));
    assert_eq!(results[2].as_ref().unwrap(), &part(2));
}

#[tokio::test]
async fn truncated_success_response_fails_the_batch_without_replay() {
    let (listener, client) = start(3).await;
    receive(&listener).await.respond(Reply::Truncated).await;
    let results = finish(listener, client).await;
    assert!(!results.is_empty() && results.iter().all(Result::is_err));
    assert!(results[0]
        .as_ref()
        .unwrap_err()
        .to_string()
        .contains("DeleteObjects response body"));
}

async fn advance_body_deadline(seconds: u64) {
    // Let the client start reading the body, then advance its timer.
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
}

#[tokio::test]
async fn accepts_a_complete_body_after_the_default_deadline() {
    let (listener, client) = start(3).await;
    let mut request = receive(&listener).await;
    let body = request.send_headers(Reply::Success).await;
    request
        .socket
        .write_all(&body.as_bytes()[..10])
        .await
        .unwrap();
    advance_body_deadline(45).await;
    request.send_body(&body[10..]).await;
    let results = finish(listener, client).await;
    assert_eq!(
        results.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
        (0..3).map(part).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn stalled_delete_body_still_times_out_without_replay() {
    let (listener, client) = start(3).await;
    let mut request = receive(&listener).await;
    request.send_headers(Reply::Success).await;
    advance_body_deadline(121).await;
    let results = finish(listener, client).await;
    assert!(!results.is_empty() && results.iter().all(Result::is_err));
    assert!(results[0]
        .as_ref()
        .unwrap_err()
        .to_string()
        .contains("DeleteObjects response body"));
}
