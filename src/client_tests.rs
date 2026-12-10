use super::*;
use serde_json::{json, Value};
use tokio::net::TcpListener;

#[test]
fn parses_pool_urls() {
    for (url, host, port, authority, prefix) in [
        (
            "http://example.test",
            "example.test",
            80,
            "example.test",
            "",
        ),
        ("HTTP://localhost/", "localhost", 80, "localhost", ""),
        (
            "http://127.0.0.1:3419/pool/api%20v1/",
            "127.0.0.1",
            3419,
            "127.0.0.1:3419",
            "/pool/api%20v1",
        ),
        ("http://[::1]:3419/a", "::1", 3419, "[::1]:3419", "/a"),
    ] {
        let client: PoolClient = url.parse().unwrap();
        assert_eq!(client.host, host);
        assert_eq!(client.port, port);
        assert_eq!(client.authority, authority);
        assert_eq!(client.prefix, prefix);
    }
    for url in [
        "https://localhost",
        "http://",
        "http:///v1",
        "http://user@localhost",
        "http://local..host",
        "http://::1",
        "http://[::1",
        "http://127.0.0.1:0",
        "http://[::1]:0",
        "http://localhost:",
        "http://localhost:65536",
        "http://localhost?query",
        "http://localhost/path#fragment",
        "http://localhost/path%",
        "http://localhost/path\r\n",
    ] {
        assert_eq!(
            url.parse::<PoolClient>().unwrap_err().kind(),
            io::ErrorKind::InvalidInput,
            "{url:?}"
        );
    }
}

async fn request(listener: &TcpListener) -> (TcpStream, String) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut request = String::new();
    while !request.ends_with("\r\n\r\n") {
        assert_ne!(reader.read_line(&mut request).await.unwrap(), 0);
    }
    (reader.into_inner(), request)
}

#[tokio::test]
async fn requests_use_prefix_host_and_received_etag() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client: PoolClient = format!("http://localhost:{port}/pool/").parse().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, first) = request(&listener).await;
        assert!(first.starts_with("GET /pool/v1/health HTTP/1.1\r\n"));
        assert!(first.contains(&format!("Host: localhost:{port}\r\n")));
        assert!(!first.contains("If-None-Match"));
        let body = json!({
            "state": "ready",
            "native_syncing": false,
            "native_sync_status": "ready",
            "pool_recovering": false,
            "native_peers": 2,
            "pool_peers": 3
        })
        .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nETag: W/\"one\"\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();

        let (mut stream, second) = request(&listener).await;
        assert!(second.contains("If-None-Match: W/\"one\"\r\n"));
        stream
            .write_all(b"HTTP/1.1 304 Not Modified\r\nContent-Length: 1024\r\n\r\n")
            .await
            .unwrap();
    });
    let (health, etag) = client.health(None).await.unwrap().unwrap();
    assert_eq!(health.state, "ready");
    assert_eq!(health.pool_peers, 3);
    assert_eq!(etag.as_deref(), Some("W/\"one\""));
    assert!(client.health(etag.as_deref()).await.unwrap().is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn reads_chunked_json_with_extensions_and_trailers() {
    let response = b"HTTP/1.1 200 OK\r\nTRANSFER-ENCODING: Chunked\r\nETag: \"tag\"\r\n\r\n4;ext=foo\r\n{\"a\"\r\n3\r\n:1}\r\n0\r\nX-Final: yes\r\n\r\n";
    let (body, etag) = read_response::<Value>(&response[..], "/", false, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(body, json!({"a": 1}));
    assert_eq!(etag.as_deref(), Some("\"tag\""));
}

#[tokio::test]
async fn skips_informational_heads_within_the_response_head_budget() {
    let response = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nETag: \"hint\"\r\n\r\nHTTP/1.1 200 OK\r\nETag: \"final\"\r\nContent-Length: 2\r\n\r\n{}";
    let (body, etag) = read_response::<Value>(&response[..], "/", false, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(body, json!({}));
    assert_eq!(etag.as_deref(), Some("\"final\""));

    let interim = b"HTTP/1.1 100 Continue\r\n\r\n";
    let mut oversized = interim.repeat(MAX_HEAD / interim.len());
    oversized.extend_from_slice(response);
    assert!(read_response::<Value>(&oversized[..], "/", false, false)
        .await
        .is_err());
}

#[tokio::test]
async fn ignores_malformed_response_etags_and_rejects_them_as_request_tags() {
    let client: PoolClient = "http://localhost".parse().unwrap();
    for tag in [
        "*",
        "bare",
        "\"one\", \"two\"",
        "\"has space\"",
        "w/\"tag\"",
        "\"open",
    ] {
        let response = format!("HTTP/1.1 200 OK\r\nETag: {tag}\r\nContent-Length: 2\r\n\r\n{{}}");
        let (body, etag) = read_response::<Value>(response.as_bytes(), "/", false, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(body, json!({}));
        assert_eq!(etag, None, "{tag:?}");
        assert_eq!(
            client.health(Some(tag)).await.unwrap_err().to_string(),
            "invalid ETag"
        );
    }
}

#[tokio::test]
async fn rejects_oversized_truncated_or_ambiguous_responses() {
    for response in [
        &b"HTTP/1.1 200 OK\r\nContent-Length: 16777217\r\n\r\n"[..],
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{",
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n{}",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1000001\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n1000000\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\n\n0\r\n\r\n",
    ] {
        assert!(read_response::<Value>(response, "/", false, false)
            .await
            .is_err());
    }
}

#[tokio::test]
async fn only_optional_routes_accept_not_found() {
    let response = b"HTTP/1.1 404 Not Found\r\nContent-Length: 21\r\nConnection: close\r\n\r\n{\"error\":\"not found\"}";
    assert!(read_response::<Value>(&response[..], "/", false, true)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        read_response::<Value>(&response[..], "/v1/pool", false, false)
            .await
            .unwrap_err()
            .to_string(),
        "GET /v1/pool returned HTTP 404"
    );
}

#[tokio::test]
async fn splits_inclusive_header_ranges_at_two_thousand() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client: PoolClient = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let server = tokio::spawn(async move {
        for (from, to) in [(1, 2_000), (2_001, 4_000), (4_001, 4_001)] {
            let (mut stream, request) = request(&listener).await;
            assert!(request.starts_with(&format!(
                "GET /v1/grin/headers?from={from}&to={to} HTTP/1.1\r\n"
            )));
            let body =
                json!({"headers": [{"height": to, "hash": format!("{to:064x}")}]}).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let headers = client.headers(1, 4_001).await.unwrap();
    assert_eq!(
        headers
            .into_iter()
            .map(|header| header.height)
            .collect::<Vec<_>>(),
        [2_000, 4_000, 4_001]
    );
    server.await.unwrap();
}
