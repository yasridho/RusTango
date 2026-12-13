use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

fn serve_once(reply: Vec<u8>) -> (Url, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = Url::parse(&format!(
        "http://{}/resource",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(HTTP_TIMEOUT)).unwrap();
        let mut headers = Vec::new();
        let mut byte = [0];
        while !headers.ends_with(b"\r\n\r\n") && headers.len() < 8192 {
            socket.read_exact(&mut byte).unwrap();
            headers.push(byte[0]);
        }
        let _ = socket.write_all(&reply); // The client can cancel or reject an oversized body.
    });
    (url, server)
}

fn test_client() -> Client {
    Client::builder().no_proxy().build().unwrap()
}

#[tokio::test]
async fn style_absence_is_separate_from_malformed_data_and_server_failure() {
    let client = test_client();
    let permits = Semaphore::new(1);
    for (status, body, missing) in [
        ("200 OK", &[0xff, 0xd8, 0xff, 0xd9][..], true),
        ("404 Not Found", &b"missing"[..], true),
        ("200 OK", &b"{broken json"[..], false),
        ("200 OK", &b"<html>error</html>"[..], false),
        ("500 Internal Server Error", &b"failure"[..], false),
    ] {
        let mut reply = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        reply.extend_from_slice(body);
        let (url, server) = serve_once(reply);
        let response = public_response(&client, client.get(url).build().unwrap(), &permits).await;
        let style = decode_message_style(response);
        if missing {
            assert_eq!(style.unwrap(), None);
        } else {
            assert!(style.is_err());
        }
        server.join().unwrap();
    }
}

#[tokio::test]
async fn oversized_content_is_rejected_with_or_without_content_length() {
    let client = test_client();
    let permits = Semaphore::new(1);
    let size = MAX_PUBLIC_RESPONSE_BYTES + 1;
    let declared =
        format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n")
            .into_bytes();
    let mut chunked = format!(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{size:x}\r\n"
    )
    .into_bytes();
    chunked.extend(std::iter::repeat_n(b'x', size));
    chunked.extend_from_slice(b"\r\n0\r\n\r\n");
    for reply in [declared, chunked] {
        let (url, server) = serve_once(reply);
        let response = public_response(&client, client.get(url).build().unwrap(), &permits).await;
        assert!(
            matches!(response, Err(ClientError::ResponseTooLarge { limit }) if limit == MAX_PUBLIC_RESPONSE_BYTES)
        );
        server.join().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn deadline_includes_waiting_for_http_capacity() {
    let client = test_client();
    let request = client.get("http://unused.invalid/").build().unwrap();
    let result = public_response(&client, request, &Semaphore::new(0)).await;
    assert!(matches!(result, Err(ClientError::Timeout)));
}

#[tokio::test]
async fn cancelling_an_incomplete_response_releases_capacity() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let (headers_sent, received) = tokio::sync::oneshot::channel();
    let (finish, finishing) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(HTTP_TIMEOUT)).unwrap();
        let mut byte = [0];
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            socket.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nx")
            .unwrap();
        let _ = headers_sent.send(());
        let _ = finishing.recv_timeout(HTTP_TIMEOUT);
    });
    let permits = Arc::new(Semaphore::new(1));
    let task_permits = Arc::clone(&permits);
    let request = tokio::spawn(async move {
        let client = test_client();
        public_response(&client, client.get(url).build().unwrap(), &task_permits).await
    });
    received.await.unwrap();
    assert_eq!(permits.available_permits(), 0);
    request.abort();
    assert!(matches!(request.await, Err(error) if error.is_cancelled()));
    assert_eq!(permits.available_permits(), 1);
    finish.send(()).unwrap();
    server.join().unwrap();
}

#[tokio::test]
async fn successful_http_content_keeps_exact_bytes_and_modification_date() {
    let (url, server) = serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nLast-Modified: Wed, 18 Nov 2026 23:17:38 GMT\r\nConnection: close\r\n\r\np=210".to_vec());
    let client = test_client();
    let response = public_response(
        &client,
        client.get(url).build().unwrap(),
        &Semaphore::new(1),
    )
    .await
    .unwrap();
    assert_eq!(response.body, b"p=210");
    assert_eq!(
        response.last_modified.as_deref(),
        Some("Wed, 18 Nov 2026 23:17:38 GMT")
    );
    server.join().unwrap();
}
