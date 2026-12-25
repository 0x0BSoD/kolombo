//! A scripted API server for tests: every request goes to `answer`, `None` leaves it hanging.

use kube::{Client, client::Body};

pub fn client(mut answer: impl FnMut(&str) -> Option<(u16, String)> + Send + 'static) -> Client {
    recording(move |_, uri, _| answer(uri))
}

/// Like `client`, for tests of changes: `answer` also gets the method and the body.
pub fn recording(
    mut answer: impl FnMut(&str, &str, &str) -> Option<(u16, String)> + Send + 'static,
) -> Client {
    let (service, mut handle) =
        tower_test::mock::pair::<http::Request<Body>, http::Response<Body>>();
    tokio::spawn(async move {
        let mut hanging = Vec::new();
        while let Some((request, send)) = handle.next_request().await {
            let (head, body) = request.into_parts();
            let body = body.collect_bytes().await.unwrap_or_default();
            let body = String::from_utf8_lossy(&body);
            match answer(head.method.as_str(), &head.uri.to_string(), &body) {
                Some((status, json)) => {
                    let response = http::Response::builder().status(status);
                    send.send_response(response.body(Body::from(json.into_bytes())).unwrap());
                }
                None => hanging.push(send), // dropping it would fail the request
            }
        }
    });
    Client::new(service, "default")
}

/// A list response of `kind` with these items (JSON objects).
pub fn list(kind: &str, items: &[&str]) -> (u16, String) {
    let body = format!(
        r#"{{"apiVersion": "v1", "kind": "{kind}List", "metadata": {{"resourceVersion": "1"}}, "items": [{}]}}"#,
        items.join(",")
    );
    (200, body)
}

pub fn status(code: u16, message: &str) -> (u16, String) {
    let reason = match code {
        404 => "NotFound",
        409 => "Conflict",
        _ => "Forbidden",
    };
    let body = format!(
        r#"{{"kind": "Status", "apiVersion": "v1", "status": "Failure", "message": "{message}", "reason": "{reason}", "code": {code}}}"#
    );
    (code, body)
}
