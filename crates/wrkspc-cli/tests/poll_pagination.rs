#![allow(clippy::unwrap_used, clippy::expect_used)]

use axum::{Json, Router, body::Bytes, routing};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use wrkspc_cli::poll::{PollLoopConfig, run_poll_loop};
use wrkspc_core::Store;

#[tokio::test]
async fn terminal_backlog_yields_to_roster_then_resumes_from_saved_cursor() {
    let (page_seen, mut pages) = mpsc::channel(32);
    let (roster_seen, mut rosters) = mpsc::channel(2);
    let page_count = Arc::new(AtomicUsize::new(0));
    let count_for_list = page_count.clone();
    let router = Router::new()
        .route(
            "/jsonrpc",
            routing::post(move |body: Bytes| {
                let page_seen = page_seen.clone();
                let count_for_list = count_for_list.clone();
                async move {
                    let request: Value = serde_json::from_slice(&body).unwrap();
                    let cursor = request["params"]["pageToken"]
                        .as_str()
                        .map_or(0, |token| token.parse::<usize>().unwrap());
                    page_seen.send(cursor).await.unwrap();
                    count_for_list.fetch_add(1, Ordering::Relaxed);
                    let next_cursor = if cursor < 21 {
                        (cursor + 1).to_string()
                    } else {
                        String::new()
                    };
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": {
                            "tasks": [{
                                "id": format!("completed-{cursor}"),
                                "contextId": "poll-test-node",
                                "status": {"state": "TASK_STATE_COMPLETED"},
                            }],
                            "nextPageToken": next_cursor,
                        },
                    }))
                }
            }),
        )
        .route(
            "/roster",
            routing::get(move || {
                let roster_seen = roster_seen.clone();
                let page_count = page_count.clone();
                async move {
                    roster_seen
                        .send(page_count.load(Ordering::Relaxed))
                        .await
                        .unwrap();
                    Json(json!([]))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let (shutdown_send, shutdown_receive) = watch::channel(false);
    let node = tokio::spawn(run_poll_loop(
        PollLoopConfig {
            client: reqwest::Client::new(),
            hub_url: format!("http://{address}"),
            store: Store::open_in_memory("poll-pagination").await.unwrap(),
            host_id: "poll-test-node".to_owned(),
            instance_id: "poll-instance".to_owned(),
            interval: Duration::from_secs(1),
            presence: None,
        },
        shutdown_receive,
    ));

    let first_tick = tokio::time::timeout(Duration::from_secs(5), rosters.recv())
        .await
        .expect("terminal pages must not starve later poll legs");
    assert_eq!(
        first_tick,
        Some(20),
        "a tick must yield before draining the backlog"
    );
    let second_tick = tokio::time::timeout(Duration::from_secs(5), rosters.recv())
        .await
        .expect("poll should resume after yielding");
    assert_eq!(second_tick, Some(22));
    shutdown_send.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), node)
        .await
        .expect("poll should shut down")
        .unwrap();
    server.abort();

    let fetched_pages: Vec<_> = std::iter::from_fn(|| pages.try_recv().ok())
        .take(22)
        .collect();
    assert_eq!(fetched_pages, (0..22).collect::<Vec<_>>());
}
