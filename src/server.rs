//! Exposes generation, cancellation, and statistics over HTTP.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{delete, get, post},
};
use serde::Deserialize;
use tokio::sync::{mpsc, oneshot};

use crate::engine::EngineCommand;
use crate::error::AdmissionError;
use crate::request::Request;
use crate::scheduler::{SchedulerEvent, SchedulerStats};

#[derive(Clone)]
/// Shared settings used by the HTTP handlers.
struct AppState {
    /// Sends commands to the engine.
    commands: mpsc::Sender<EngineCommand>,
    /// Assigns request IDs across concurrent HTTP handlers.
    next_id: Arc<AtomicU64>,
}

#[derive(Deserialize)]
/// The JSON body accepted by the generation endpoint.
struct GenerateRequest {
    /// The number of placeholder tokens to generate.
    max_tokens: usize,
}

/// Builds the HTTP routes using the supplied engine command channel.
pub fn router(commands: mpsc::Sender<EngineCommand>) -> Router {
    let state = AppState {
        commands,
        next_id: Arc::new(AtomicU64::new(1)),
    };

    Router::new()
        .route("/generate", post(generate))
        .route("/stats", get(stats))
        .route("/requests/{id}", delete(cancel_request))
        .with_state(state)
}

/// Submits a request and streams its events as server-sent events.
/// Returns an HTTP error if admission fails. If an accepted stream stops
/// without finishing normally, it ends with an SSE error event.
async fn generate(
    State(state): State<AppState>,
    Json(input): Json<GenerateRequest>,
) -> Result<Response, (StatusCode, String)> {
    let id = state.next_id.fetch_add(1, Ordering::Relaxed);
    let (event_tx, mut event_rx) = mpsc::channel(32);
    let (reply_tx, reply_rx) = oneshot::channel();

    state
        .commands
        .send(EngineCommand::Submit {
            request: Request::new(id, input.max_tokens),
            events: event_tx,
            reply: reply_tx,
        })
        .await
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Engine unavailable".to_string(),
            )
        })?;

    reply_rx
        .await
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Engine unavailable".to_string(),
            )
        })?
        .map_err(|error| {
            let status = match &error {
                AdmissionError::CacheCapacityExceeded { .. } => StatusCode::BAD_REQUEST,
                AdmissionError::DuplicateRequest { .. } => StatusCode::CONFLICT,
            };

            (status, error.to_string())
        })?;

    let stream = async_stream::stream! {
        let mut finished = false;

        while let Some(event) = event_rx.recv().await {
            finished = matches!(&event, SchedulerEvent::Finished { .. });

            yield Event::default().json_data(event);

            if finished {
                break;
            }
        }

        if !finished {
            yield Event::default()
                .event("error")
                .json_data("Stream ended before completion");
        }
    };

    Ok(Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response())
}

/// Gets a snapshot from the engine and returns it as JSON.
async fn stats(
    State(state): State<AppState>,
) -> Result<Json<SchedulerStats>, (StatusCode, String)> {
    let (reply_tx, reply_rx) = oneshot::channel();

    state
        .commands
        .send(EngineCommand::Stats { reply: reply_tx })
        .await
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Engine unavailable".to_string(),
            )
        })?;

    let snapshot = reply_rx.await.map_err(|_| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Engine unavailable".to_string(),
        )
    })?;

    Ok(Json(snapshot))
}

/// Cancels a request by ID.
/// Returns 204 if it was cancelled, 404 if it was not found, or 503 if the
/// engine is unavailable.
async fn cancel_request(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<StatusCode, (StatusCode, String)> {
    let (reply_tx, reply_rx) = oneshot::channel();

    state
        .commands
        .send(EngineCommand::Cancel {
            id,
            reply: reply_tx,
        })
        .await
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Engine unavailable".to_string(),
            )
        })?;

    let cancelled = reply_rx.await.map_err(|_| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Engine unavailable".to_string(),
        )
    })?;

    if cancelled {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err((
            StatusCode::NOT_FOUND,
            format!("Request {id} is not active or waiting"),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::router;
    use crate::{engine, scheduler::Scheduler};
    use axum::{
        body::{Body, to_bytes},
        http::{HeaderMap, Request, StatusCode, header},
    };
    use serde_json::{Value, json};
    use tokio::sync::mpsc;
    use tokio::time::{Duration, timeout};
    use tower::ServiceExt;

    async fn generate(body: &str) -> (StatusCode, HeaderMap, String) {
        timeout(Duration::from_secs(3), async {
            let (command_tx, command_rx) = mpsc::channel(16);
            let task = tokio::spawn(engine::run(Scheduler::new(2, 10), command_rx));

            let app = router(command_tx);

            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/generate")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.to_owned()))
                        .unwrap(),
                )
                .await
                .unwrap();

            drop(app);

            let status = response.status();
            let headers = response.headers().clone();

            let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();

            task.await.unwrap().unwrap();

            (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
        })
        .await
        .expect("HTTP request or engine shutdown timed out")
    }

    #[tokio::test]
    async fn streams_tokens_then_completion() {
        let (status, headers, body) = generate(r#"{"max_tokens":2}"#).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_TYPE], "text/event-stream");

        let events: Vec<Value> = body
            .lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(|data| serde_json::from_str(data.trim()).unwrap())
            .collect();

        assert_eq!(
            events,
            vec![
                json!({
                    "type": "token_generated",
                    "id": 1,
                    "count": 1,
                    "token": "token_1"
                }),
                json!({
                    "type": "token_generated",
                    "id": 1,
                    "count": 2,
                    "token": "token_2"
                }),
                json!({
                    "type": "finished",
                    "id": 1
                }),
            ]
        );
    }

    #[tokio::test]
    async fn oversized_request_returns_bad_request() {
        let (status, _, body) = generate(r#"{"max_tokens":11}"#).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("capacity"));
    }

    #[tokio::test]
    async fn malformed_json_returns_bad_request() {
        let (status, _, _) = generate("{").await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn missing_max_tokens_is_rejected() {
        let (status, _, _) = generate("{}").await;

        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn stats_reports_idle_scheduler() {
        timeout(Duration::from_secs(3), async {
            let (command_tx, command_rx) = mpsc::channel(16);
            let task = tokio::spawn(engine::run(Scheduler::new(2, 10), command_rx));

            let app = router(command_tx);

            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/stats")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();

            drop(app);

            assert_eq!(response.status(), StatusCode::OK);

            let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();

            let snapshot: Value = serde_json::from_slice(&bytes).unwrap();

            assert_eq!(
                snapshot,
                json!({
                    "active_requests": 0,
                    "waiting_requests": 0,
                    "cache_used": 0,
                    "cache_reserved": 0,
                    "cache_capacity": 10
                })
            );

            task.await.unwrap().unwrap();
        })
        .await
        .expect("Stats request or engine shutdown timed out");
    }

    #[tokio::test]
    async fn cancellation_endpoint_removes_request_and_releases_cache() {
        timeout(Duration::from_secs(3), async {
            let (command_tx, command_rx) = mpsc::channel(16);
            let task = tokio::spawn(engine::run(Scheduler::new(2, 100), command_rx));

            let app = router(command_tx);

            let generation = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/generate")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(r#"{"max_tokens":100}"#))
                        .unwrap(),
                )
                .await
                .unwrap();

            assert_eq!(generation.status(), StatusCode::OK);

            for expected in [StatusCode::NO_CONTENT, StatusCode::NOT_FOUND] {
                let response = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("DELETE")
                            .uri("/requests/1")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();

                assert_eq!(response.status(), expected);
            }

            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/stats")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::OK);

            let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();

            let snapshot: Value = serde_json::from_slice(&bytes).unwrap();

            assert_eq!(snapshot["active_requests"], json!(0));
            assert_eq!(snapshot["waiting_requests"], json!(0));
            assert_eq!(snapshot["cache_reserved"], json!(0));

            let bytes = to_bytes(generation.into_body(), 64 * 1024).await.unwrap();

            let stream = String::from_utf8(bytes.to_vec()).unwrap();

            assert!(stream.contains("event: error"));
            assert!(!stream.contains(r#""type":"finished""#));

            drop(app);
            task.await.unwrap().unwrap();
        })
        .await
        .expect("Cancellation test timed out");
    }
}
