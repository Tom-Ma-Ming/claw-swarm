//! ACP daemon: HTTP + SSE server for dispatching prompts to a long-lived
//! claw worker process. Built as a pragmatic alternative to the full ACP
//! JSON-RPC over WebSocket protocol (ROADMAP #76).
//!
//! Phase C (current):
//!   - Session pool: LiveCli instances kept alive across requests, indexed
//!     by `session_id`. Same id reuses the same conversation context.
//!   - SSE streaming: each dispatch attaches a custom SessionTracer that
//!     forwards turn/tool events to an mpsc channel; the channel is wrapped
//!     as a Server-Sent Events response.
//!
//! API:
//!   GET    /health                  -> { ok, service, version, phase }
//!   POST   /dispatch                -> SSE stream of `event: ...` lines
//!                                       body: { prompt, session_id?, model? }
//!   GET    /sessions                -> { sessions: [<id>...] }
//!   DELETE /sessions/:id            -> 200 / 404

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::sse::{Event, KeepAlive, Sse},
    response::Json,
    routing::{delete, get, post},
    Router,
};
use futures::stream::Stream;
use serde::Deserialize;
use serde_json::{json, Value};
use telemetry::{SessionTraceRecord, SessionTracer, TelemetryEvent, TelemetrySink};
use tokio::sync::{mpsc, Mutex};
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::{LiveCli, resolve_repl_model, DEFAULT_MODEL, VERSION};

/// One pooled session = one persistent LiveCli protected by its own Mutex.
type SessionHandle = Arc<Mutex<LiveCli>>;

#[derive(Clone)]
struct AppState {
    default_model: String,
    sessions: Arc<Mutex<HashMap<String, SessionHandle>>>,
}

#[derive(Deserialize)]
struct DispatchRequest {
    prompt: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
    /// If provided AND this is the first dispatch for `session_id` since the
    /// daemon started, build LiveCli by resuming the on-disk claw session
    /// with this id (e.g. `session-1780049235455-0`) so conversation history
    /// survives daemon restarts.
    #[serde(default)]
    resume_from: Option<String>,
}

/// A TelemetrySink that forwards every recorded event to an mpsc channel.
/// Used to bridge `SessionTracer` -> SSE response stream.
struct ChannelSink {
    tx: mpsc::UnboundedSender<TelemetryEvent>,
}

impl std::fmt::Debug for ChannelSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelSink").finish_non_exhaustive()
    }
}

impl TelemetrySink for ChannelSink {
    fn record(&self, event: TelemetryEvent) {
        // Drop events if the receiver has hung up — don't fail the dispatch.
        let _ = self.tx.send(event);
    }
}

// ─── handlers ────────────────────────────────────────────────────────────

async fn health_handler() -> Json<Value> {
    Json(json!({
        "ok": true,
        "service": "claw-acp-server",
        "version": VERSION,
        "phase": "C",
    }))
}

async fn list_sessions_handler(State(state): State<AppState>) -> Json<Value> {
    let sessions = state.sessions.lock().await;
    let ids: Vec<String> = sessions.keys().cloned().collect();
    Json(json!({ "sessions": ids, "count": ids.len() }))
}

async fn delete_session_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> StatusCode {
    let removed = {
        let mut sessions = state.sessions.lock().await;
        sessions.remove(&id)
    };
    match removed {
        Some(handle) => {
            // Drop the LiveCli on a blocking thread. Its internal
            // tokio::runtime::Runtime (inside AnthropicRuntimeClient) panics
            // if dropped from an async context.
            tokio::task::spawn_blocking(move || drop(handle)).await.ok();
            StatusCode::OK
        }
        None => StatusCode::NOT_FOUND,
    }
}

async fn dispatch_handler(
    State(state): State<AppState>,
    Json(req): Json<DispatchRequest>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let session_id = req
        .session_id
        .clone()
        .unwrap_or_else(|| "default".to_string());
    let model = req
        .model
        .clone()
        .unwrap_or_else(|| state.default_model.clone());
    let prompt = req.prompt.clone();
    let resume_from = req.resume_from.clone();

    // Safe UTF-8 preview — slicing by raw byte index would panic on a
    // non-ASCII character boundary (e.g. Chinese prompts).
    let prompt_preview: String = prompt.chars().take(60).collect();
    eprintln!(
        "[acp] dispatch session={} model={} resume_from={:?} prompt={:?}",
        session_id, model, resume_from, prompt_preview
    );

    // Get-or-create the pooled session. Construction is blocking (Tokio
    // runtime creation inside LiveCli) so we offload it.
    let handle = match get_or_create_session(&state, &session_id, &model, resume_from.as_deref()).await {
        Ok(h) => h,
        Err(err) => {
            let (tx, rx) = mpsc::unbounded_channel::<Result<Event, Infallible>>();
            let _ = tx.send(Ok(sse_error_event(&format!(
                "session-init-failed: {}",
                err
            ))));
            let _ = tx.send(Ok(sse_done_event_err(&err)));
            drop(tx);
            return Sse::new(UnboundedReceiverStream::new(rx))
                .keep_alive(KeepAlive::default());
        }
    };

    // mpsc carries the tracer events plus our manufactured "ready" / "done"
    // wrapper events. We convert them to SSE inside the stream below.
    let (tracer_tx, mut tracer_rx) = mpsc::unbounded_channel::<TelemetryEvent>();
    let (sse_tx, sse_rx) = mpsc::unbounded_channel::<Result<Event, Infallible>>();

    // Forward tracer events to SSE.
    let sse_tx_for_forwarder = sse_tx.clone();
    tokio::spawn(async move {
        while let Some(event) = tracer_rx.recv().await {
            if let Some(evt) = telemetry_event_to_sse(&event) {
                if sse_tx_for_forwarder.send(Ok(evt)).is_err() {
                    break;
                }
            }
        }
    });

    // Emit a ready event before the work starts.
    let _ = sse_tx.send(Ok(sse_named_event(
        "ready",
        &json!({ "session_id": session_id, "model": model }),
    )));

    // Spawn the actual prompt execution on a blocking thread.
    let session_id_for_run = session_id.clone();
    let prompt_for_run = prompt.clone();
    let sse_tx_for_done = sse_tx.clone();
    tokio::task::spawn_blocking(move || {
        let sink: Arc<dyn TelemetrySink> = Arc::new(ChannelSink { tx: tracer_tx });
        let tracer = SessionTracer::new(session_id_for_run.clone(), sink);

        // Lock the session — sequential per-session, parallel across sessions.
        let mut cli = handle.blocking_lock();
        let result = cli.run_prompt_to_value_with_tracer(&prompt_for_run, Some(tracer));

        match result {
            Ok(value) => {
                let _ = sse_tx_for_done.send(Ok(sse_named_event("done", &value)));
            }
            Err(err) => {
                let msg = err.to_string();
                eprintln!("[acp] dispatch session={} error: {}", session_id_for_run, msg);
                let _ = sse_tx_for_done.send(Ok(sse_named_event(
                    "error",
                    &json!({ "ok": false, "error": msg }),
                )));
                let _ = sse_tx_for_done.send(Ok(sse_done_event_err(&msg)));
            }
        }
        drop(sse_tx_for_done);
    });

    Sse::new(UnboundedReceiverStream::new(sse_rx)).keep_alive(
        KeepAlive::new().interval(std::time::Duration::from_secs(15)),
    )
}

// ─── helpers ─────────────────────────────────────────────────────────────

async fn get_or_create_session(
    state: &AppState,
    id: &str,
    model: &str,
    resume_from: Option<&str>,
) -> Result<SessionHandle, String> {
    let mut sessions = state.sessions.lock().await;
    if let Some(handle) = sessions.get(id) {
        return Ok(handle.clone());
    }
    // Build the LiveCli (blocking). If `resume_from` is provided, try to
    // load the previous on-disk claw session; on any failure (file gone,
    // corrupted, workspace mismatch) silently fall back to a fresh worker
    // so a stale registry entry never blocks the dispatch.
    let model_owned = model.to_string();
    let resume_owned = resume_from.map(str::to_string);
    let new_cli = tokio::task::spawn_blocking(move || -> Result<LiveCli, String> {
        if let Some(reference) = resume_owned.as_ref() {
            match LiveCli::new_for_daemon_resume(model_owned.clone(), reference) {
                Ok(cli) => {
                    eprintln!("[acp] resumed from {reference}");
                    return Ok(cli);
                }
                Err(e) => {
                    eprintln!(
                        "[acp] resume_from={reference} failed ({e}); falling back to fresh worker"
                    );
                }
            }
        }
        LiveCli::new_for_daemon(model_owned).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| format!("join error: {e}"))??;

    let handle = Arc::new(Mutex::new(new_cli));
    sessions.insert(id.to_string(), handle.clone());
    Ok(handle)
}

fn telemetry_event_to_sse(event: &TelemetryEvent) -> Option<Event> {
    // SessionTrace events from runtime/conversation.rs already use the
    // names below. We forward them directly with a stable JSON shape.
    let TelemetryEvent::SessionTrace(record) = event else {
        return None;
    };
    let SessionTraceRecord {
        session_id,
        sequence,
        name,
        timestamp_ms,
        attributes,
    } = record;
    let payload = json!({
        "session_id": session_id,
        "sequence": sequence,
        "name": name,
        "timestamp_ms": timestamp_ms,
        "attributes": attributes,
    });
    Some(
        Event::default()
            .event(format!("progress.{}", name))
            .data(payload.to_string()),
    )
}

fn sse_named_event(name: &str, payload: &Value) -> Event {
    Event::default().event(name.to_string()).data(payload.to_string())
}

fn sse_error_event(msg: &str) -> Event {
    Event::default()
        .event("error")
        .data(json!({ "error": msg }).to_string())
}

fn sse_done_event_err(msg: &str) -> Event {
    Event::default()
        .event("done")
        .data(json!({ "ok": false, "error": msg }).to_string())
}

// ─── server entry ────────────────────────────────────────────────────────

fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/dispatch", post(dispatch_handler))
        .route("/sessions", get(list_sessions_handler))
        .route("/sessions/{id}", delete(delete_session_handler))
        .with_state(state)
}

/// Entry point for `claw acp serve --port <PORT>`.
pub fn run_acp_serve(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let default_model = resolve_repl_model(DEFAULT_MODEL.to_string());
    let state = AppState {
        default_model: default_model.clone(),
        sessions: Arc::new(Mutex::new(HashMap::new())),
    };

    runtime.block_on(async move {
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let listener = tokio::net::TcpListener::bind(&addr)
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { Box::new(e) })?;
        eprintln!("claw ACP daemon listening on http://{}", addr);
        eprintln!("  default model: {}", default_model);
        eprintln!("  GET    /health");
        eprintln!("  POST   /dispatch   body: {{prompt, session_id?, model?}}");
        eprintln!("  GET    /sessions");
        eprintln!("  DELETE /sessions/:id");
        let app = build_router(state);
        axum::serve(listener, app)
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { Box::new(e) })?;
        Ok::<(), Box<dyn std::error::Error>>(())
    })?;

    Ok(())
}

