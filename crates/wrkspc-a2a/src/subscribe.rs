//! Store-tailing subscribe: the documented streaming-results
//! transport.
//!
//! The SDK streams the snapshot and in-process execution events but
//! misses store-only transitions from the delivery-report leg. This
//! handler merges SDK events with a tail of the task row and closes
//! after delivering the final task.

use a2a::event::StreamResponse;
use a2a::{
    A2AError, CancelTaskRequest, GetExtendedAgentCardRequest, GetTaskPushNotificationConfigRequest,
    GetTaskRequest, ListTaskPushNotificationConfigsRequest,
    ListTaskPushNotificationConfigsResponse, ListTasksRequest, ListTasksResponse,
    SendMessageRequest, SendMessageResponse, SubscribeToTaskRequest, Task,
    TaskPushNotificationConfig, TaskStatusUpdateEvent,
};
use a2a_server::handler::{DefaultRequestHandler, RequestHandler};
use a2a_server::middleware::ServiceParams;
use futures::stream::{self, BoxStream, StreamExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use wrkspc_core::Store;

#[cfg(test)]
mod tests;

/// Poll cadence for store-tailing: bounds the worst-case subscribe lag
/// without hammering the store with one query per poll per subscriber.
const TAIL_POLL: Duration = Duration::from_millis(250);

/// The wrkspc request handler: the SDK's [`DefaultRequestHandler`] for
/// every method except `subscribe_to_task`, which also tails the store.
#[derive(Clone)]
pub struct WrkspcRequestHandler {
    // Debug is derived on demand by the SDK router's diagnostics; the
    // store handle's own Debug prints its pool, not credentials.
    inner: Arc<DefaultRequestHandler>,
    store: Store,
}

impl std::fmt::Debug for WrkspcRequestHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The SDK's DefaultRequestHandler carries no Debug impl; the
        // wrapper reports its shape instead. The store handle's Debug
        // prints its pool, never credentials.
        f.debug_struct("WrkspcRequestHandler")
            .field("store", &self.store)
            .finish()
    }
}

impl WrkspcRequestHandler {
    /// Builds the handler over the SDK default.
    ///
    /// * `inner`: the SDK's default handler (executor + task store).
    /// * `store`: the transactional store the subscribe tail reads.
    pub fn new(inner: DefaultRequestHandler, store: Store) -> Self {
        Self {
            inner: Arc::new(inner),
            store,
        }
    }
}

/// Maps a store failure to the generic internal error, logging the
/// driver detail server-side (SQLite error text must never reach A2A
/// clients).
fn internal_error(error: wrkspc_core::StoreError) -> A2AError {
    tracing::error!(%error, "storage failure in subscribe tail");
    A2AError::internal("storage failure")
}

/// Tails one task row: the snapshot first when one is supplied, then a
/// status update per version change, ending with the final task when
/// the row goes terminal. The stream owns its store handle, so a client
/// disconnect simply drops it, no watcher registration to unwind.
///
/// `baseline` is the latest row version already represented in the
/// stream. A poll at or behind it emits nothing.
fn tail_task(
    store: Store,
    task_id: String,
    snapshot: Option<Task>,
    baseline: Arc<AtomicI64>,
) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
    struct Tail {
        store: Store,
        task_id: String,
        snapshot: Option<Task>,
        baseline: Arc<AtomicI64>,
        done: bool,
    }
    let tail = Tail {
        store,
        task_id,
        snapshot,
        baseline,
        done: false,
    };
    Box::pin(stream::unfold(tail, |mut tail| async move {
        if tail.done {
            return None;
        }
        // The snapshot precedes any polling: the subscriber always
        // starts from the task's current record.
        if let Some(task) = tail.snapshot.take() {
            return Some((Ok(StreamResponse::Task(task)), tail));
        }
        // Poll until the version moves: a change-less poll emits
        // NOTHING, the subscriber hears only transitions.
        loop {
            tokio::time::sleep(TAIL_POLL).await;
            let row = match tail.store.task_get(&tail.task_id).await {
                Ok(Some(row)) => row,
                Ok(None) => {
                    tail.done = true;
                    return Some((Err(A2AError::task_not_found(&tail.task_id)), tail));
                }
                Err(error) => {
                    tail.done = true;
                    return Some((Err(internal_error(error)), tail));
                }
            };
            if row.version <= tail.baseline.load(Ordering::SeqCst) {
                if row.terminal {
                    // The merged SDK stream already delivered this
                    // terminal record; the tail adds nothing and ends.
                    return None;
                }
                continue;
            }
            let task: Task = match serde_json::from_str(&row.task_json) {
                Ok(task) => task,
                Err(error) => {
                    tail.done = true;
                    return Some((Err(A2AError::internal(error.to_string())), tail));
                }
            };
            tail.baseline.store(row.version, Ordering::SeqCst);
            if row.terminal {
                tail.done = true;
                return Some((Ok(StreamResponse::Task(task)), tail));
            }
            return Some((
                Ok(StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
                    task_id: tail.task_id.clone(),
                    context_id: row.context_id,
                    status: task.status,
                    metadata: None,
                })),
                tail,
            ));
        }
    }))
}

/// Merges SDK events with store transitions not represented by those
/// events. Either source can deliver the terminal task and end the stream.
fn merged_subscribe(
    store: Store,
    task_id: String,
    baseline: Arc<AtomicI64>,
    sdk: BoxStream<'static, Result<StreamResponse, A2AError>>,
) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
    let rebased = sdk.then({
        let store = store.clone();
        let task_id = task_id.clone();
        let baseline = baseline.clone();
        move |item| {
            let store = store.clone();
            let task_id = task_id.clone();
            let baseline = baseline.clone();
            async move {
                // The SDK persists before emitting, but this lookup may
                // see a newer store-only transition. Acknowledge only
                // the task or status this SDK item actually represents.
                if let Ok(event @ (StreamResponse::Task(_) | StreamResponse::StatusUpdate(_))) =
                    &item
                    && let Ok(Some(row)) = store.task_get(&task_id).await
                    && row.version > baseline.load(Ordering::SeqCst)
                    && let Ok(stored) = serde_json::from_str::<Task>(&row.task_json)
                {
                    let covers_row = match event {
                        StreamResponse::Task(task) => task == &stored,
                        StreamResponse::StatusUpdate(update) => {
                            !row.terminal
                                && update.task_id == stored.id
                                && update.context_id == stored.context_id
                                && update.status == stored.status
                        }
                        _ => false,
                    };
                    if covers_row {
                        baseline.fetch_max(row.version, Ordering::SeqCst);
                    }
                }
                item
            }
        }
    });
    let tail = tail_task(store, task_id, None, baseline);
    Box::pin(stream::unfold(
        (Box::pin(stream::select(rebased, tail)), false),
        |(mut inner, ended)| async move {
            // The merged stream ends right after a terminal task from
            // either source, without polling the still-parked other
            // side (a pull-based scan could never fire its end flag).
            if ended {
                return None;
            }
            match inner.next().await {
                Some(item) => {
                    let terminal = matches!(
                        &item,
                        Ok(StreamResponse::Task(task)) if task.status.state.is_terminal()
                    );
                    Some((item, (inner, terminal)))
                }
                None => None,
            }
        },
    ))
}

#[async_trait::async_trait]
impl RequestHandler for WrkspcRequestHandler {
    async fn send_message(
        &self,
        params: &ServiceParams,
        req: SendMessageRequest,
    ) -> Result<SendMessageResponse, A2AError> {
        self.inner.send_message(params, req).await
    }

    async fn send_streaming_message(
        &self,
        params: &ServiceParams,
        req: SendMessageRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        self.inner.send_streaming_message(params, req).await
    }

    async fn get_task(
        &self,
        params: &ServiceParams,
        req: GetTaskRequest,
    ) -> Result<Task, A2AError> {
        self.inner.get_task(params, req).await
    }

    async fn list_tasks(
        &self,
        params: &ServiceParams,
        req: ListTasksRequest,
    ) -> Result<ListTasksResponse, A2AError> {
        self.inner.list_tasks(params, req).await
    }

    async fn cancel_task(
        &self,
        params: &ServiceParams,
        req: CancelTaskRequest,
    ) -> Result<Task, A2AError> {
        self.inner.cancel_task(params, req).await
    }

    async fn subscribe_to_task(
        &self,
        params: &ServiceParams,
        req: SubscribeToTaskRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        // The SDK's subscribe streams in-process execution events, and
        // since 0.6.0 it also emits the task-store snapshot for known
        // tasks with no active execution (parking on a waiter instead
        // of erroring). Store-driven transitions (the delivery-report
        // leg) reach neither. When the SDK returns a stream, merge it
        // with a store tail keyed on the row version. Only SDK items
        // that match a stored version can advance the tail's baseline.
        let sdk = match self.inner.subscribe_to_task(params, req.clone()).await {
            Ok(stream) => stream,
            Err(error) => {
                // No SDK stream to merge: tail the store alone, or
                // return the SDK's error for a missing/terminal row.
                return match self.store.task_get(&req.id).await {
                    Ok(Some(row)) if !row.terminal => {
                        let snapshot: Task = serde_json::from_str(&row.task_json)
                            .map_err(|e| A2AError::internal(e.to_string()))?;
                        let baseline = Arc::new(AtomicI64::new(row.version));
                        Ok(tail_task(
                            self.store.clone(),
                            req.id,
                            Some(snapshot),
                            baseline,
                        ))
                    }
                    _ => Err(error),
                };
            }
        };
        if self
            .store
            .task_get(&req.id)
            .await
            .map_err(internal_error)?
            .is_none()
        {
            // This store does not know the task: the SDK stream alone
            // is authoritative, nothing to tail.
            return Ok(sdk);
        }
        // Task versions start at 1. The SDK captured its snapshot before
        // the existence check, so the row we've read is not yet covered.
        let baseline = Arc::new(AtomicI64::new(0));
        Ok(merged_subscribe(self.store.clone(), req.id, baseline, sdk))
    }

    async fn create_push_config(
        &self,
        params: &ServiceParams,
        req: TaskPushNotificationConfig,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        self.inner.create_push_config(params, req).await
    }

    async fn get_push_config(
        &self,
        params: &ServiceParams,
        req: GetTaskPushNotificationConfigRequest,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        self.inner.get_push_config(params, req).await
    }

    async fn list_push_configs(
        &self,
        params: &ServiceParams,
        req: ListTaskPushNotificationConfigsRequest,
    ) -> Result<ListTaskPushNotificationConfigsResponse, A2AError> {
        self.inner.list_push_configs(params, req).await
    }

    async fn delete_push_config(
        &self,
        params: &ServiceParams,
        req: a2a::DeleteTaskPushNotificationConfigRequest,
    ) -> Result<(), A2AError> {
        self.inner.delete_push_config(params, req).await
    }

    async fn get_extended_agent_card(
        &self,
        params: &ServiceParams,
        req: GetExtendedAgentCardRequest,
    ) -> Result<a2a::AgentCard, A2AError> {
        self.inner.get_extended_agent_card(params, req).await
    }
}
