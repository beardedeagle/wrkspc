use super::{
    DefaultRequestHandler, RequestHandler, ServiceParams, StreamResponse, WrkspcRequestHandler,
};
use crate::{WrkspcExecutor, WrkspcTaskStore};
use a2a::{SubscribeToTaskRequest, Task, TaskState, TaskStatus};
use a2a_server::task_store::{InMemoryTaskStore, TaskStore};
use futures::StreamExt;
use std::time::Duration;
use wrkspc_core::Store;

async fn check_store_completion(database: &str, complete_before_subscribe: bool) {
    let store = Store::open_in_memory(database).await.unwrap();
    let durable = WrkspcTaskStore::new(store.clone());
    // Keep the SDK on the captured snapshot with no active execution to
    // publish events. Only the durable side sees the later transition.
    let sdk = InMemoryTaskStore::new();
    let submitted = Task {
        id: "sender-task".into(),
        context_id: "conversation".into(),
        status: TaskStatus {
            state: TaskState::Submitted,
            message: None,
            timestamp: None,
        },
        artifacts: None,
        history: None,
        metadata: None,
    };
    durable.create(submitted.clone()).await.unwrap();
    sdk.create(submitted.clone()).await.unwrap();
    let mut completed = submitted.clone();
    completed.status.state = TaskState::Completed;
    let handler = WrkspcRequestHandler::new(
        DefaultRequestHandler::new(WrkspcExecutor::new(store.clone()), sdk),
        store,
    );
    if complete_before_subscribe {
        durable.update(completed.clone()).await.unwrap();
    }
    let mut subscription = handler
        .subscribe_to_task(
            &ServiceParams::default(),
            SubscribeToTaskRequest {
                id: submitted.id.clone(),
                tenant: None,
            },
        )
        .await
        .unwrap();
    if !complete_before_subscribe {
        durable.update(completed.clone()).await.unwrap();
    }

    tokio::time::timeout(Duration::from_secs(2), async {
        let snapshot = subscription.next().await.unwrap().unwrap();
        assert_eq!(snapshot, StreamResponse::Task(submitted));
        let terminal = subscription.next().await.unwrap().unwrap();
        assert_eq!(terminal, StreamResponse::Task(completed));
        assert!(subscription.next().await.is_none());
    })
    .await
    .expect("a store-only completion must reach and close the subscription");
}

#[tokio::test]
async fn initial_baseline_does_not_hide_a_store_only_completion() {
    check_store_completion("subscribe-initial-baseline-race", true).await;
}

#[tokio::test]
async fn stale_sdk_event_does_not_hide_a_store_only_completion() {
    check_store_completion("subscribe-stale-sdk-event-race", false).await;
}
