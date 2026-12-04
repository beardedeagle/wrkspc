//! The poll loop: delivery claim/mirror/ack, outbound propagation,
//! presence upload, and roster mirroring on one tick cadence.

use super::{
    ClaimOutcome, PresenceSource, process_deliveries, sync_conversations, sync_outbound,
    sync_roster, upload_presence,
};
use std::time::Duration;
use wrkspc_core::{Store, TaskRow};

/// The poll loop's wiring: identity, transport, cadence, and the
/// presence source (unit 8b + HLD rev0.9 discovery).
pub struct PollLoopConfig {
    /// The stamped reqwest client (this node's mTLS identity).
    pub client: reqwest::Client,
    /// The hub base URL.
    pub hub_url: String,
    /// The node's local store.
    pub store: Store,
    /// This node's host id (certificate SAN).
    pub host_id: String,
    /// This node's stable instance id.
    pub instance_id: String,
    /// Poll cadence.
    pub interval: Duration,
    /// The presence source (session registry); `None` skips uploads.
    pub presence: Option<std::sync::Arc<dyn PresenceSource>>,
}

// The presence source is a trait object without Debug; the summary
// carries the observable configuration instead.
impl std::fmt::Debug for PollLoopConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollLoopConfig")
            .field("hub_url", &self.hub_url)
            .field("host_id", &self.host_id)
            .field("interval", &self.interval)
            .field("has_presence", &self.presence.is_some())
            .finish_non_exhaustive()
    }
}

/// Serializes one hub task page into mirrorable rows.
///
/// Terminal rows are skipped BEFORE serialization: the delivery pass
/// never consumes them, so serializing them would waste work and,
/// worse, count them toward the mirror buffer cap. The walk still
/// passes through terminal pages, subject to a separate request cap.
pub(crate) fn task_rows_from_page(tasks: &[a2a::Task]) -> Vec<TaskRow> {
    tasks
        .iter()
        .filter_map(|task| {
            if task.status.state.is_terminal() {
                return None;
            }
            // A task that cannot be serialized cannot be mirrored or
            // acked: skip it loudly (the hub keeps it pollable, so it
            // retries next tick) instead of storing an empty task_json
            // that the delivery parser would then skip forever,
            // silently.
            let task_json = match serde_json::to_string(task) {
                Ok(json) => json,
                Err(error) => {
                    tracing::warn!(
                        %error,
                        task_id = %task.id,
                        "hub task serialization failed; skipping this tick"
                    );
                    return None;
                }
            };
            Some(TaskRow {
                task_id: task.id.clone(),
                context_id: task.context_id.clone(),
                state: wrkspc_a2a::state_mapping::task_state_literal(&task.status.state)
                    .to_string(),
                terminal: false,
                task_json,
                version: 0,
                created_at: String::new(),
                updated_at: String::new(),
            })
        })
        .collect()
}

/// Runs the node's poll loop: delivery claim/mirror/ack, node → hub
/// message propagation, presence upload, and roster mirroring.
///
/// `config` is the loop's wiring; `shutdown` is the watch channel that
/// ends the loop.
pub async fn run_poll_loop(
    config: PollLoopConfig,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let client = config.client;
    let hub_url = config.hub_url;
    let store = config.store;
    let host_id = config.host_id;
    let instance_id = config.instance_id;
    let interval = config.interval;
    let presence = config.presence;
    let transport =
        a2a_client::jsonrpc::JsonRpcTransport::new(client.clone(), format!("{hub_url}/jsonrpc"));
    let a2a = a2a_client::A2AClient::new(transport);
    let claim_url = format!("{hub_url}/delivery-claim");
    let ack_url = format!("{hub_url}/delivery-ack");
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The queue walk's cursor survives ACROSS ticks: a queue deeper
    // than the per-tick cap must resume where the last tick stopped.
    // Resetting it every tick would re-fetch the newest page forever
    // and starve every row beyond the cap permanently.
    let mut page_token = String::new();
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
        }
        let mut tasks: Vec<TaskRow> = Vec::new();
        // Bound both requests and the mirror buffer. Terminal rows take
        // no buffer space, but a terminal backlog must still yield to the
        // remaining poll legs. Keep the cursor for the next tick.
        const TASK_PAGE_SIZE: i32 = 50;
        const MAX_TASK_PAGES_PER_TICK: usize = 20;
        const MAX_TASKS_PER_TICK: usize = 1000;
        for page_number in 1..=MAX_TASK_PAGES_PER_TICK {
            if *shutdown.borrow() {
                return;
            }
            let request = a2a::ListTasksRequest {
                context_id: Some(host_id.clone()),
                status: None,
                page_size: Some(TASK_PAGE_SIZE),
                page_token: (!page_token.is_empty()).then(|| page_token.clone()),
                status_timestamp_after: None,
                history_length: None,
                include_artifacts: None,
                tenant: None,
            };
            match a2a.list_tasks(&request).await {
                Ok(response) => {
                    let rows = task_rows_from_page(&response.tasks);
                    tasks.extend(rows);
                    // Capture the cursor BEFORE the cap check: on a
                    // capped tick the saved token resumes the walk on
                    // the NEXT tick instead of re-fetching this page.
                    page_token = response.next_page_token;
                    if page_token.is_empty() {
                        break;
                    }
                    if page_number == MAX_TASK_PAGES_PER_TICK || tasks.len() >= MAX_TASKS_PER_TICK {
                        tracing::debug!(
                            pages = page_number,
                            tasks = tasks.len(),
                            "hub queue walk reached its per-tick cap; resuming next tick"
                        );
                        break;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "hub poll failed; retrying");
                    break;
                }
            }
        }
        if *shutdown.borrow() {
            break;
        }
        if !tasks.is_empty() {
            let outcome = process_deliveries(
                &store,
                &host_id,
                &tasks,
                |task_id| {
                    let task_id = task_id.to_string();
                    let client = client.clone();
                    let claim_url = claim_url.clone();
                    let instance_id = instance_id.clone();
                    async move {
                        match client
                            .post(&claim_url)
                            .json(&serde_json::json!({
                                "taskId": task_id,
                                "instanceId": instance_id,
                            }))
                            .send()
                            .await
                        {
                            Ok(response) if response.status().is_success() => ClaimOutcome::Claimed,
                            Ok(response) if response.status() == reqwest::StatusCode::LOCKED => {
                                ClaimOutcome::Gated
                            }
                            // Foreign claim (409) and every failure are the
                            // same skip: this node never mirrors work it
                            // could not durably claim.
                            _ => ClaimOutcome::ForeignClaimed,
                        }
                    }
                },
                |task_id| {
                    let task_id = task_id.to_string();
                    let client = client.clone();
                    let ack_url = ack_url.clone();
                    let instance_id = instance_id.clone();
                    async move {
                        client
                            .post(&ack_url)
                            .json(&serde_json::json!({
                                "taskId": task_id,
                                "instanceId": instance_id,
                            }))
                            .send()
                            .await
                            .is_ok_and(|response| response.status().is_success())
                    }
                },
            )
            .await;
            if outcome.processed > 0 || outcome.failed > 0 || outcome.gated > 0 {
                tracing::info!(
                    processed = outcome.processed,
                    failed = outcome.failed,
                    gated = outcome.gated,
                    "hub poll pass",
                );
            }
        }
        // A shutdown landed while the walk was in flight: stop between
        // legs instead of running the rest of the tick.
        if *shutdown.borrow() {
            break;
        }

        // Node → hub propagation: messages originated by this node's
        // harness peers ride a stamped `message/send` back to the hub,
        // which fans them out to their committed recipients (routing and
        // execution intent now travel with the message). Idempotent on
        // both ends: the hub dedups on the message id, the local ledger
        // prevents re-sends.
        let _sent = sync_outbound(&a2a, &store, &host_id).await;
        if *shutdown.borrow() {
            break;
        }

        // A2A-first discovery (HLD rev0.9): upload this node's peer
        // states and mirror the hub's roster for harness reads.
        if let Some(source) = &presence {
            let decls = source.decls().await;
            let _accepted = upload_presence(&client, &hub_url, &decls).await;
            // A shutdown landing during the upload must not let the
            // roster leg start a fresh request behind its back.
            if *shutdown.borrow() {
                break;
            }
        }
        let _refreshed = sync_roster(&client, &hub_url, &store).await;
        if *shutdown.borrow() {
            break;
        }
        let _rooms = sync_conversations(&client, &hub_url, &store).await;
        if *shutdown.borrow() {
            break;
        }

        // Node → hub outcome leg: terminal attempt results for
        // hub-originated deliveries ride a stamped `delivery-report`
        // back, so the hub's task learns execution outcomes instead of
        // reading completion from the ack. Retried until the hub
        // confirms (or answers "unknown task", then the report is
        // dropped; there is no task to fold it into). A store read
        // failure is logged, never mistaken for an empty queue: the
        // operator must be able to tell a wedged outcome queue from a
        // healthy one.
        let reports = match store.hub_pending_outcomes().await {
            Ok(reports) => reports,
            Err(error) => {
                tracing::warn!(%error, "outcome queue read failed; retrying next poll");
                Vec::new()
            }
        };
        for report in reports {
            // Guidance consumed locally rides the report: the hub marks
            // its authoritative rows delivered (idempotent; unknown ids
            // are no-ops), closing the propagation loop. On a read
            // failure the report still rides, without guidance acks it
            // is retried next tick.
            let guidance_delivered =
                match store.delivered_guidance_ids(&report.conversation_id).await {
                    Ok(ids) => ids,
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            task_id = %report.task_id,
                            attempt_id = %report.attempt_id,
                            "guidance id read failed; reporting without guidance acks"
                        );
                        Vec::new()
                    }
                };
            let response = client
                .post(format!("{hub_url}/delivery-report"))
                .json(&serde_json::json!({
                    "taskId": report.task_id,
                    "instanceId": instance_id,
                    "attemptId": report.attempt_id,
                    "state": report.state,
                    "stopReason": report.stop_reason,
                    "recordedAt": chrono::Utc::now().to_rfc3339(),
                    "guidanceDelivered": guidance_delivered,
                }))
                .send()
                .await;
            match response {
                Ok(response) if response.status().is_success() => {}
                // The hub has no task for this pair: a local message,
                // or a repaired ledger, nothing to report against.
                Ok(response) if response.status() == reqwest::StatusCode::NOT_FOUND => {}
                // A conflicting terminal state: the hub already holds
                // an outcome record; the report is satisfied.
                Ok(response) if response.status() == reqwest::StatusCode::CONFLICT => {}
                Ok(response) => {
                    tracing::warn!(
                        status = %response.status(),
                        task_id = %report.task_id,
                        "outcome report rejected; retrying next poll"
                    );
                    continue;
                }
                Err(error) => {
                    tracing::warn!(%error, task_id = %report.task_id, "outcome report failed; retrying");
                    continue;
                }
            }
            // Unknown outcomes stay pending in the ledger: the hub
            // mirrors them WITHOUT a task transition, and once the
            // operator's decision is applied locally the terminal
            // state must still report through this leg.
            if report.state != "unknown"
                && let Err(error) = store
                    .mark_outcome_reported(&report.attempt_id, &report.task_id)
                    .await
            {
                tracing::warn!(%error, attempt_id = %report.attempt_id, "outcome ledger write failed");
            }
        }
        if *shutdown.borrow() {
            break;
        }

        // Hub -> node reconciliation leg: operator decisions queued on
        // the hub's mirrored unknown attempts apply to THIS store's
        // attempt rows; the resulting terminal state then reports back
        // through the outcome leg, which consumes the mirror. A failed
        // fetch is logged, a stuck unknown-attempt queue must never be
        // indistinguishable from an empty one, and retried next tick.
        match client
            .get(format!("{hub_url}/reconciliation-decisions"))
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {
                let decisions: Vec<wrkspc_core::HubUnknownView> = match response.json().await {
                    Ok(decisions) => decisions,
                    Err(error) => {
                        tracing::warn!(%error, "reconciliation decisions unparseable");
                        Vec::new()
                    }
                };
                for decision in decisions {
                    // The decision is typed on the wire, the parse
                    // happened once at the API boundary; an undecided
                    // mirror simply has no decision yet.
                    let Some(reconciliation) = decision.decision else {
                        continue;
                    };
                    match store
                        .reconcile_unknown(&decision.attempt_id, reconciliation)
                        .await
                    {
                        Ok(()) => tracing::info!(
                            attempt_id = %decision.attempt_id,
                            "hub reconciliation decision applied"
                        ),
                        Err(error) => tracing::warn!(
                            %error,
                            attempt_id = %decision.attempt_id,
                            "hub reconciliation decision failed; retrying next poll"
                        ),
                    }
                }
            }
            Ok(response) => {
                tracing::warn!(
                    status = %response.status(),
                    "reconciliation fetch refused; retrying next poll"
                );
            }
            Err(error) => {
                tracing::warn!(%error, "reconciliation fetch failed; retrying next poll");
            }
        }
    }
}
