use super::*;
use crate::codex::Session;
use crate::codex::TurnContext;
use codex_protocol::ThreadId;
use codex_protocol::protocol::CollabAgentRef;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use tokio::time::timeout_at;

pub(crate) struct Handler;

#[async_trait]
impl ToolHandler for Handler {
    type Output = WaitAgentResult;

    fn kind(&self) -> ToolKind {
        ToolKind::Function
    }

    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }

    async fn handle(&self, invocation: ToolInvocation) -> Result<Self::Output, FunctionCallError> {
        let ToolInvocation {
            session,
            turn,
            payload,
            call_id,
            ..
        } = invocation;
        let arguments = function_arguments(payload)?;
        let args: WaitArgs = parse_arguments(&arguments)?;
        let timeout_ms = args.timeout_ms.unwrap_or(DEFAULT_WAIT_TIMEOUT_MS);
        let timeout_ms = match timeout_ms {
            ms if ms <= 0 => {
                return Err(FunctionCallError::RespondToModel(
                    "timeout_ms must be greater than zero".to_owned(),
                ));
            }
            ms => ms.clamp(MIN_WAIT_TIMEOUT_MS, MAX_WAIT_TIMEOUT_MS),
        };

        let mut mailbox_seq_rx = session.subscribe_mailbox_seq();
        let start_seq = *mailbox_seq_rx.borrow();

        session
            .send_event(
                &turn,
                CollabWaitingBeginEvent {
                    sender_thread_id: session.conversation_id,
                    receiver_thread_ids: Vec::new(),
                    receiver_agents: Vec::new(),
                    call_id: call_id.clone(),
                }
                .into(),
            )
            .await;

        let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);
        let timed_out = !wait_for_mailbox_change(&mut mailbox_seq_rx, deadline).await;
        let (notifications, statuses, receiver_agents) = if timed_out {
            (Vec::new(), HashMap::new(), Vec::new())
        } else {
            collect_mailbox_notifications(&session, &turn, start_seq).await
        };
        let result = WaitAgentResult::from_notifications(timed_out, notifications);

        session
            .send_event(
                &turn,
                CollabWaitingEndEvent {
                    sender_thread_id: session.conversation_id,
                    call_id,
                    agent_statuses: build_wait_agent_statuses(&statuses, &receiver_agents),
                    statuses,
                }
                .into(),
            )
            .await;

        Ok(result)
    }
}

#[derive(Debug, Deserialize)]
struct WaitArgs {
    timeout_ms: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct WaitAgentNotification {
    pub(crate) from: String,
    pub(crate) trigger_turn: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<AgentStatus>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct WaitAgentResult {
    pub(crate) message: String,
    pub(crate) timed_out: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) notifications: Vec<WaitAgentNotification>,
}

impl WaitAgentResult {
    fn from_notifications(timed_out: bool, notifications: Vec<WaitAgentNotification>) -> Self {
        let message = if timed_out {
            "Wait timed out."
        } else {
            "Wait completed."
        };
        Self {
            message: message.to_string(),
            timed_out,
            notifications,
        }
    }
}

impl ToolOutput for WaitAgentResult {
    fn log_preview(&self) -> String {
        tool_output_json_text(self, "wait_agent")
    }

    fn success_for_logging(&self) -> bool {
        true
    }

    fn to_response_item(&self, call_id: &str, payload: &ToolPayload) -> ResponseInputItem {
        tool_output_response_item(call_id, payload, self, /*success*/ None, "wait_agent")
    }

    fn code_mode_result(&self, _payload: &ToolPayload) -> JsonValue {
        tool_output_code_mode_result(self, "wait_agent")
    }
}

async fn wait_for_mailbox_change(
    mailbox_seq_rx: &mut tokio::sync::watch::Receiver<u64>,
    deadline: Instant,
) -> bool {
    match timeout_at(deadline, mailbox_seq_rx.changed()).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) | Err(_) => false,
    }
}

async fn collect_mailbox_notifications(
    session: &Arc<Session>,
    turn: &Arc<TurnContext>,
    start_seq: u64,
) -> (
    Vec<WaitAgentNotification>,
    HashMap<ThreadId, AgentStatus>,
    Vec<CollabAgentRef>,
) {
    let communications = session.peek_mailbox_communications_after(start_seq).await;
    let mut notifications = Vec::with_capacity(communications.len());
    let mut statuses = HashMap::new();
    let mut receiver_agents = Vec::new();
    let mut seen_thread_ids = HashSet::new();

    for communication in communications {
        let sender_path = communication.author.to_string();
        let status = match resolve_agent_target(session, turn, communication.author.as_str()).await
        {
            Ok(thread_id) => {
                let current_status = session.services.agent_control.get_status(thread_id).await;
                statuses
                    .entry(thread_id)
                    .or_insert_with(|| current_status.clone());
                if seen_thread_ids.insert(thread_id) {
                    let metadata = session
                        .services
                        .agent_control
                        .get_agent_metadata(thread_id)
                        .unwrap_or_default();
                    receiver_agents.push(CollabAgentRef {
                        thread_id,
                        agent_nickname: metadata.agent_nickname,
                        agent_role: metadata.agent_role,
                    });
                }
                Some(current_status)
            }
            Err(_) => None,
        };

        notifications.push(WaitAgentNotification {
            from: sender_path,
            trigger_turn: communication.trigger_turn,
            status,
        });
    }

    (notifications, statuses, receiver_agents)
}
