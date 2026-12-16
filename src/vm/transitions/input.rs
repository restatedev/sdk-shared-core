use crate::service_protocol::messages::StartMessage;
use crate::service_protocol::{messages, MessageType, RawMessage};
use crate::vm::async_results_state::AsyncResultsState;
use crate::vm::context::{Context, EagerState, StartInfo};
use crate::vm::errors::{
    input_closed_while_waiting_entries, known_entries_is_zero, unexpected_input_message,
    BadEagerStateKeyError,
};
use crate::vm::transitions::{
    NewGetRequestClaimsEphemeralNotificationMessage, NewGetStateEphemeralNotificationMessage,
    Transition,
};
use crate::vm::{errors, State};
use crate::{Error, Version};
use bytes::Bytes;
use tracing::debug;

pub(crate) struct NewMessage(pub(crate) RawMessage);

impl Transition<Context, NewMessage> for State {
    fn transition(self, context: &mut Context, NewMessage(msg): NewMessage) -> Result<Self, Error> {
        match msg.ty() {
            MessageType::Start => {
                self.transition(context, NewStartMessage(msg.decode_to::<StartMessage>(0)?))
            }
            ty if ty.is_command() => self.transition(context, NewCommandMessage(msg)),
            ty if ty.is_notification() => self.transition(context, NewNotificationMessage(msg)),
            MessageType::ProposeRunCompletionAck => {
                self.transition(context, NewProposeRunCompletionAckMessage(msg))
            }
            MessageType::GetStateEphemeralNotification => {
                self.transition(context, NewGetStateEphemeralNotificationMessage(msg))
            }
            MessageType::GetRequestClaimsEphemeralNotification => self.transition(
                context,
                NewGetRequestClaimsEphemeralNotificationMessage(msg),
            ),
            _ => Err(unexpected_input_message())?,
        }
    }
}

struct NewStartMessage(StartMessage);

impl Transition<Context, NewStartMessage> for State {
    fn transition(
        self,
        context: &mut Context,
        NewStartMessage(msg): NewStartMessage,
    ) -> Result<Self, Error> {
        let is_v7 = context.negotiated_protocol_version >= Version::V7;
        context.start_info = Some(StartInfo {
            id: msg.id,
            debug_id: msg.debug_id,
            key: msg.key,
            entries_to_replay: msg.known_entries,
            retry_count_since_last_stored_entry: msg.retry_count_since_last_stored_entry,
            duration_since_last_stored_entry: msg.duration_since_last_stored_entry,
            random_seed: if context.negotiated_protocol_version >= Version::V6 {
                Some(msg.random_seed)
            } else {
                None
            },
            scope: if is_v7 { msg.scope } else { None },
            limit_key: if is_v7 { msg.limit_key } else { None },
            idempotency_key: if is_v7 { msg.idempotency_key } else { None },
            features: msg.features,
        });
        let eager_state = EagerState::new(
            msg.partial_state,
            msg.state_map
                .into_iter()
                .map(|e| {
                    Ok::<(String, Bytes), BadEagerStateKeyError>((
                        String::from_utf8(e.key.to_vec()).map_err(BadEagerStateKeyError)?,
                        e.value,
                    ))
                })
                .collect::<Result<Vec<(String, Bytes)>, _>>()?,
        );

        debug!("Start invocation");

        if msg.known_entries == 0 {
            return Err(known_entries_is_zero());
        }

        Ok(State::WaitingReplayEntries {
            received_entries: 0,
            commands: Default::default(),
            async_results: AsyncResultsState::new(context.signal_delivery),
            eager_state,
        })
    }
}

struct NewNotificationMessage(RawMessage);

impl Transition<Context, NewNotificationMessage> for State {
    fn transition(
        mut self,
        context: &mut Context,
        NewNotificationMessage(msg): NewNotificationMessage,
    ) -> Result<Self, Error> {
        match &mut self {
            State::WaitingReplayEntries { async_results, .. }
            | State::Replaying { async_results, .. }
            | State::Processing { async_results, .. } => {
                async_results.enqueue(msg.decode_as_notification()?);
            }
            State::Closed => {
                // Can ignore
            }
            s => return Err(s.as_unexpected_state("NewNotificationMessage")),
        };

        self.transition(context, PostReceiveEntry)
    }
}

struct NewProposeRunCompletionAckMessage(RawMessage);

impl Transition<Context, NewProposeRunCompletionAckMessage> for State {
    fn transition(
        mut self,
        _: &mut Context,
        NewProposeRunCompletionAckMessage(msg): NewProposeRunCompletionAckMessage,
    ) -> Result<Self, Error> {
        match &mut self {
            State::Processing { async_results, .. } => {
                let msg = msg.decode_to::<messages::ProposeRunCompletionAckMessage>(0)?;
                async_results.enqueue_run_completion_ack(msg.completion_id)?;
            }
            State::Closed => {
                // Can ignore
            }
            s => return Err(s.as_unexpected_state("NewProposeRunCompletionAckMessage")),
        };
        Ok(self)
    }
}

struct NewCommandMessage(RawMessage);

impl Transition<Context, NewCommandMessage> for State {
    fn transition(
        mut self,
        context: &mut Context,
        NewCommandMessage(msg): NewCommandMessage,
    ) -> Result<Self, Error> {
        match &mut self {
            State::WaitingReplayEntries { commands, .. } => {
                commands.push_back(msg);
            }
            _ => return Err(errors::unexpected_entry_message()),
        };

        self.transition(context, PostReceiveEntry)
    }
}

struct PostReceiveEntry;

impl Transition<Context, PostReceiveEntry> for State {
    fn transition(self, context: &mut Context, _: PostReceiveEntry) -> Result<Self, Error> {
        match self {
            State::WaitingReplayEntries {
                mut received_entries,
                commands,
                async_results,
                eager_state,
            } => {
                received_entries += 1;
                if context.expect_start_info().entries_to_replay == received_entries {
                    Ok(State::Replaying {
                        commands,
                        run_state: Default::default(),
                        async_results,
                        eager_state,
                    })
                } else {
                    Ok(State::WaitingReplayEntries {
                        received_entries,
                        commands,
                        async_results,
                        eager_state,
                    })
                }
            }
            s => Ok(s),
        }
    }
}

pub(crate) struct NotifyInputClosed;

impl Transition<Context, NotifyInputClosed> for State {
    fn transition(self, _: &mut Context, _: NotifyInputClosed) -> Result<Self, Error> {
        match self {
            State::WaitingStart | State::WaitingReplayEntries { .. } => {
                Err(input_closed_while_waiting_entries())
            }
            _ => Ok(self),
        }
    }
}
