use crate::explicit_recovery::vm::errors::notification_handles_exhausted;
use crate::explicit_recovery::Notification;
use crate::service_protocol::explicit_recovery::messages::result_notification_message;
use crate::{Error, NotificationHandle, Value, CANCEL_NOTIFICATION_HANDLE};
use std::collections::{HashMap, VecDeque};
use std::num::NonZero;

/// The variants of `ResultNotificationMessage.result` an action allows: what the proto says on
/// its `result_id`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum Expect {
    Void,
    ValueOrVoid,
    ValueOrFailure,
    VoidValueOrFailure,
    InvocationId,
    StateKeys,
}

impl Expect {
    fn allows(&self, result: &result_notification_message::Result) -> bool {
        use result_notification_message::Result;
        matches!(
            (self, result),
            (Expect::Void, Result::Void(_))
                | (Expect::ValueOrVoid, Result::Value(_) | Result::Void(_))
                | (
                    Expect::ValueOrFailure,
                    Result::Value(_) | Result::Failure(_)
                )
                | (
                    Expect::VoidValueOrFailure,
                    Result::Void(_) | Result::Value(_) | Result::Failure(_)
                )
                | (Expect::InvocationId, Result::InvocationId(_))
                | (Expect::StateKeys, Result::StateKeys(_))
        )
    }
}

pub(crate) enum Notified {
    Ok,
    /// No action of this attempt waits for that result id.
    UnknownResultId,
    /// The result is of a variant the action does not allow.
    UnexpectedVariant(Expect),
    /// A `StateKeys` result contained a key that is not valid UTF-8.
    InvalidStateKey(std::string::FromUtf8Error),
}

#[derive(Debug)]
struct Ready {
    notification: Notification,
    /// Whether the runtime sent it: those are counted in `ShutdownMessage`. A result the VM knew
    /// by itself (a read answered from the state it holds) is not.
    from_runtime: bool,
}

/// The results of the attempt: which handle each result id notifies, and the notifications ready
/// to be taken, in the order they arrived.
#[derive(Debug)]
pub(crate) struct AsyncResultsState {
    pending: HashMap<NonZero<u32>, (NotificationHandle, Expect)>,
    ready: VecDeque<Ready>,
    /// `None` once `u32::MAX` was handed out: handles never wrap.
    next_notification_handle: Option<u32>,
    /// How many of the notifications the runtime sent were handed out:
    /// `ShutdownMessage.processed_notifications`.
    processed_notifications: u32,
}

impl Default for AsyncResultsState {
    fn default() -> Self {
        Self {
            pending: Default::default(),
            ready: Default::default(),
            // 1 to 16 are reserved, as CoreVM's built-in signals: 1 is the cancel signal.
            next_notification_handle: Some(17),
            processed_notifications: 0,
        }
    }
}

impl AsyncResultsState {
    /// Allocate the next handle without registering a pending result id.
    pub(crate) fn allocate_handle(&mut self) -> Result<NotificationHandle, Error> {
        let next = self
            .next_notification_handle
            .ok_or_else(notification_handles_exhausted)?;
        self.next_notification_handle = next.checked_add(1);
        Ok(NotificationHandle::from(next))
    }

    /// Register a previously allocated handle for an action that has now been sent.
    pub(crate) fn register_pending(
        &mut self,
        result_id: NonZero<u32>,
        handle: NotificationHandle,
        expect: Expect,
    ) {
        self.pending.insert(result_id, (handle, expect));
    }

    /// A handle for the result `result_id`.
    pub(crate) fn create_handle(
        &mut self,
        result_id: NonZero<u32>,
        expect: Expect,
    ) -> Result<NotificationHandle, Error> {
        let handle = self.allocate_handle()?;
        self.register_pending(result_id, handle, expect);
        Ok(handle)
    }

    /// A handle for a result the VM knows by itself, ready at once.
    pub(crate) fn create_resolved_handle(
        &mut self,
        value: Value,
    ) -> Result<NotificationHandle, Error> {
        let handle = self.allocate_handle()?;
        self.ready.push_back(Ready {
            notification: Notification { handle, value },
            from_runtime: false,
        });
        Ok(handle)
    }

    /// The runtime sent the result `result_id`.
    pub(crate) fn notify_result(
        &mut self,
        result_id: NonZero<u32>,
        result: result_notification_message::Result,
    ) -> Notified {
        let Some((_, expect)) = self.pending.get(&result_id) else {
            return Notified::UnknownResultId;
        };
        if !expect.allows(&result) {
            return Notified::UnexpectedVariant(*expect);
        }
        let value = match Value::try_from(result) {
            Ok(value) => value,
            Err(err) => return Notified::InvalidStateKey(err),
        };
        let (handle, _) = self.pending.remove(&result_id).unwrap();
        self.ready.push_back(Ready {
            notification: Notification { handle, value },
            from_runtime: true,
        });
        Notified::Ok
    }

    /// The runtime sent the cancel signal.
    pub(crate) fn notify_cancel(&mut self) {
        self.ready.push_back(Ready {
            notification: Notification {
                handle: CANCEL_NOTIFICATION_HANDLE,
                value: Value::Void,
            },
            from_runtime: true,
        });
    }

    /// Hand out the next notification, in arrival order.
    pub(crate) fn take_next(&mut self) -> Option<Notification> {
        let ready = self.ready.pop_front()?;
        if ready.from_runtime {
            self.processed_notifications = self.processed_notifications.saturating_add(1);
        }
        Some(ready.notification)
    }

    pub(crate) fn processed_notifications(&self) -> u32 {
        self.processed_notifications
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vm::errors::codes;

    #[test]
    fn notification_handles_do_not_wrap_on_exhaustion() {
        let mut state = AsyncResultsState {
            next_notification_handle: Some(u32::MAX),
            ..Default::default()
        };
        let last = state.create_resolved_handle(Value::Void).unwrap();
        assert_eq!(last, NotificationHandle::from(u32::MAX));
        let err = state.create_resolved_handle(Value::Void).unwrap_err();
        assert_eq!(err.code(), codes::INTERNAL.code());
        assert_ne!(last, CANCEL_NOTIFICATION_HANDLE);
    }

    #[test]
    fn processed_notifications_saturates_instead_of_overflowing() {
        let mut state = AsyncResultsState {
            processed_notifications: u32::MAX,
            ..Default::default()
        };
        state.notify_cancel();
        assert!(state.take_next().is_some());
        assert_eq!(state.processed_notifications(), u32::MAX);
    }
}
