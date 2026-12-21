use super::{MessageFlags, MessageHeader, MessageType, NotificationResult};
use crate::{Error, Version};
use bytes::{BufMut, Bytes, BytesMut};
use pastey::paste;
use std::borrow::Cow;
use std::fmt;

pub trait RestateMessage: prost::Message + Default {
    fn ty() -> MessageType;
}

pub trait RestateEncodableMessage {
    fn encode(&self, service_protocol_version: Version) -> Bytes;
}

pub(crate) trait NamedCommandMessage {
    fn name(&self) -> String;
}

pub(crate) trait CommandMessageHeaderEq {
    /// Compare command message headers for equality.
    /// - `ignore_payload_equality`: if true, skip payload equality checks
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool;
}

pub(crate) trait CommandMessageHeaderDiff {
    fn write_diff(&self, expected: &Self, f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result;
}

include!("./generated/dev.restate.service.protocol.rs");

macro_rules! impl_message_traits {
    ($name:ident: core) => {
        impl_message_traits!($name: message);
        impl_message_traits!($name: encodable);
    };
    ($name:ident: notification) => {
        impl_message_traits!($name: message);
        impl_message_traits!($name: encodable); // Only for testing
    };
    ($name:ident: command) => {
        impl_message_traits!($name: message);
        impl_message_traits!($name: encodable);
        impl_message_traits!($name: named_command);
    };
    ($name:ident: command eq) => {
        impl_message_traits!($name: message);
        impl_message_traits!($name: encodable);
        impl_message_traits!($name: named_command);
        impl_message_traits!($name: command_header_eq);
    };
    ($name:ident: message) => {
         impl RestateMessage for paste! { [<$name Message>] } {
            fn ty() -> MessageType {
                MessageType::$name
            }
        }
    };
    ($name:ident: encodable) => {
         impl RestateEncodableMessage for paste! { [<$name Message>] } {
            fn encode(
                &self,
                _: Version,
            ) -> Bytes {
                encode_message(self)
            }
        }
    };
    ($name:ident: named_command) => {
        impl NamedCommandMessage for paste! { [<$name Message>] } {
            fn name(&self) -> String {
                self.name.clone()
            }
        }
    };
    ($name:ident: command_header_eq) => {
        impl CommandMessageHeaderEq for paste! { [<$name Message>] } {
            fn header_eq(&self, other: &Self, _: bool) -> bool {
                self.eq(other)
            }
        }
    };
}

// --- Core messages
impl_message_traits!(Start: core);
impl_message_traits!(Error: core);
impl_message_traits!(End: core);
impl_message_traits!(CommandAck: core);
impl_message_traits!(ProposeRunCompletion: core);
impl_message_traits!(AwaitingOn: core);
impl_message_traits!(ProposeRunCompletionAck: core);
impl_message_traits!(GetStateEphemeralCommand: core);
impl_message_traits!(GetStateEphemeralNotification: core);

/// Encodes the wrapped message with the provided flags
pub(crate) struct WithFlags<'a, M>(pub(crate) &'a M, pub(crate) &'a [MessageFlags]);

impl<M: RestateMessage> RestateEncodableMessage for WithFlags<'_, M> {
    fn encode(&self, _: Version) -> Bytes {
        encode_message_with_custom_header(self.0, |t, len| {
            MessageHeader::new_with_flags(t, len, self.1)
        })
    }
}

// We implement suspension message manually to transcode for protocol differences
impl_message_traits!(Suspension: message);
impl RestateEncodableMessage for SuspensionMessage {
    fn encode(&self, service_protocol_version: Version) -> Bytes {
        if service_protocol_version >= Version::V7 {
            encode_message(self)
        } else {
            encode_message(&SuspensionMessageV6::new(self))
        }
    }
}

impl RestateMessage for SuspensionMessageV6 {
    fn ty() -> MessageType {
        MessageType::Suspension
    }
}
#[derive(Clone, PartialEq, ::prost::Message)]
struct SuspensionMessageV6 {
    #[prost(uint32, repeated, tag = "1")]
    waiting_completions: Vec<u32>,
    #[prost(uint32, repeated, tag = "2")]
    waiting_signals: Vec<u32>,
    #[prost(string, repeated, tag = "3")]
    waiting_named_signals: Vec<String>,
}
impl SuspensionMessageV6 {
    fn new(suspension_message: &SuspensionMessage) -> Self {
        let mut old_msg = Self::default();
        if let Some(fut) = suspension_message.awaiting_on.as_ref() {
            old_msg.fill_waiting_notifications_recursive(fut);
        }
        old_msg
    }

    fn fill_waiting_notifications_recursive(&mut self, future: &Future) {
        self.waiting_completions
            .extend_from_slice(&future.waiting_completions);
        self.waiting_signals
            .extend_from_slice(&future.waiting_signals);
        self.waiting_named_signals
            .extend_from_slice(&future.waiting_named_signals);
        for nested_future in &future.nested_futures {
            self.fill_waiting_notifications_recursive(nested_future);
        }
    }
}

// -- Entries
impl_message_traits!(InputCommand: command);
impl CommandMessageHeaderEq for InputCommandMessage {
    fn header_eq(&self, _: &Self, _: bool) -> bool {
        true
    }
}

impl_message_traits!(OutputCommand: command);
impl CommandMessageHeaderEq for OutputCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        if ignore_payload_equality {
            self.name == other.name
                && match (&self.result, &other.result) {
                    (
                        Some(output_command_message::Result::Value(_)),
                        Some(output_command_message::Result::Value(_)),
                    ) => true,
                    (x, y) => x.eq(y),
                }
        } else {
            self.eq(other)
        }
    }
}

impl_message_traits!(GetLazyStateCommand: command eq);
impl_message_traits!(GetLazyStateCompletionNotification: notification);

impl_message_traits!(SetStateCommand: command);
impl CommandMessageHeaderEq for SetStateCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        if ignore_payload_equality {
            self.name == other.name
                && self.key == other.key
                && match (&self.value, &other.value) {
                    (Some(_), Some(_)) => true,
                    (x, y) => x.eq(y),
                }
        } else {
            self.eq(other)
        }
    }
}

impl_message_traits!(ClearStateCommand: command eq);

impl_message_traits!(ClearAllStateCommand: command eq);

impl_message_traits!(GetLazyStateKeysCommand: command eq);
impl_message_traits!(GetLazyStateKeysCompletionNotification: notification);

impl_message_traits!(GetEagerStateCommand: command);
impl CommandMessageHeaderEq for GetEagerStateCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        if ignore_payload_equality {
            self.name == other.name
                && self.key == other.key
                && match (&self.result, &other.result) {
                    (
                        Some(get_eager_state_command_message::Result::Value(_)),
                        Some(get_eager_state_command_message::Result::Value(_)),
                    ) => true,
                    (x, y) => x.eq(y),
                }
        } else {
            self.eq(other)
        }
    }
}

impl_message_traits!(GetEagerStateKeysCommand: command eq);

impl_message_traits!(GetPromiseCommand: command eq);
impl_message_traits!(GetPromiseCompletionNotification: notification);

impl_message_traits!(PeekPromiseCommand: command eq);
impl_message_traits!(PeekPromiseCompletionNotification: notification);

impl_message_traits!(CompletePromiseCommand: command);
impl CommandMessageHeaderEq for CompletePromiseCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        if ignore_payload_equality {
            self.name == other.name
                && self.key == other.key
                && self.result_completion_id == other.result_completion_id
                && match (&self.completion, &other.completion) {
                    (
                        Some(complete_promise_command_message::Completion::CompletionValue(_)),
                        Some(complete_promise_command_message::Completion::CompletionValue(_)),
                    ) => true,
                    (x, y) => x.eq(y),
                }
        } else {
            self.eq(other)
        }
    }
}
impl_message_traits!(CompletePromiseCompletionNotification: notification);

impl_message_traits!(SleepCommand: command);
impl CommandMessageHeaderEq for SleepCommandMessage {
    fn header_eq(&self, other: &Self, _: bool) -> bool {
        self.name == other.name
    }
}
impl_message_traits!(SleepCompletionNotification: notification);

impl_message_traits!(CallCommand: command);
impl CommandMessageHeaderEq for CallCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        self.service_name == other.service_name
            && self.handler_name == other.handler_name
            && (ignore_payload_equality || (self.parameter == other.parameter))
            && self.headers == other.headers
            && self.key == other.key
            && self.idempotency_key == other.idempotency_key
            && self.scope == other.scope
            && self.limit_key == other.limit_key
            && self.affinity == other.affinity
            && self.invocation_id_notification_idx == other.invocation_id_notification_idx
            && self.result_completion_id == other.result_completion_id
            && self.name == other.name
    }
}
impl_message_traits!(CallInvocationIdCompletionNotification: notification);
impl_message_traits!(CallCompletionNotification: notification);

impl_message_traits!(OneWayCallCommand: command);
impl CommandMessageHeaderEq for OneWayCallCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        self.service_name == other.service_name
            && self.handler_name == other.handler_name
            && (ignore_payload_equality || (self.parameter == other.parameter))
            && self.headers == other.headers
            && self.key == other.key
            && self.idempotency_key == other.idempotency_key
            && self.scope == other.scope
            && self.limit_key == other.limit_key
            && self.affinity == other.affinity
            && self.invocation_id_notification_idx == other.invocation_id_notification_idx
            && self.name == other.name
    }
}

impl_message_traits!(SendSignalCommand: message);
impl_message_traits!(SendSignalCommand: encodable);
impl NamedCommandMessage for SendSignalCommandMessage {
    fn name(&self) -> String {
        self.entry_name.clone()
    }
}
impl CommandMessageHeaderEq for SendSignalCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        if ignore_payload_equality {
            self.target_invocation_id == other.target_invocation_id
                && self.entry_name == other.entry_name
                && self.signal_id == other.signal_id
                && match (&self.result, &other.result) {
                    (
                        Some(send_signal_command_message::Result::Value(_)),
                        Some(send_signal_command_message::Result::Value(_)),
                    ) => true,
                    (x, y) => x.eq(y),
                }
        } else {
            self.eq(other)
        }
    }
}

impl_message_traits!(RunCommand: command eq);
impl_message_traits!(RunCompletionNotification: notification);

impl_message_traits!(AttachInvocationCommand: command eq);
impl_message_traits!(AttachInvocationCompletionNotification: notification);

impl_message_traits!(GetInvocationOutputCommand: command eq);
impl_message_traits!(GetInvocationOutputCompletionNotification: notification);

impl_message_traits!(CompleteAwakeableCommand: command);
impl CommandMessageHeaderEq for CompleteAwakeableCommandMessage {
    fn header_eq(&self, other: &Self, ignore_payload_equality: bool) -> bool {
        if ignore_payload_equality {
            self.name == other.name
                && self.awakeable_id == other.awakeable_id
                && match (&self.result, &other.result) {
                    (
                        Some(complete_awakeable_command_message::Result::Value(_)),
                        Some(complete_awakeable_command_message::Result::Value(_)),
                    ) => true,
                    (x, y) => x.eq(y),
                }
        } else {
            self.eq(other)
        }
    }
}

impl_message_traits!(SignalNotification: notification);

// --- Diffs and Formatting

impl CommandMessageHeaderDiff for InputCommandMessage {
    fn write_diff(&self, _: &Self, _: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        Ok(())
    }
}

impl CommandMessageHeaderDiff for OutputCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        struct DisplayResult<'a>(&'a Option<output_command_message::Result>);

        impl<'a> fmt::Display for DisplayResult<'a> {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                match self.0 {
                    None => write!(f, "<empty>"),
                    Some(output_command_message::Result::Value(value)) => write!(f, "{value}"),
                    Some(output_command_message::Result::Failure(failure)) => {
                        write!(f, "{failure}")
                    }
                }
            }
        }

        if self.result != expected.result {
            f.write_diff(
                "result",
                DisplayResult(&self.result),
                DisplayResult(&expected.result),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for GetLazyStateCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.key != expected.key {
            f.write_bytes_diff("key", &self.key, &expected.key)?;
        }

        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for SetStateCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.key != expected.key {
            f.write_bytes_diff("key", &self.key, &expected.key)?;
        }

        if self.value != expected.value {
            struct DisplayValue<'a>(&'a Option<Value>);

            impl<'a> fmt::Display for DisplayValue<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(value) => write!(f, "{value}"),
                    }
                }
            }

            f.write_diff(
                "value",
                DisplayValue(&self.value),
                DisplayValue(&expected.value),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for ClearStateCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.key != expected.key {
            f.write_bytes_diff("key", &self.key, &expected.key)?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for ClearAllStateCommandMessage {
    fn write_diff(&self, _: &Self, _: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        // No fields to compare other than name, which is common to all command messages
        Ok(())
    }
}

impl CommandMessageHeaderDiff for GetLazyStateKeysCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for GetEagerStateCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.key != expected.key {
            f.write_bytes_diff("key", &self.key, &expected.key)?;
        }

        if self.result != expected.result {
            struct DisplayResult<'a>(&'a Option<get_eager_state_command_message::Result>);

            impl<'a> fmt::Display for DisplayResult<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(get_eager_state_command_message::Result::Void(_)) => write!(f, "void"),
                        Some(get_eager_state_command_message::Result::Value(value)) => {
                            write!(f, "{value}")
                        }
                    }
                }
            }

            f.write_diff(
                "result",
                DisplayResult(&self.result),
                DisplayResult(&expected.result),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for GetEagerStateKeysCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.value != expected.value {
            struct DisplayStateKeys<'a>(&'a Option<StateKeys>);

            impl<'a> fmt::Display for DisplayStateKeys<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(state_keys) => {
                            write!(f, "[")?;
                            for (i, key) in state_keys.keys.iter().enumerate() {
                                if i > 0 {
                                    write!(f, ", ")?;
                                }
                                write!(f, "'{}'", String::from_utf8_lossy(key))?;
                            }
                            write!(f, "]")
                        }
                    }
                }
            }

            f.write_diff(
                "value",
                DisplayStateKeys(&self.value),
                DisplayStateKeys(&expected.value),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for GetPromiseCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.key != expected.key {
            f.write_diff("key", &self.key, &expected.key)?;
        }

        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for PeekPromiseCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.key != expected.key {
            f.write_diff("key", &self.key, &expected.key)?;
        }

        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for CompletePromiseCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.key != expected.key {
            f.write_diff("key", &self.key, &expected.key)?;
        }

        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        if self.completion != expected.completion {
            struct DisplayCompletion<'a>(&'a Option<complete_promise_command_message::Completion>);

            impl<'a> fmt::Display for DisplayCompletion<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(complete_promise_command_message::Completion::CompletionValue(
                            value,
                        )) => {
                            write!(f, "{value}")
                        }
                        Some(complete_promise_command_message::Completion::CompletionFailure(
                            failure,
                        )) => {
                            write!(f, "{failure}")
                        }
                    }
                }
            }

            f.write_diff(
                "completion",
                DisplayCompletion(&self.completion),
                DisplayCompletion(&expected.completion),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for SleepCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.name != expected.name {
            f.write_diff("name", &self.name, &expected.name)?;
        }

        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for CallCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.service_name != expected.service_name {
            f.write_diff("service_name", &self.service_name, &expected.service_name)?;
        }

        if self.handler_name != expected.handler_name {
            f.write_diff("handler_name", &self.handler_name, &expected.handler_name)?;
        }

        if self.parameter != expected.parameter {
            f.write_bytes_diff("parameter", &self.parameter, &expected.parameter)?;
        }

        if self.key != expected.key {
            f.write_diff("key", &self.key, &expected.key)?;
        }

        if self.headers != expected.headers {
            f.write_diff(
                "headers",
                DisplaySlice(&self.headers),
                DisplaySlice(&expected.headers),
            )?;
        }

        if self.name != expected.name {
            f.write_diff("name", &self.name, &expected.name)?;
        }

        if self.idempotency_key != expected.idempotency_key {
            f.write_diff(
                "idempotency_key",
                DisplayOptionalString(&self.idempotency_key),
                DisplayOptionalString(&expected.idempotency_key),
            )?;
        }

        if self.scope != expected.scope {
            f.write_diff(
                "scope",
                DisplayOptionalString(&self.scope),
                DisplayOptionalString(&expected.scope),
            )?;
        }

        if self.limit_key != expected.limit_key {
            f.write_diff(
                "limit_key",
                DisplayOptionalString(&self.limit_key),
                DisplayOptionalString(&expected.limit_key),
            )?;
        }

        if self.affinity != expected.affinity {
            f.write_diff(
                "affinity",
                DisplayDeploymentAffinity(self.affinity),
                DisplayDeploymentAffinity(expected.affinity),
            )?;
        }

        if self.invocation_id_notification_idx != expected.invocation_id_notification_idx {
            f.write_diff(
                "invocation_id_notification_idx",
                self.invocation_id_notification_idx,
                expected.invocation_id_notification_idx,
            )?;
        }

        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for OneWayCallCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.service_name != expected.service_name {
            f.write_diff("service_name", &self.service_name, &expected.service_name)?;
        }

        if self.handler_name != expected.handler_name {
            f.write_diff("handler_name", &self.handler_name, &expected.handler_name)?;
        }

        if self.parameter != expected.parameter {
            f.write_bytes_diff("parameter", &self.parameter, &expected.parameter)?;
        }

        if self.key != expected.key {
            f.write_diff("key", &self.key, &expected.key)?;
        }

        if self.headers != expected.headers {
            f.write_diff(
                "headers",
                DisplaySlice(&self.headers),
                DisplaySlice(&expected.headers),
            )?;
        }

        if self.name != expected.name {
            f.write_diff("name", &self.name, &expected.name)?;
        }

        if self.idempotency_key != expected.idempotency_key {
            f.write_diff(
                "idempotency_key",
                DisplayOptionalString(&self.idempotency_key),
                DisplayOptionalString(&expected.idempotency_key),
            )?;
        }

        if self.scope != expected.scope {
            f.write_diff(
                "scope",
                DisplayOptionalString(&self.scope),
                DisplayOptionalString(&expected.scope),
            )?;
        }

        if self.limit_key != expected.limit_key {
            f.write_diff(
                "limit_key",
                DisplayOptionalString(&self.limit_key),
                DisplayOptionalString(&expected.limit_key),
            )?;
        }

        if self.affinity != expected.affinity {
            f.write_diff(
                "affinity",
                DisplayDeploymentAffinity(self.affinity),
                DisplayDeploymentAffinity(expected.affinity),
            )?;
        }

        if self.invocation_id_notification_idx != expected.invocation_id_notification_idx {
            f.write_diff(
                "invocation_id_notification_idx",
                self.invocation_id_notification_idx,
                expected.invocation_id_notification_idx,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for SendSignalCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.target_invocation_id != expected.target_invocation_id {
            f.write_diff(
                "target_invocation_id",
                &self.target_invocation_id,
                &expected.target_invocation_id,
            )?;
        }

        if self.signal_id != expected.signal_id {
            struct DisplaySignalId<'a>(&'a Option<send_signal_command_message::SignalId>);

            impl<'a> fmt::Display for DisplaySignalId<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(send_signal_command_message::SignalId::Idx(idx)) => {
                            write!(f, "{idx}")
                        }
                        Some(send_signal_command_message::SignalId::Name(name)) => {
                            write!(f, "{name}")
                        }
                    }
                }
            }

            f.write_diff(
                "signal_id",
                DisplaySignalId(&self.signal_id),
                DisplaySignalId(&expected.signal_id),
            )?;
        }

        if self.result != expected.result {
            struct DisplayResult<'a>(&'a Option<send_signal_command_message::Result>);

            impl<'a> fmt::Display for DisplayResult<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(send_signal_command_message::Result::Void(_)) => write!(f, "void"),
                        Some(send_signal_command_message::Result::Value(value)) => {
                            write!(f, "{value}")
                        }
                        Some(send_signal_command_message::Result::Failure(failure)) => {
                            write!(f, "{failure}")
                        }
                    }
                }
            }

            f.write_diff(
                "result",
                DisplayResult(&self.result),
                DisplayResult(&expected.result),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for RunCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.name != expected.name {
            f.write_diff("name", &self.name, &expected.name)?;
        }

        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for AttachInvocationCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        if self.target != expected.target {
            struct DisplayTarget<'a>(&'a Option<attach_invocation_command_message::Target>);

            impl<'a> fmt::Display for DisplayTarget<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(attach_invocation_command_message::Target::InvocationId(id)) => {
                            write!(f, "{id}")
                        }
                        Some(
                            attach_invocation_command_message::Target::IdempotentRequestTarget(_),
                        ) => {
                            write!(f, "IdempotentRequestTarget")
                        }
                        Some(attach_invocation_command_message::Target::WorkflowTarget(_)) => {
                            write!(f, "WorkflowTarget")
                        }
                    }
                }
            }

            f.write_diff(
                "target",
                DisplayTarget(&self.target),
                DisplayTarget(&expected.target),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for GetInvocationOutputCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.result_completion_id != expected.result_completion_id {
            f.write_diff(
                "result_completion_id",
                self.result_completion_id,
                expected.result_completion_id,
            )?;
        }

        if self.target != expected.target {
            struct DisplayTarget<'a>(&'a Option<get_invocation_output_command_message::Target>);

            impl<'a> fmt::Display for DisplayTarget<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(get_invocation_output_command_message::Target::InvocationId(id)) => {
                            write!(f, "{id}")
                        }
                        Some(
                            get_invocation_output_command_message::Target::IdempotentRequestTarget(
                                _,
                            ),
                        ) => {
                            write!(f, "IdempotentRequestTarget")
                        }
                        Some(get_invocation_output_command_message::Target::WorkflowTarget(_)) => {
                            write!(f, "WorkflowTarget")
                        }
                    }
                }
            }

            f.write_diff(
                "target",
                DisplayTarget(&self.target),
                DisplayTarget(&expected.target),
            )?;
        }

        Ok(())
    }
}

impl CommandMessageHeaderDiff for CompleteAwakeableCommandMessage {
    fn write_diff(&self, expected: &Self, mut f: crate::fmt::DiffFormatter<'_, '_>) -> fmt::Result {
        if self.awakeable_id != expected.awakeable_id {
            f.write_diff("awakeable_id", &self.awakeable_id, &expected.awakeable_id)?;
        }

        if self.result != expected.result {
            struct DisplayResult<'a>(&'a Option<complete_awakeable_command_message::Result>);

            impl<'a> fmt::Display for DisplayResult<'a> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        None => write!(f, "<empty>"),
                        Some(complete_awakeable_command_message::Result::Value(value)) => {
                            write!(f, "{value}")
                        }
                        Some(complete_awakeable_command_message::Result::Failure(failure)) => {
                            write!(f, "{failure}")
                        }
                    }
                }
            }

            f.write_diff(
                "result",
                DisplayResult(&self.result),
                DisplayResult(&expected.result),
            )?;
        }

        Ok(())
    }
}

struct DisplayOptionalString<'a>(&'a Option<String>);

impl<'a> fmt::Display for DisplayOptionalString<'a> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.0 {
            None => write!(f, "<empty>"),
            Some(s) => write!(f, "{s}"),
        }
    }
}

struct DisplayDeploymentAffinity(i32);

impl fmt::Display for DisplayDeploymentAffinity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match DeploymentAffinity::try_from(self.0) {
            Ok(a) => write!(f, "{}", a.as_str_name()),
            Err(_) => write!(f, "<unknown {}>", self.0),
        }
    }
}

impl From<crate::DeploymentAffinity> for DeploymentAffinity {
    fn from(value: crate::DeploymentAffinity) -> Self {
        match value {
            crate::DeploymentAffinity::None => DeploymentAffinity::None,
            crate::DeploymentAffinity::Preferred => DeploymentAffinity::Preferred,
            crate::DeploymentAffinity::Required => DeploymentAffinity::Required,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Ok(content) = std::str::from_utf8(&self.content) {
            write!(f, "'{content}'")
        } else {
            write!(f, "{:?}", self.content)
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "error [{}] '{}'", self.code, self.message)
    }
}

impl fmt::Display for Header {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}: {}", self.key, self.value)
    }
}

struct DisplaySlice<'a, T>(&'a [T]);

impl<'a, T: fmt::Display> fmt::Display for DisplaySlice<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        for (i, item) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", item)?;
        }
        Ok(())
    }
}

// --- Other conversions

impl From<crate::TerminalFailure> for Failure {
    fn from(value: crate::TerminalFailure) -> Self {
        Self {
            code: value.code as u32,
            message: value.message,
            metadata: value
                .metadata
                .into_iter()
                .map(|(key, value)| FailureMetadata { key, value })
                .collect(),
        }
    }
}

impl From<Failure> for crate::TerminalFailure {
    fn from(value: Failure) -> Self {
        Self {
            code: value.code as u16,
            message: value.message,
            metadata: value
                .metadata
                .into_iter()
                .map(|fm| (fm.key, fm.value))
                .collect(),
        }
    }
}

impl From<Header> for crate::Header {
    fn from(header: Header) -> Self {
        Self {
            key: Cow::Owned(header.key),
            value: Cow::Owned(header.value),
        }
    }
}

impl From<crate::Header> for Header {
    fn from(header: crate::Header) -> Self {
        Self {
            key: header.key.into(),
            value: header.value.into(),
        }
    }
}

impl From<Bytes> for Value {
    fn from(content: Bytes) -> Self {
        Self { content }
    }
}

impl From<NotificationResult> for crate::Value {
    fn from(value: NotificationResult) -> Self {
        match value {
            NotificationResult::Void(_) => crate::Value::Void,
            NotificationResult::Value(v) => crate::Value::Success(v.content),
            NotificationResult::Failure(f) => crate::Value::Failure(f.into()),
            NotificationResult::InvocationId(id) => crate::Value::InvocationId(id),
            NotificationResult::StateKeys(sk) => crate::Value::StateKeys(
                sk.keys
                    .iter()
                    .map(|b| String::from_utf8_lossy(b).to_string())
                    .collect(),
            ),
        }
    }
}

impl From<&Error> for ErrorMessage {
    fn from(value: &Error) -> ErrorMessage {
        Self {
            code: value.code as u32,
            message: value.message.clone().into_owned(),
            stacktrace: value.stacktrace.clone(),
            related_command_index: value.related_command.as_ref().map(|cmd| cmd.index),
            related_command_name: value
                .related_command
                .as_ref()
                .and_then(|rc| rc.name.as_ref())
                .filter(|&name| !name.is_empty())
                .map(|name| name.clone().into_owned()),
            related_command_type: value
                .related_command
                .as_ref()
                .map(|cmd| u16::from(cmd.ty).into()),
            next_retry_delay: value.next_retry_delay.map(|d|
                // Saturate if duration is too large
                u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
            behavior: i32::from(value.behavior),
        }
    }
}

#[inline]
fn encode_message<T: RestateMessage>(msg: &T) -> Bytes {
    encode_message_with_custom_header(msg, MessageHeader::new)
}

#[inline]
fn encode_message_with_custom_header<T: RestateMessage>(
    msg: &T,
    header_factory: impl FnOnce(MessageType, u32) -> MessageHeader,
) -> Bytes {
    let msg_encoded_len = msg.encoded_len();
    // Header is 8 bytes
    let buf_len = 8 + msg_encoded_len;
    let mut buf = BytesMut::with_capacity(buf_len);

    // Write header out
    let header = header_factory(T::ty(), msg_encoded_len as u32);
    buf.put_u64(header.into());

    // Write payload out
    // Note:
    // prost::EncodeError can be triggered only by a buffer smaller than required,
    // but because we create the buffer a couple of lines above using the size computed by prost,
    // this can happen only if there is a very bad bug in prost.
    msg.encode(&mut buf).expect(
        "Encoding messages should be infallible, \
                    this error indicates a bug in the invoker code. \
                    Please contact the Restate developers.",
    );

    buf.freeze()
}

#[cfg(test)]
mod tests {

    impl From<&str> for super::signal_notification_message::SignalId {
        fn from(value: &str) -> Self {
            Self::Name(value.to_string())
        }
    }

    impl From<u32> for super::signal_notification_message::SignalId {
        fn from(value: u32) -> Self {
            Self::Idx(value)
        }
    }
}
