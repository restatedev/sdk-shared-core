// Copyright (c) 2023 -  Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::CommandType;
use std::fmt;

const COMMAND_ENTRY_MASK: u16 = 0x0400;
const NOTIFICATION_ENTRY_MASK: u16 = 0x8000;
const CUSTOM_ENTRY_MASK: u16 = 0xFC00;

const REQUESTED_ACK_MASK: u16 = 0x8000;

type MessageTypeId = u16;

#[derive(Debug, thiserror::Error)]
#[error("unknown protocol.message code {0:#x}")]
pub struct UnknownMessageType(pub(crate) u16);

// This macro generates the MessageKind enum, together with the conversions back and forth to MessageTypeId
macro_rules! gen_message_type_enum {
    (@gen_enum [] -> [$($body:tt)*]) => {
        #[derive(Copy, Clone, Debug, PartialEq, Eq)]
        pub enum MessageType {
            $($body)*
            CustomEntry(u16)
        }
    };
    (@gen_enum [$variant:ident = $id:literal, $($tail:tt)*] -> [$($body:tt)*]) => {
        gen_message_type_enum!(@gen_enum [$($tail)*] -> [$variant, $($body)*]);
    };

    (@gen_id [] -> [$($variant:ident, $id:literal,)*]) => {
        impl TryFrom<MessageTypeId> for MessageType {
            type Error = UnknownMessageType;

            fn try_from(value: MessageTypeId) -> Result<Self, UnknownMessageType> {
                match value {
                    $($id => Ok(MessageType::$variant),)*
                    v if (v & CUSTOM_ENTRY_MASK) != 0 => Ok(MessageType::CustomEntry(v)),
                    v => Err(UnknownMessageType(v)),
                }
            }
        }

        impl From<MessageType> for MessageTypeId {
            fn from(mt: MessageType) -> Self {
                match mt {
                    $(MessageType::$variant => $id,)*
                    MessageType::CustomEntry(id) => id
                }
            }
        }
    };
    (@gen_id [$variant:ident = $id:literal, $($tail:tt)*] -> [$($body:tt)*]) => {
        gen_message_type_enum!(@gen_id [$($tail)*] -> [$variant, $id, $($body)*]);
    };

    // Entrypoint of the macro
    ($($tokens:tt)*) => {
        gen_message_type_enum!(@gen_enum [$($tokens)*] -> []);
        gen_message_type_enum!(@gen_id [$($tokens)*] -> []);
    };
}

gen_message_type_enum!(
    Start = 0x0000,
    Suspension = 0x0001,
    Error = 0x0002,
    End = 0x0003,
    CommandAck = 0x0004,
    ProposeRunCompletion = 0x0005,
    AwaitingOn = 0x0006,
    ProposeRunCompletionAck = 0x0007,
    GetStateEphemeralCommand = 0x0200,
    GetRequestClaimsEphemeralCommand = 0x0201,
    GetStateEphemeralNotification = 0x0300,
    GetRequestClaimsEphemeralNotification = 0x0301,
    InputCommand = 0x0400,
    OutputCommand = 0x0401,
    GetLazyStateCommand = 0x0402,
    GetLazyStateCompletionNotification = 0x8002,
    SetStateCommand = 0x0403,
    ClearStateCommand = 0x0404,
    ClearAllStateCommand = 0x0405,
    GetLazyStateKeysCommand = 0x0406,
    GetLazyStateKeysCompletionNotification = 0x8006,
    GetEagerStateCommand = 0x0407,
    GetEagerStateKeysCommand = 0x0408,
    GetPromiseCommand = 0x0409,
    GetPromiseCompletionNotification = 0x8009,
    PeekPromiseCommand = 0x040A,
    PeekPromiseCompletionNotification = 0x800A,
    CompletePromiseCommand = 0x040B,
    CompletePromiseCompletionNotification = 0x800B,
    SleepCommand = 0x040C,
    SleepCompletionNotification = 0x800C,
    CallCommand = 0x040D,
    CallInvocationIdCompletionNotification = 0x800E,
    CallCompletionNotification = 0x800D,
    OneWayCallCommand = 0x040E,
    SendSignalCommand = 0x0410,
    RunCommand = 0x0411,
    RunCompletionNotification = 0x8011,
    AttachInvocationCommand = 0x0412,
    AttachInvocationCompletionNotification = 0x8012,
    GetInvocationOutputCommand = 0x0413,
    GetInvocationOutputCompletionNotification = 0x8013,
    CompleteAwakeableCommand = 0x0414,
    SignalNotification = 0xFBFF,
);

impl MessageType {
    fn id(&self) -> MessageTypeId {
        MessageTypeId::from(*self)
    }

    pub fn is_command(&self) -> bool {
        (COMMAND_ENTRY_MASK..NOTIFICATION_ENTRY_MASK).contains(&self.id())
    }

    pub fn is_notification(&self) -> bool {
        (NOTIFICATION_ENTRY_MASK..CUSTOM_ENTRY_MASK).contains(&self.id())
    }

    /// Returns true if this message type carries the `requires_ack` flag in its header:
    /// every command, which the runtime then acks with a [`MessageType::CommandAck`] once stored,
    /// and the run completion proposal.
    pub fn allows_ack(&self) -> bool {
        self.is_command() || matches!(self, MessageType::ProposeRunCompletion)
    }
}

impl fmt::Display for MessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match CommandType::try_from(*self) {
            Ok(ct) => write!(f, "{ct}"),
            Err(mt) => write!(f, "{mt:?}"),
        }
    }
}

/// Generic over the registry of message types, `T`: the durable execution protocol's
/// [`MessageType`] by default, so that every existing use is unchanged.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MessageHeader<T = MessageType> {
    ty: T,
    length: u32,
    flags: u16,
}

impl<T: Copy> MessageHeader<T> {
    /// A header with no flag set.
    #[inline]
    pub fn new_plain(ty: T, length: u32) -> Self {
        Self {
            ty,
            length,
            flags: 0,
        }
    }

    #[inline]
    pub fn ty(&self) -> T {
        self.ty
    }

    #[inline]
    pub fn length(&self) -> u32 {
        self.length
    }

    /// The 16 bits after the type: flags in the durable execution protocol, reserved (zero) in
    /// the explicit recovery protocol.
    #[inline]
    pub fn flags(&self) -> u16 {
        self.flags
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MessageFlags {
    RequestedAck,
}

impl MessageHeader {
    #[inline]
    pub fn new(ty: MessageType, length: u32) -> Self {
        Self::new_with_flags(ty, length, &[])
    }

    #[inline]
    pub fn new_with_flags(ty: MessageType, length: u32, flags_slice: &[MessageFlags]) -> Self {
        let mut flags: u16 = 0;
        for flag in flags_slice {
            match flag {
                MessageFlags::RequestedAck => flags |= REQUESTED_ACK_MASK,
            }
        }
        Self { ty, length, flags }
    }

    #[inline]
    pub fn message_type(&self) -> MessageType {
        self.ty
    }

    #[inline]
    pub fn message_length(&self) -> u32 {
        self.length
    }

    /// `Some(_)` when the message type carries the `requires_ack` flag, `None` otherwise.
    #[inline]
    pub fn requested_ack(&self) -> Option<bool> {
        if self.ty.allows_ack() {
            Some((self.flags & REQUESTED_ACK_MASK) != 0)
        } else {
            None
        }
    }
}

impl<T: TryFrom<u16, Error = UnknownMessageType>> TryFrom<u64> for MessageHeader<T> {
    type Error = UnknownMessageType;

    /// Deserialize the protocol header.
    /// See https://github.com/restatedev/sdk-shared-core/blob/main/docs/service-invocation-protocol.md#message-header
    fn try_from(value: u64) -> Result<Self, Self::Error> {
        let ty_code = (value >> 48) as u16;
        let ty: T = ty_code.try_into()?;
        let flags = (value >> 32) as u16;
        let length = value as u32;

        Ok(MessageHeader { ty, length, flags })
    }
}

impl<T: Into<u16>> From<MessageHeader<T>> for u64 {
    /// Serialize the protocol header.
    /// See https://github.com/restatedev/sdk-shared-core/blob/main/docs/service-invocation-protocol.md#message-header
    fn from(message_header: MessageHeader<T>) -> Self {
        ((message_header.ty.into() as u64) << 48)
            | ((message_header.flags as u64) << 32)
            | (message_header.length as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::{MessageType::*, *};

    macro_rules! roundtrip_test {
        ($test_name:ident, $header:expr, $ty:expr, $len:expr) => {
            #[test]
            fn $test_name() {
                let serialized: u64 = $header.into();
                let header: MessageHeader = serialized.try_into().unwrap();

                assert_eq!(header.message_type(), $ty);
                assert_eq!(header.message_length(), $len);
            }
        };
    }

    roundtrip_test!(
        get_state_empty,
        MessageHeader::new(GetLazyStateCommand, 0),
        GetLazyStateCommand,
        0
    );

    roundtrip_test!(
        get_state_with_length,
        MessageHeader::new(GetLazyStateCommand, 22),
        GetLazyStateCommand,
        22
    );

    roundtrip_test!(
        get_state_ephemeral_command,
        MessageHeader::new(GetStateEphemeralCommand, 10),
        GetStateEphemeralCommand,
        10
    );

    roundtrip_test!(
        get_state_ephemeral_notification,
        MessageHeader::new(GetStateEphemeralNotification, 22),
        GetStateEphemeralNotification,
        22
    );

    roundtrip_test!(
        get_request_claims_ephemeral_command,
        MessageHeader::new(GetRequestClaimsEphemeralCommand, 2),
        GetRequestClaimsEphemeralCommand,
        2
    );

    roundtrip_test!(
        get_request_claims_ephemeral_notification,
        MessageHeader::new(GetRequestClaimsEphemeralNotification, 4096),
        GetRequestClaimsEphemeralNotification,
        4096
    );

    #[test]
    fn ephemeral_message_types_ranges() {
        // Ephemeral commands live in 0x0200..0x0300, their notifications in 0x0300..0x0400,
        // paired by the low byte. They're neither journal commands nor notifications.
        for (ty, id) in [
            (GetStateEphemeralCommand, 0x0200u16),
            (GetStateEphemeralNotification, 0x0300u16),
            (GetRequestClaimsEphemeralCommand, 0x0201u16),
            (GetRequestClaimsEphemeralNotification, 0x0301u16),
        ] {
            assert_eq!(u16::from(ty), id);
            assert_eq!(MessageType::try_from(id).unwrap(), ty);
            assert!(!ty.is_command());
            assert!(!ty.is_notification());
        }
    }

    roundtrip_test!(
        custom_entry,
        MessageHeader::new(CustomEntry(0xFC01), 10341),
        CustomEntry(0xFC01),
        10341
    );

    #[test]
    fn propose_run_completion_with_requested_ack_roundtrip() {
        let original =
            MessageHeader::new_with_flags(ProposeRunCompletion, 42, &[MessageFlags::RequestedAck]);
        let serialized: u64 = original.into();

        // The flag bit must be set in the wire form.
        assert_ne!(((serialized >> 32) as u16) & REQUESTED_ACK_MASK, 0);

        let header: MessageHeader = serialized.try_into().unwrap();
        assert_eq!(header.message_type(), ProposeRunCompletion);
        assert_eq!(header.message_length(), 42);
        assert_eq!(header.requested_ack(), Some(true));
    }

    roundtrip_test!(
        command_ack,
        MessageHeader::new(CommandAck, 2),
        CommandAck,
        2
    );

    #[test]
    fn command_requested_ack_roundtrip() {
        let header: MessageHeader = u64::from(MessageHeader::new_with_flags(
            SetStateCommand,
            12,
            &[MessageFlags::RequestedAck],
        ))
        .try_into()
        .unwrap();
        assert_eq!(header.message_type(), SetStateCommand);
        assert_eq!(header.message_length(), 12);
        assert_eq!(header.requested_ack(), Some(true));

        let header: MessageHeader = u64::from(MessageHeader::new(SetStateCommand, 12))
            .try_into()
            .unwrap();
        assert_eq!(header.requested_ack(), Some(false));
    }

    #[test]
    fn notification_and_control_frames_carry_no_ack_flag() {
        for ty in [GetLazyStateCompletionNotification, CommandAck, End] {
            let header: MessageHeader = u64::from(MessageHeader::new(ty, 3)).try_into().unwrap();
            assert_eq!(header.requested_ack(), None);
        }
    }

    #[test]
    fn propose_run_completion_without_requested_ack_roundtrip() {
        let original = MessageHeader::new(ProposeRunCompletion, 42);
        let serialized: u64 = original.into();

        assert_eq!(((serialized >> 32) as u16) & REQUESTED_ACK_MASK, 0);

        let header: MessageHeader = serialized.try_into().unwrap();
        assert_eq!(header.message_type(), ProposeRunCompletion);
        assert_eq!(header.message_length(), 42);
        // ProposeRunCompletion carries the flag; when not set on the wire it decodes as Some(false).
        assert_eq!(header.requested_ack(), Some(false));
    }
}
