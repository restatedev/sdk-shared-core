// Copyright (c) 2023 -  Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::header::UnknownMessageType;
use super::messages::{RestateEncodableMessage, RestateMessage};
use super::*;

use std::mem;

use crate::vm::errors::CommandTypeMismatchError;
use bytes::{Buf, Bytes};
use bytes_utils::SegmentedBuf;
use prost::Message;

#[derive(Debug, thiserror::Error)]
pub enum DecodingError {
    #[error("cannot decode protocol message type {0:?}. Reason: {1:?}")]
    DecodeMessage(MessageType, #[source] prost::DecodeError),
    #[error(transparent)]
    UnexpectedMessageType(CommandTypeMismatchError),
    #[error("expected message type {expected:?} to have field {field}")]
    MissingField {
        expected: MessageType,
        field: &'static str,
    },
    #[error(transparent)]
    UnknownMessageType(#[from] UnknownMessageType),
}

// --- Input protocol.message encoder

pub struct Encoder {
    service_protocol_version: Version,
}

impl Encoder {
    pub fn new(service_protocol_version: Version) -> Self {
        assert!(
            service_protocol_version >= Version::minimum_supported_version(),
            "Encoder only supports service protocol version {:?} <= x <= {:?}",
            Version::minimum_supported_version(),
            Version::maximum_supported_version()
        );
        Self {
            service_protocol_version,
        }
    }

    /// Encodes a protocol message to bytes
    pub fn encode<M: RestateEncodableMessage>(&self, msg: &M) -> Bytes {
        msg.encode(self.service_protocol_version)
    }
}

// --- Input protocol.message decoder

/// Generic over the registry of message types, as [`MessageHeader`].
#[derive(Debug, Clone, PartialEq)]
pub struct RawMessage<T = MessageType>(MessageHeader<T>, Bytes);

impl<T: Copy> RawMessage<T> {
    /// The message's type, flags and length.
    pub fn raw_header(&self) -> MessageHeader<T> {
        self.0
    }

    pub fn into_payload(self) -> Bytes {
        self.1
    }
}

impl RawMessage {
    pub fn ty(&self) -> MessageType {
        self.0.message_type()
    }

    #[cfg(any(test, feature = "_protocol"))]
    pub fn header(&self) -> MessageHeader {
        self.0
    }

    /// Decodes the message body according to its type and pretty prints it with `{:#?}`.
    /// Meant for debugging tools, e.g. the Wireshark dissector.
    #[cfg(any(test, feature = "_protocol"))]
    pub fn proto_debug(&self) -> String {
        macro_rules! debug_by_type {
            ($($ty:ident),* $(,)?) => {
                pastey::paste! {
                    match self.0.message_type() {
                        $(MessageType::$ty => match messages::[<$ty Message>]::decode(self.1.clone()) {
                            Ok(m) => format!("{m:#?}"),
                            Err(e) => format!("<failed to decode {:?}: {e}>", MessageType::$ty),
                        },)*
                        MessageType::CustomEntry(_) => format!("{:02x?}", self.1.as_ref()),
                    }
                }
            };
        }

        debug_by_type!(
            Start,
            Suspension,
            Error,
            End,
            CommandAck,
            ProposeRunCompletion,
            AwaitingOn,
            ProposeRunCompletionAck,
            GetStateEphemeralCommand,
            GetStateEphemeralNotification,
            GetRequestClaimsEphemeralCommand,
            GetRequestClaimsEphemeralNotification,
            InputCommand,
            OutputCommand,
            GetLazyStateCommand,
            GetLazyStateCompletionNotification,
            SetStateCommand,
            ClearStateCommand,
            ClearAllStateCommand,
            GetLazyStateKeysCommand,
            GetLazyStateKeysCompletionNotification,
            GetEagerStateCommand,
            GetEagerStateKeysCommand,
            GetPromiseCommand,
            GetPromiseCompletionNotification,
            PeekPromiseCommand,
            PeekPromiseCompletionNotification,
            CompletePromiseCommand,
            CompletePromiseCompletionNotification,
            SleepCommand,
            SleepCompletionNotification,
            CallCommand,
            CallInvocationIdCompletionNotification,
            CallCompletionNotification,
            OneWayCallCommand,
            SendSignalCommand,
            RunCommand,
            RunCompletionNotification,
            AttachInvocationCommand,
            AttachInvocationCompletionNotification,
            GetInvocationOutputCommand,
            GetInvocationOutputCompletionNotification,
            CompleteAwakeableCommand,
            SignalNotification,
        )
    }

    pub fn decode_to<M: RestateMessage>(self, command_index: i64) -> Result<M, DecodingError> {
        if self.0.message_type() != M::ty() {
            return Err(DecodingError::UnexpectedMessageType(
                CommandTypeMismatchError::new(command_index, self.0.message_type(), M::ty()),
            ));
        }
        M::decode(self.1).map_err(|e| DecodingError::DecodeMessage(self.0.message_type(), e))
    }

    pub fn decode_as_notification(self) -> Result<Notification, DecodingError> {
        let ty = self.ty();
        assert!(ty.is_notification(), "Expected a notification");

        let messages::NotificationTemplate { id, result } =
            messages::NotificationTemplate::decode(self.1)
                .map_err(|e| DecodingError::DecodeMessage(self.0.message_type(), e))?;

        Ok(Notification {
            id: id.ok_or(DecodingError::MissingField {
                expected: ty,
                field: "id",
            })?,
            result: result.ok_or(DecodingError::MissingField {
                expected: ty,
                field: "result",
            })?,
        })
    }
}

/// Stateful decoder to decode [`RestateMessage`]
///
/// Generic over the registry of message types, as [`MessageHeader`]. The framing is the
/// same in both protocol families: an 8-byte header, then the payload.
pub struct Decoder<T = MessageType> {
    buf: SegmentedBuf<Bytes>,
    state: DecoderState<T>,
}

impl Decoder {
    pub fn new(service_protocol_version: Version) -> Self {
        assert!(
            service_protocol_version >= Version::minimum_supported_version(),
            "Decoder only supports service protocol version {:?} <= x <= {:?}",
            Version::minimum_supported_version(),
            Version::maximum_supported_version()
        );
        Self::for_registry()
    }
}

impl<T: Copy + TryFrom<u16, Error = UnknownMessageType>> Decoder<T> {
    /// A decoder of the messages whose types `T` lists.
    pub fn for_registry() -> Self {
        Self {
            buf: SegmentedBuf::new(),
            state: DecoderState::WaitingHeader,
        }
    }

    /// Concatenate a new chunk in the internal buffer.
    pub fn push(&mut self, buf: Bytes) {
        self.buf.push(buf)
    }

    /// Whether the decoder holds an incomplete message (partial header or payload).
    pub fn has_buffered_data(&self) -> bool {
        self.buf.remaining() > 0 || matches!(self.state, DecoderState::WaitingPayload(_))
    }

    /// Try to consume the next protocol.message in the internal buffer.
    pub fn consume_next(&mut self) -> Result<Option<RawMessage<T>>, DecodingError> {
        loop {
            let remaining = self.buf.remaining();

            if remaining < self.state.needs_bytes() {
                return Ok(None);
            }

            if let Some(res) = self.state.decode(&mut self.buf)? {
                return Ok(Some(res));
            }
        }
    }
}

#[derive(Default)]
enum DecoderState<T> {
    #[default]
    WaitingHeader,
    WaitingPayload(MessageHeader<T>),
}

impl<T: Copy + TryFrom<u16, Error = UnknownMessageType>> DecoderState<T> {
    fn needs_bytes(&self) -> usize {
        match self {
            DecoderState::WaitingHeader => 8,
            DecoderState::WaitingPayload(h) => h.length() as usize,
        }
    }

    fn decode(&mut self, mut buf: impl Buf) -> Result<Option<RawMessage<T>>, DecodingError> {
        let mut res = None;

        *self = match mem::take(self) {
            DecoderState::WaitingHeader => {
                let header: MessageHeader<T> = buf.get_u64().try_into()?;
                DecoderState::WaitingPayload(header)
            }
            DecoderState::WaitingPayload(h) => {
                let msg = RawMessage(h, buf.copy_to_bytes(h.length() as usize));
                res = Some(msg);
                DecoderState::WaitingHeader
            }
        };

        Ok(res)
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn fill_decoder_with_several_messages() {
        let encoder = Encoder::new(Version::maximum_supported_version());
        let mut decoder = Decoder::new(Version::maximum_supported_version());

        let expected_msg_0 = messages::StartMessage {
            id: "key".into(),
            debug_id: "key".into(),
            known_entries: 1,
            state_map: vec![],
            partial_state: true,
            key: "key".to_string(),
            retry_count_since_last_stored_entry: 0,
            duration_since_last_stored_entry: 0,
            random_seed: 0,
            scope: None,
            limit_key: None,
            idempotency_key: None,
            features: vec![],
        };

        let expected_msg_1 = messages::InputCommandMessage {
            value: Some(messages::Value {
                content: Bytes::from_static("input".as_bytes()),
            }),
            ..messages::InputCommandMessage::default()
        };
        let expected_msg_2 = messages::GetLazyStateCompletionNotificationMessage {
            completion_id: 1,
            result: Some(
                messages::get_lazy_state_completion_notification_message::Result::Void(
                    messages::Void::default(),
                ),
            ),
        };

        decoder.push(encoder.encode(&expected_msg_0));
        decoder.push(encoder.encode(&expected_msg_1));
        decoder.push(encoder.encode(&expected_msg_2));

        let actual_msg_0 = decoder.consume_next().unwrap().unwrap();
        assert_eq!(actual_msg_0.ty(), MessageType::Start);
        assert_eq!(
            actual_msg_0.decode_to::<messages::StartMessage>(0).unwrap(),
            expected_msg_0
        );

        let actual_msg_1 = decoder.consume_next().unwrap().unwrap();
        assert_eq!(
            actual_msg_1.header().message_type(),
            MessageType::InputCommand
        );
        assert_eq!(
            actual_msg_1
                .decode_to::<messages::InputCommandMessage>(1)
                .unwrap(),
            expected_msg_1
        );

        let actual_msg_2 = decoder.consume_next().unwrap().unwrap();
        assert_eq!(
            actual_msg_2.header().message_type(),
            MessageType::GetLazyStateCompletionNotification
        );
        assert_eq!(
            actual_msg_2
                .decode_to::<messages::GetLazyStateCompletionNotificationMessage>(2)
                .unwrap(),
            expected_msg_2
        );

        assert!(decoder.consume_next().unwrap().is_none());
    }

    #[test]
    fn proto_debug() {
        let encoder = Encoder::new(Version::maximum_supported_version());
        let mut decoder = Decoder::new(Version::maximum_supported_version());

        decoder.push(encoder.encode(&messages::SetStateCommandMessage {
            key: Bytes::from_static(b"my-key"),
            ..Default::default()
        }));
        // Custom entry: printed as raw bytes
        decoder.push(Bytes::from_static(&[
            0xFC, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0xAB, 0xCD,
        ]));

        let msg = decoder.consume_next().unwrap().unwrap();
        let debug = msg.proto_debug();
        assert!(debug.starts_with("SetStateCommandMessage {"), "{debug}");
        assert!(debug.contains("key: b\"my-key\""), "{debug}");

        let msg = decoder.consume_next().unwrap().unwrap();
        assert_eq!(msg.ty(), MessageType::CustomEntry(0xFC01));
        assert_eq!(msg.proto_debug(), "[ab, cd]");
    }

    #[test]
    fn fill_decoder_with_partial_header() {
        partial_decoding_test(4)
    }

    #[test]
    fn fill_decoder_with_partial_body() {
        partial_decoding_test(10)
    }

    fn partial_decoding_test(split_index: usize) {
        let encoder = Encoder::new(Version::maximum_supported_version());
        let mut decoder = Decoder::new(Version::maximum_supported_version());

        let expected_msg = messages::InputCommandMessage {
            value: Some(messages::Value {
                content: Bytes::from_static("input".as_bytes()),
            }),
            ..messages::InputCommandMessage::default()
        };
        let expected_msg_encoded = encoder.encode(&expected_msg);

        decoder.push(expected_msg_encoded.slice(0..split_index));
        assert!(decoder.consume_next().unwrap().is_none());

        decoder.push(expected_msg_encoded.slice(split_index..));

        let actual_msg = decoder.consume_next().unwrap().unwrap();
        assert_eq!(
            actual_msg.header().message_type(),
            MessageType::InputCommand
        );
        assert_eq!(
            actual_msg
                .decode_to::<messages::InputCommandMessage>(4)
                .unwrap(),
            expected_msg
        );

        assert!(decoder.consume_next().unwrap().is_none());
    }
}
