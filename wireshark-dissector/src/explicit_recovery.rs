// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Decoding of the explicit recovery protocol
//! (`application/vnd.restate.invocation.explicitrecovery.v1`).
//!
//! Unlike the durable execution protocol's, this decoder walks the frames itself rather than going
//! through the shared [`Decoder`](restate_sdk_shared_core::service_protocol::Decoder), so a bad
//! frame becomes an entry with an `error` instead of failing the whole packet.

use bytes::{Buf, Bytes};
use mlua::prelude::*;
use mlua::Table;
use pastey::paste;
use prost::Message as _;
use restate_sdk_shared_core::service_protocol::explicit_recovery::messages;
use restate_sdk_shared_core::service_protocol::explicit_recovery::MessageType;

use crate::{message_lines, HEADER_LEN};

// A decoded message of the family, one variant per message type.
macro_rules! gen_message_enum {
    ($($ty:ident,)*) => {
        paste! {
            enum Message {
                $($ty(messages::[<$ty Message>]),)*
            }

            impl Message {
                fn decode(ty: MessageType, body: Bytes) -> Result<Self, prost::DecodeError> {
                    match ty {
                        $(MessageType::$ty => messages::[<$ty Message>]::decode(body).map(Message::$ty),)*
                    }
                }

                fn pretty_debug(&self) -> String {
                    match self {
                        $(Message::$ty(m) => format!("{m:#?}"),)*
                    }
                }
            }
        }
    };
}

gen_message_enum!(
    Start,
    Shutdown,
    Error,
    End,
    Heartbeat,
    GetStateAction,
    GetStateKeysAction,
    SetStateAction,
    ClearStateAction,
    ClearAllStateAction,
    CallAction,
    AttachInvocationAction,
    CancelInvocationAction,
    ReadSignalAction,
    SendSignalAction,
    FlushAction,
    AtomicGroupAction,
    SpanStartAction,
    SpanEndAction,
    ResultNotification,
    SignalNotification,
);

pub(crate) fn decode_packages(lua: &Lua, buf: Bytes) -> LuaResult<Table> {
    let result_messages = lua.create_table()?;

    // As for the durable execution protocol, Wireshark's Lua API has no conversations, so we
    // assume every message starts and ends within the same HTTP data frame.
    let mut offset = 0;
    while buf.len() - offset >= HEADER_LEN {
        let message_table = lua.create_table()?;
        message_table.set("offset", offset)?;

        let raw_header = (&buf[offset..offset + HEADER_LEN]).get_u64();
        let raw_ty = (raw_header >> 48) as u16;
        let len = raw_header as u32 as usize;
        message_table.set("ty", raw_ty)?;
        message_table.set("len", len)?;

        let ty = match MessageType::try_from(raw_ty) {
            Ok(ty) => ty,
            Err(err) => {
                // Without a valid header we can't trust the length either.
                message_table.set("ty_name", format!("Unknown({raw_ty:#06X})"))?;
                message_table.set("error", err.to_string())?;
                result_messages.push(message_table)?;
                break;
            }
        };
        message_table.set("ty_name", format_message_type(ty))?;
        message_table.set("direction", direction(ty))?;

        let body_start = offset + HEADER_LEN;
        if buf.len() - body_start < len {
            message_table.set(
                "error",
                format!(
                    "truncated: {} of {len} bytes in this data frame",
                    buf.len() - body_start
                ),
            )?;
            result_messages.push(message_table)?;
            break;
        }

        match Message::decode(ty, buf.slice(body_start..body_start + len)) {
            Ok(message) => {
                let debug = message.pretty_debug();
                message_table.set("message_lines", message_lines(lua, &debug)?)?;
                message_table.set("message", debug)?;
                set_message_fields(&message_table, &message)?;
            }
            Err(err) => message_table.set("error", err.to_string())?,
        }

        result_messages.push(message_table)?;
        offset = body_start + len;
    }

    Ok(result_messages)
}

fn format_message_type(ty: MessageType) -> String {
    format!("{:?}({:#06X})", ty, u16::from(ty))
}

fn direction(ty: MessageType) -> &'static str {
    match ty {
        MessageType::Start | MessageType::ResultNotification | MessageType::SignalNotification => {
            "Runtime -> SDK"
        }
        _ => "SDK -> Runtime",
    }
}

/// The fields worth filtering on, as flat entries of the table.
fn set_message_fields(t: &Table, message: &Message) -> LuaResult<()> {
    // Every action has a name, and all but the spans a result id, at the same field numbers.
    let action = match message {
        Message::GetStateAction(m) => Some((m.result_id, &m.name)),
        Message::GetStateKeysAction(m) => Some((m.result_id, &m.name)),
        Message::SetStateAction(m) => Some((m.result_id, &m.name)),
        Message::ClearStateAction(m) => Some((m.result_id, &m.name)),
        Message::ClearAllStateAction(m) => Some((m.result_id, &m.name)),
        Message::CallAction(m) => Some((m.result_id, &m.name)),
        Message::AttachInvocationAction(m) => Some((m.result_id, &m.name)),
        Message::CancelInvocationAction(m) => Some((m.result_id, &m.name)),
        Message::ReadSignalAction(m) => Some((m.result_id, &m.name)),
        Message::SendSignalAction(m) => Some((m.result_id, &m.name)),
        Message::FlushAction(m) => Some((m.result_id, &m.name)),
        Message::AtomicGroupAction(m) => Some((m.result_id, &m.name)),
        Message::SpanStartAction(m) => Some((0, &m.name)),
        Message::SpanEndAction(m) => Some((0, &m.name)),
        _ => None,
    };
    if let Some((result_id, name)) = action {
        if result_id != 0 {
            t.set("result_id", result_id)?;
        }
        if !name.is_empty() {
            t.set("action_name", name.as_str())?;
        }
    }

    match message {
        Message::Start(m) => {
            t.set("start_debug_id", m.debug_id.as_str())?;
            t.set("start_attempt", m.attempt)?;
            t.set("start_next_result_id", m.next_result_id)?;
            t.set("start_cancelled", m.cancelled)?;
            t.set("start_state_entries", m.state_map.len())?;
        }
        Message::Shutdown(m) => {
            t.set(
                "shutdown_processed_notifications",
                m.processed_notifications,
            )?;
        }
        Message::Error(m) => {
            t.set("error_code", m.code)?;
            t.set("error_message", m.message.as_str())?;
            if let Some(related_result_id) = m.related_result_id {
                t.set("error_related_result_id", related_result_id)?;
            }
        }
        Message::CallAction(m) => {
            t.set(
                "call_target",
                if m.key.is_empty() {
                    format!("{}/{}", m.service_name, m.handler_name)
                } else {
                    format!("{}/{}/{}", m.service_name, m.key, m.handler_name)
                },
            )?;
            t.set("call_invocation_id_result_id", m.invocation_id_result_id)?;
        }
        Message::ResultNotification(m) => {
            t.set("result_id", m.result_id)?;
        }
        Message::SignalNotification(m) => {
            t.set(
                "signal",
                messages::BuiltInSignal::try_from(m.signal_id)
                    .map(|s| s.as_str_name().to_owned())
                    .unwrap_or_else(|_| m.signal_id.to_string()),
            )?;
        }
        _ => {}
    }

    Ok(())
}
