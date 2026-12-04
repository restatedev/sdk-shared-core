// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use bytes::Bytes;
use mlua::prelude::*;
use mlua::{Table, Value};
use restate_sdk_shared_core::service_protocol::{Decoder, MessageType, Version};

mod explicit_recovery;

/// Wireshark truncates tree item labels at ~240 chars, keep lines below that.
const MAX_LINE_LEN: usize = 200;
/// Indentation step of `{:#?}`.
const DEBUG_INDENT: usize = 4;
/// Every message starts with a 64 bit header.
pub(crate) const HEADER_LEN: usize = 8;

#[derive(Debug, thiserror::Error)]
#[error("unexpected lua value received")]
pub struct UnexpectedLuaValue;

macro_rules! set_table_values {
    ($message_table:expr, $($name:expr => $val:expr),* $(,)?) => {
            $($message_table.set($name, $val)?;)*
    };
}

fn lua_bytes(buf_lua: Value) -> LuaResult<Bytes> {
    match buf_lua {
        Value::String(s) => Ok(Bytes::from(s.as_bytes().to_vec())),
        _ => Err(LuaError::external(UnexpectedLuaValue)),
    }
}

fn decode_packages(lua: &Lua, buf_lua: Value) -> LuaResult<Table> {
    let result_messages = lua.create_table()?;

    // We should store it somewhere, but right now wireshark doesn't support conversations in lua api
    // so we just keep it simple and assume all messages are self contained within the same http data frame
    // https://ask.wireshark.org/question/11650/lua-wireshark-dissector-combine-data-from-2-udp-packets
    let mut dec = Decoder::new(Version::maximum_supported_version());

    dec.push(lua_bytes(buf_lua)?);

    let mut offset = 0;
    while let Some(message) = dec.consume_next().map_err(LuaError::external)? {
        let header = message.header();
        let message_table = lua.create_table()?;
        let debug = message.proto_debug();

        set_table_values!(message_table,
            "offset" => offset,
            "ty" => u16::from(header.message_type()),
            "ty_name" => format_message_type(header.message_type()),
            "len" => header.message_length(),
            "message_lines" => message_lines(lua, &debug)?,
            "message" => debug,
        );
        if let Some(requested_ack) = header.requested_ack() {
            set_table_values!(message_table, "requested_ack" => requested_ack);
        }

        offset += HEADER_LEN + header.message_length() as usize;
        result_messages.push(message_table)?;
    }

    Ok(result_messages)
}

/// Splits the `{:#?}` output into `{ depth, text }` lines, so the Lua script can render it as a
/// tree. Lines closing a struct/list are dropped, too long lines are split in chunks.
pub(crate) fn message_lines(lua: &Lua, debug: &str) -> LuaResult<Table> {
    let lines = lua.create_table()?;
    for line in debug.lines() {
        let text = line.trim_start();
        if matches!(text, "}" | "}," | "]" | "]," | ")" | "),") {
            continue;
        }
        let depth = (line.len() - text.len()) / DEBUG_INDENT;
        for chunk in chunks(text, MAX_LINE_LEN) {
            let line_table = lua.create_table()?;
            set_table_values!(line_table, "depth" => depth, "text" => chunk);
            lines.push(line_table)?;
        }
    }
    Ok(lines)
}

fn chunks(mut s: &str, max_len: usize) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if s.is_empty() {
            return None;
        }
        let mut end = s.len().min(max_len);
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        let (chunk, rest) = s.split_at(end);
        s = rest;
        Some(chunk)
    })
}

fn format_message_type(msg_type: MessageType) -> String {
    match msg_type {
        mt @ MessageType::CustomEntry(_) => format!("{mt:?}"),
        mt => format!("{:?}({:#06X})", mt, u16::from(mt)),
    }
}

#[mlua::lua_module]
fn restate_service_protocol_decoder(lua: &Lua) -> LuaResult<LuaTable> {
    let exports = lua.create_table()?;
    exports.set("decode_packages", lua.create_function(decode_packages)?)?;
    exports.set(
        "decode_explicit_recovery_packages",
        lua.create_function(|lua, buf_lua: Value| {
            explicit_recovery::decode_packages(lua, lua_bytes(buf_lua)?)
        })?,
    )?;
    Ok(exports)
}
