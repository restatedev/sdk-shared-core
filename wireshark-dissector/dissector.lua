-- Copyright (c) 2023 -  Restate Software, Inc., Restate GmbH.
-- All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

-- Wireshark doesn't look for native Lua modules in its plugin folders:
-- also look for the decoder library next to this script.
local script_dir = debug.getinfo(1, "S").source:match("^@(.*[/\\])")
if script_dir ~= nil then
    package.cpath = script_dir .. "?.so;" .. script_dir .. "?.dll;" .. package.cpath
end

-- Require the decoder library
local decoder = require "restate_service_protocol_decoder"

-- Declare our protocol
local p_service_protocol = Proto("restate_service_protocol", "Restate Service Endpoint Protocol");

-- Define the fields
local f_ty = ProtoField.uint16("restate_service_protocol.message_type", "Message Type", base.HEX)
local f_requested_ack = ProtoField.bool("restate_service_protocol.requested_ack", "REQUESTED_ACK", base.NONE, {
    "Requested ack",
    "Ack not requested"
})
local f_len = ProtoField.uint32("restate_service_protocol.length", "Length", base.DEC)
local f_message = ProtoField.string("restate_service_protocol.message", "Message", base.UNICODE)

p_service_protocol.fields = {
    f_ty,
    f_requested_ack,
    f_len,
    f_message,
}

-- Wireshark truncates item labels (~240 chars), so instead of a single label with the whole message,
-- the pretty printed message is rendered as a tree, one item per line, nested by indentation.
-- The f_message field still holds the full message, so it can be used in filters.
local function add_message_tree(message_item, range, lines)
    local parents = { [0] = message_item }
    for _, line in ipairs(lines) do
        local parent = nil
        local depth = line.depth
        while parent == nil and depth >= 0 do
            parent = parents[depth]
            depth = depth - 1
        end
        local item = parent:add(range, line.text)
        -- Children of this line are one level deeper, forget the deeper parents of the previous lines
        parents[line.depth + 1] = item
        local d = line.depth + 2
        while parents[d] ~= nil do
            parents[d] = nil
            d = d + 1
        end
    end
end

-- create a function to dissect it
function p_service_protocol.dissector(buf, pkt, tree)
    --- Invoke rust code to decode frames
    local decode_result = decoder.decode_packages(buf():raw())

    --- One subtree per message
    for _, msg in ipairs(decode_result) do
        local msg_range = buf(msg.offset, 8 + msg.len)
        local subtree = tree:add(p_service_protocol, msg_range, "Restate Service Protocol: " .. msg.ty_name)

        -- Headers
        subtree:add(f_ty, buf(msg.offset, 2), msg.ty, "Message type: " .. msg.ty_name)
        if msg.requested_ack ~= nil then
            subtree:add(f_requested_ack, buf(msg.offset + 2, 2), msg.requested_ack)
        end
        subtree:add(f_len, buf(msg.offset + 4, 4), msg.len)

        -- Message debug view
        local message_item = subtree:add(f_message, msg_range, msg.message, "Message")
        add_message_tree(message_item, msg_range, msg.message_lines)
    end
end

-- Retrieve the media type table (inspired to gRPC dissector code)
-- https://github.com/wireshark/wireshark/blob/master/epan/dissectors/packet-grpc.c
local media_types = DissectorTable.get("media_type")
local streaming_media_types = DissectorTable.get("streaming_content_type")

for v = 1, 8 do
    local content_type = "application/vnd.restate.invocation.v" .. v
    media_types:add(content_type, p_service_protocol)
    streaming_media_types:add(content_type, p_service_protocol)
end

-- Explicit recovery protocol (session objects): a protocol family of its own,
-- with its own message types, so it gets its own Wireshark protocol and fields.
local p_explicit_recovery = Proto("restate_explicit_recovery", "Restate Explicit Recovery Protocol");

local er = "restate_explicit_recovery."
local er_fields = {
    ty = ProtoField.uint16(er .. "message_type", "Message Type", base.HEX),
    len = ProtoField.uint32(er .. "length", "Length", base.DEC),
    direction = ProtoField.string(er .. "direction", "Direction"),
    message = ProtoField.string(er .. "message", "Message", base.UNICODE),
    error = ProtoField.string(er .. "decode_error", "Decode error"),
    result_id = ProtoField.uint32(er .. "result_id", "Result id", base.DEC),
    action_name = ProtoField.string(er .. "action_name", "Action name"),
    start_debug_id = ProtoField.string(er .. "start.debug_id", "Invocation id"),
    start_attempt = ProtoField.uint32(er .. "start.attempt", "Attempt", base.DEC),
    start_next_result_id = ProtoField.uint32(er .. "start.next_result_id", "Next result id", base.DEC),
    start_cancelled = ProtoField.bool(er .. "start.cancelled", "Cancelled"),
    start_state_entries = ProtoField.uint32(er .. "start.state_entries", "State entries", base.DEC),
    shutdown_processed_notifications = ProtoField.uint32(er .. "shutdown.processed_notifications", "Processed notifications", base.DEC),
    error_code = ProtoField.uint32(er .. "error.code", "Error code", base.DEC),
    error_message = ProtoField.string(er .. "error.message", "Error message"),
    error_related_result_id = ProtoField.uint32(er .. "error.related_result_id", "Related result id", base.DEC),
    call_target = ProtoField.string(er .. "call.target", "Call target"),
    call_invocation_id_result_id = ProtoField.uint32(er .. "call.invocation_id_result_id", "Invocation id result id", base.DEC),
    signal = ProtoField.string(er .. "signal", "Signal"),
}
-- Order of the optional fields in the tree; the keys match the Rust decoder's.
local er_optional = {
    "result_id", "action_name",
    "start_debug_id", "start_attempt", "start_next_result_id", "start_cancelled", "start_state_entries",
    "shutdown_processed_notifications",
    "error_code", "error_message", "error_related_result_id",
    "call_target", "call_invocation_id_result_id",
    "signal",
}

local er_field_list = {}
for _, f in pairs(er_fields) do
    table.insert(er_field_list, f)
end
p_explicit_recovery.fields = er_field_list

function p_explicit_recovery.dissector(buf, pkt, tree)
    local decode_result = decoder.decode_explicit_recovery_packages(buf():raw())
    if #decode_result == 0 then
        return
    end

    pkt.cols.protocol:set("RESTATE-ER")
    local names = {}

    for _, msg in ipairs(decode_result) do
        -- The frame of this message, clamped to what's in the buffer.
        local frame_len = math.min(8 + msg.len, buf:len() - msg.offset)
        local frame = buf(msg.offset, frame_len)
        local subtree = tree:add(p_explicit_recovery, frame, "Restate Explicit Recovery: " .. msg.ty_name)
        table.insert(names, msg.ty_name:match("^[^(]+"))

        subtree:add(er_fields.ty, buf(msg.offset, 2), msg.ty, "Message type: " .. msg.ty_name)
        subtree:add(er_fields.len, buf(msg.offset + 4, 4), msg.len)
        if msg.direction ~= nil then
            subtree:add(er_fields.direction, msg.direction)
        end

        if msg.error ~= nil then
            subtree:add(er_fields.error, frame, msg.error):add_expert_info(PI_MALFORMED, PI_ERROR, msg.error)
        end

        for _, key in ipairs(er_optional) do
            if msg[key] ~= nil then
                subtree:add(er_fields[key], msg[key])
            end
        end

        -- Message debug view, as a tree like the durable execution protocol's.
        if msg.message ~= nil then
            local body = frame
            if frame_len > 8 then
                body = buf(msg.offset + 8, frame_len - 8)
            end
            local message_item = subtree:add(er_fields.message, body, msg.message, "Message")
            add_message_tree(message_item, body, msg.message_lines)
        end
    end

    pkt.cols.info:append(" [" .. table.concat(names, ", ") .. "]")
end

local er_content_type = "application/vnd.restate.invocation.explicitrecovery.v1"
media_types:add(er_content_type, p_explicit_recovery)
streaming_media_types:add(er_content_type, p_explicit_recovery)
