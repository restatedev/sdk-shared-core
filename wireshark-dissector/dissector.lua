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
