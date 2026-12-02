# Service Protocol Wireshark Dissector

A Wireshark dissector for the Restate Service Protocol (`application/vnd.restate.invocation.v*` HTTP bodies).

It is made of two pieces:

* `restate_service_protocol_decoder`: a native Lua module, built from this crate, that decodes the protocol messages using `restate-sdk-shared-core`.
* `dissector.lua`: the Wireshark Lua plugin, which registers the protocol and renders the decoded messages.

## Setup

1. Install Wireshark (with Lua support, which is the default in most distributions).
   * (Optional, but suggested) Make sure you can capture as non-root user. In most Linux distros this only requires adding your user to the `wireshark` group. See https://wiki.wireshark.org/CaptureSetup/CapturePrivileges.
2. Check which Lua version your Wireshark uses: it's printed in Help > About Wireshark (or `tshark --version`, look for `Lua x.y`). On Linux you can also run `ldd $(which tshark) | grep lua`.
   The module must be built for the same Lua version: if it's not 5.5, change the `lua55` feature of `mlua` in [`Cargo.toml`](Cargo.toml) accordingly (`lua54`, `lua53`, ...).
3. Build the module, from the repository root:
   ```shell
   cargo build -p service-protocol-wireshark-dissector --release
   ```
4. Find your Personal Lua Plugins folder: Help > About Wireshark > Folders > Personal Lua Plugins, or `tshark -G folders`. It's usually `~/.local/lib/wireshark/plugins` (Linux, macOS). Create it if it doesn't exist.
5. Copy both the script and the module in that folder, renaming the module to `restate_service_protocol_decoder.so`:
   ```shell
   PLUGINS_DIR=~/.local/lib/wireshark/plugins
   mkdir -p "$PLUGINS_DIR"
   cp wireshark-dissector/dissector.lua "$PLUGINS_DIR/"
   # Linux
   cp target/release/libservice_protocol_wireshark_dissector.so "$PLUGINS_DIR/restate_service_protocol_decoder.so"
   # macOS
   cp target/release/libservice_protocol_wireshark_dissector.dylib "$PLUGINS_DIR/restate_service_protocol_decoder.so"
   ```
   `dissector.lua` looks for the module next to itself. Alternatively, you can put the module in any folder of Lua's `package.cpath`.
6. Restart Wireshark (or Analyze > Reload Lua Plugins). Check that `dissector.lua` is listed in Help > About Wireshark > Plugins (or `tshark -G plugins`), and that `restate_service_protocol` is enabled in Analyze > Enabled Protocols.
   From the command line, `tshark -G protocols | grep restate` should print the protocol, and no Lua error should be printed.

After rebuilding, copy the module again and restart Wireshark.

## Usage

Messages show up under "Restate Service Protocol" in the packet details, one subtree per message, with its header (type, `REQUESTED_ACK` flag, length) and body.

The body is shown as a tree, one item per line of its pretty printed debug representation, because Wireshark truncates long item labels. The full body is still in the `restate_service_protocol.message` field, so it can be used in filters. Fields you can filter on:

* `restate_service_protocol.message_type`, e.g. `restate_service_protocol.message_type == 0x0403`
* `restate_service_protocol.requested_ack`
* `restate_service_protocol.length`
* `restate_service_protocol.message`, e.g. `restate_service_protocol.message contains "my-key"`

## Limitations

Messages are decoded per HTTP data frame: Wireshark's Lua API doesn't let us keep state across frames, so a message split across several frames is not shown.
