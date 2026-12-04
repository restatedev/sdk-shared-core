//! The explicit recovery protocol family: its versions, its message type registry and its
//! messages. The framing (header, decoder) is shared with the durable execution protocol.
//!
//! Public only with the internal `_protocol` feature, for tools such as the Wireshark dissector.

mod header;
pub mod messages;
mod version;

pub use header::MessageType;
pub use version::ProtocolVersion;

/// The decoder of the family's messages.
pub type Decoder = super::Decoder<MessageType>;
pub type RawMessage = super::RawMessage<MessageType>;
#[allow(dead_code)]
pub type MessageHeader = super::MessageHeader<MessageType>;
