// Copyright (c) 2023 -  Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod encoding;
pub mod explicit_recovery;
pub(crate) mod header;
pub mod messages;
mod version;

pub use encoding::{Decoder, DecodingError, Encoder, RawMessage};
pub use header::{MessageFlags, MessageHeader, MessageType};
pub use version::ContentTypeError;
pub use version::Version;

pub type NotificationId = messages::notification_template::Id;
pub type NotificationResult = messages::notification_template::Result;
pub type CompletionId = u32;

#[derive(Debug)]
pub struct Notification {
    pub id: NotificationId,
    pub result: NotificationResult,
}

impl NotificationResult {
    // A notification is considered failure only if it's failure variant
    pub fn is_failure(&self) -> bool {
        matches!(self, NotificationResult::Failure(_))
    }
}

pub(crate) const CANCEL_SIGNAL_ID: u32 = 1;
