use super::*;

use crate::service_protocol::messages::{
    get_request_claims_ephemeral_notification_message, AwaitingOnMessage,
    ClearAllStateCommandMessage, EndMessage, Failure, FailureMetadata, Feature,
    GetRequestClaimsEphemeralCommandMessage, GetRequestClaimsEphemeralNotificationMessage,
};
use crate::vm::errors::codes;
use crate::vm::errors::{
    get_request_claims_with_closed_input, input_closed_while_waiting_ephemeral_notifications,
    missing_features,
};
use test_log::test;

#[test]
fn get_request_claims() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            // 32768 is unknown to this SDK: ignored
            features: vec![32768, Feature::RequestClaims.into()],
            ..start_message(1)
        })
        .input(input_entry_message(b"my-data"))
        .run_without_closing_input(|vm, encoder| {
            vm.sys_input().unwrap();

            let first = vm.ephemeral_get_request_claims().unwrap();
            assert_eq!(u32::from(first), 1);
            // Every call requests a fresh JWT
            let second = vm.ephemeral_get_request_claims().unwrap();
            assert_eq!(u32::from(second), 2);

            assert_that!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![])),
                ok(pat!(AwaitResponse::WaitingExternalProgress { .. }))
            );

            vm.notify_input(
                encoder.encode(&GetRequestClaimsEphemeralNotificationMessage {
                    ephemeral_completion_id: 2,
                    result: Some(
                        get_request_claims_ephemeral_notification_message::Result::Jwt(
                            "second.jwt.token".to_owned(),
                        ),
                    ),
                }),
            );
            assert_eq!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![]))
                    .unwrap(),
                AwaitResponse::EphemeralNotificationReady(second)
            );
            assert_eq!(
                vm.take_ephemeral_notification(second).unwrap(),
                Some(Value::Jwt("second.jwt.token".to_owned()))
            );
            // Can't take it twice
            assert_eq!(vm.take_ephemeral_notification(second).unwrap(), None);
            // The first one is still in flight
            assert_eq!(vm.take_ephemeral_notification(first).unwrap(), None);

            vm.notify_input(
                encoder.encode(&GetRequestClaimsEphemeralNotificationMessage {
                    ephemeral_completion_id: 1,
                    result: Some(
                        get_request_claims_ephemeral_notification_message::Result::Jwt(
                            "first.jwt.token".to_owned(),
                        ),
                    ),
                }),
            );
            assert_eq!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![]))
                    .unwrap(),
                AwaitResponse::EphemeralNotificationReady(first)
            );
            assert_eq!(
                vm.take_ephemeral_notification(first).unwrap(),
                Some(Value::Jwt("first.jwt.token".to_owned()))
            );

            vm.sys_write_output(
                NonEmptyValue::Success(Bytes::from_static(b"done")),
                PayloadOptions::default(),
            )
            .unwrap();
            vm.sys_end().unwrap();
        });

    assert_eq!(
        output
            .next_decoded::<GetRequestClaimsEphemeralCommandMessage>()
            .unwrap(),
        GetRequestClaimsEphemeralCommandMessage {
            ephemeral_completion_id: 1
        }
    );
    assert_eq!(
        output
            .next_decoded::<GetRequestClaimsEphemeralCommandMessage>()
            .unwrap(),
        GetRequestClaimsEphemeralCommandMessage {
            ephemeral_completion_id: 2
        }
    );
    // Awaiting on the cancel signal only: an empty future is not a valid one for Restate.
    output.next_decoded::<AwaitingOnMessage>().unwrap();
    // Nothing recorded in the journal
    assert_that!(
        output.next_decoded::<OutputCommandMessage>().unwrap(),
        is_output_with_success(b"done")
    );
    output.next_decoded::<EndMessage>().unwrap();
    assert_eq!(output.next(), None);
}

#[test]
fn get_request_claims_failure() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            features: vec![Feature::RequestClaims.into()],
            ..start_message(1)
        })
        .input(input_entry_message(b"my-data"))
        .run_without_closing_input(|vm, encoder| {
            vm.sys_input().unwrap();

            let id = vm.ephemeral_get_request_claims().unwrap();
            vm.notify_input(
                encoder.encode(&GetRequestClaimsEphemeralNotificationMessage {
                    ephemeral_completion_id: 1,
                    result: Some(
                        get_request_claims_ephemeral_notification_message::Result::Failure(
                            Failure {
                                code: 501,
                                message: "Request claims are not enabled".to_owned(),
                                metadata: vec![],
                            },
                        ),
                    ),
                }),
            );
            assert_eq!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![]))
                    .unwrap(),
                AwaitResponse::EphemeralNotificationReady(id)
            );
            assert_eq!(
                vm.take_ephemeral_notification(id).unwrap(),
                Some(Value::Failure(TerminalFailure {
                    code: 501,
                    message: "Request claims are not enabled".to_owned(),
                    metadata: vec![],
                }))
            );
        });

    output
        .next_decoded::<GetRequestClaimsEphemeralCommandMessage>()
        .unwrap();
    assert_eq!(output.next(), None);
}

#[test]
fn get_request_claims_during_replay() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            known_entries: 2,
            features: vec![Feature::RequestClaims.into()],
            ..start_message(2)
        })
        .input(input_entry_message(b"my-data"))
        .input(ClearAllStateCommandMessage::default())
        .run_without_closing_input(|vm, encoder| {
            vm.sys_input().unwrap();
            assert!(vm.state().is_replaying());

            // Allowed while replaying, unlike ephemeral state get
            let id = vm.ephemeral_get_request_claims().unwrap();
            assert_eq!(u32::from(id), 1);

            // Waiting for the notification is not a journal mismatch
            assert_eq!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![]))
                    .unwrap(),
                AwaitResponse::WaitingExternalProgress {
                    waiting_input: true,
                    waiting_run_proposal: false
                }
            );
            vm.notify_input(
                encoder.encode(&GetRequestClaimsEphemeralNotificationMessage {
                    ephemeral_completion_id: 1,
                    result: Some(
                        get_request_claims_ephemeral_notification_message::Result::Jwt(
                            "replay.jwt.token".to_owned(),
                        ),
                    ),
                }),
            );
            assert_eq!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![]))
                    .unwrap(),
                AwaitResponse::EphemeralNotificationReady(id)
            );
            assert_eq!(
                vm.take_ephemeral_notification(id).unwrap(),
                Some(Value::Jwt("replay.jwt.token".to_owned()))
            );

            // Send another request while still replaying, and complete it after the transition to processing
            let in_flight = vm.ephemeral_get_request_claims().unwrap();
            assert_eq!(u32::from(in_flight), 2);

            vm.sys_state_clear_all(None).unwrap();
            assert!(vm.state().is_processing());

            // Ids continue across the replaying -> processing transition
            let processing = vm.ephemeral_get_request_claims().unwrap();
            assert_eq!(u32::from(processing), 3);

            vm.notify_input(
                encoder.encode(&GetRequestClaimsEphemeralNotificationMessage {
                    ephemeral_completion_id: 2,
                    result: Some(
                        get_request_claims_ephemeral_notification_message::Result::Jwt(
                            "in-flight.jwt.token".to_owned(),
                        ),
                    ),
                }),
            );
            assert_eq!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![]))
                    .unwrap(),
                AwaitResponse::EphemeralNotificationReady(in_flight)
            );
            assert_eq!(
                vm.take_ephemeral_notification(in_flight).unwrap(),
                Some(Value::Jwt("in-flight.jwt.token".to_owned()))
            );
        });

    for expected_id in 1..=3 {
        assert_eq!(
            output
                .next_decoded::<GetRequestClaimsEphemeralCommandMessage>()
                .unwrap(),
            GetRequestClaimsEphemeralCommandMessage {
                ephemeral_completion_id: expected_id
            }
        );
    }
    assert_eq!(output.next(), None);
}

#[test]
fn get_request_claims_with_input_already_closed() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            features: vec![Feature::RequestClaims.into()],
            ..start_message(1)
        })
        .input(input_entry_message(b"my-data"))
        .run(|vm| {
            vm.sys_input().unwrap();
            assert_that!(
                vm.ephemeral_get_request_claims(),
                err(eq_error(get_request_claims_with_closed_input()))
            );
        });

    assert_that!(
        output.next_decoded::<ErrorMessage>().unwrap(),
        error_message_as_error(get_request_claims_with_closed_input())
    );
    assert_eq!(output.next(), None);
}

#[test]
fn input_closed_while_in_flight_during_replay_errors() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            known_entries: 2,
            features: vec![Feature::RequestClaims.into()],
            ..start_message(2)
        })
        .input(input_entry_message(b"my-data"))
        .input(ClearAllStateCommandMessage::default())
        .run_without_closing_input(|vm, _| {
            vm.sys_input().unwrap();
            vm.ephemeral_get_request_claims().unwrap();

            vm.notify_input_closed();
            assert_that!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![])),
                err(eq_error(
                    input_closed_while_waiting_ephemeral_notifications()
                ))
            );
        });

    output
        .next_decoded::<GetRequestClaimsEphemeralCommandMessage>()
        .unwrap();
    assert_that!(
        output.next_decoded::<ErrorMessage>().unwrap(),
        error_message_as_error(input_closed_while_waiting_ephemeral_notifications())
    );
    assert_eq!(output.next(), None);
}

#[test]
fn input_closed_while_in_flight_during_processing_errors() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            features: vec![Feature::RequestClaims.into()],
            ..start_message(1)
        })
        .input(input_entry_message(b"my-data"))
        .run_without_closing_input(|vm, _| {
            vm.sys_input().unwrap();
            vm.ephemeral_get_request_claims().unwrap();

            vm.notify_input_closed();
            assert_that!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![])),
                err(eq_error(
                    input_closed_while_waiting_ephemeral_notifications()
                ))
            );
        });

    output
        .next_decoded::<GetRequestClaimsEphemeralCommandMessage>()
        .unwrap();
    assert_that!(
        output.next_decoded::<ErrorMessage>().unwrap(),
        error_message_as_error(input_closed_while_waiting_ephemeral_notifications())
    );
    assert_eq!(output.next(), None);
}

#[test]
fn notification_without_result() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            features: vec![Feature::RequestClaims.into()],
            ..start_message(1)
        })
        .input(input_entry_message(b"my-data"))
        .run_without_closing_input(|vm, encoder| {
            vm.sys_input().unwrap();
            vm.ephemeral_get_request_claims().unwrap();

            vm.notify_input(
                encoder.encode(&GetRequestClaimsEphemeralNotificationMessage {
                    ephemeral_completion_id: 1,
                    result: None,
                }),
            );
            assert_that!(
                vm.do_await(UnresolvedFuture::FirstCompleted(vec![])),
                err(has_error_code(codes::PROTOCOL_VIOLATION))
            );
        });

    output
        .next_decoded::<GetRequestClaimsEphemeralCommandMessage>()
        .unwrap();
    assert_that!(
        output.next_decoded::<ErrorMessage>().unwrap(),
        pat!(ErrorMessage {
            code: eq(codes::PROTOCOL_VIOLATION.code() as u32),
        })
    );
    assert_eq!(output.next(), None);
}

#[test]
fn feature_not_supported() {
    let mut output = VMTestCase::new()
        .input(StartMessage {
            // Only features unknown to this SDK
            features: vec![32768],
            ..start_message(1)
        })
        .input(input_entry_message(b"my-data"))
        .run_without_closing_input(|vm, _| {
            vm.sys_input().unwrap();
            assert_that!(
                vm.ephemeral_get_request_claims(),
                err(eq_error(missing_features(&[Feature::RequestClaims])))
            );
        });

    // The command is not sent, and the attempt fails
    assert_eq!(
        output.next_decoded::<ErrorMessage>().unwrap(),
        ErrorMessage {
            code: codes::UNSUPPORTED_FEATURE.code() as u32,
            message: "The handler needs features this attempt does not support: 1".to_owned(),
            metadata: vec![FailureMetadata {
                key: "restate.missing_features".to_owned(),
                value: "1".to_owned(),
            }],
            ..ErrorMessage::default()
        }
    );
    assert_eq!(output.next(), None);
}
