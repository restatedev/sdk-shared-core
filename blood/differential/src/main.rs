//! Writes the corpus of `tests/differential_tests.blood`: random attempts of random handlers, with
//! what the Rust VM answered to every call and every byte it wrote.
//!
//!     cargo run --release -- <seed> <scripts> > ../tests/differential.corpus
//!
//! Each script is one attempt. The next one often replays its journal, sometimes with the handler
//! changed, so that journal mismatches show too. Where the Rust VM iterates a `HashMap`, its choice
//! is random: the generator never gives it more than one thing to choose from.

use bytes::Bytes;
use prost::Message;
use restate_sdk_shared_core::service_protocol::{messages as pb, MessageType};
use restate_sdk_shared_core::*;
use std::collections::BTreeSet;
use std::fmt::Write;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::Duration;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        ((self.next() >> 11) % n as u64) as usize
    }
    fn percent(&mut self, p: usize) -> bool {
        self.below(100) < p
    }
    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

/// An operation, as the words of its line in the corpus.
type Op = Vec<String>;

fn op(words: &[&str]) -> Op {
    words.iter().map(|w| w.to_string()).collect()
}

fn hex(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "-".into();
    }
    bytes.iter().fold(String::new(), |mut s, b| {
        write!(s, "{b:02x}").unwrap();
        s
    })
}

fn unhex(s: &str) -> Vec<u8> {
    if s == "-" {
        return vec![];
    }
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}

fn opt(s: &str) -> Option<String> {
    match s {
        "-" => None,
        "''" => Some(String::new()),
        s => Some(s.to_string()),
    }
}

fn name(s: &str) -> Option<String> {
    opt(s)
}

fn failure(parts: &str) -> TerminalFailure {
    let p: Vec<&str> = parts.split(':').collect();
    TerminalFailure {
        code: p[0].parse().unwrap(),
        message: p[1].to_string(),
        metadata: if p.len() > 2 {
            vec![(p[2].to_string(), p[3].to_string())]
        } else {
            vec![]
        },
    }
}

/// `s:<hex>` or `f:<code>:<message>[:<key>:<value>]`
fn value(s: &str) -> NonEmptyValue {
    match s.split_once(':').unwrap() {
        ("s", v) => NonEmptyValue::Success(unhex(v).into()),
        (_, f) => NonEmptyValue::Failure(failure(f)),
    }
}

fn payload_options(s: &str) -> PayloadOptions {
    if s == "1" {
        PayloadOptions::unstable_serialization()
    } else {
        PayloadOptions::default()
    }
}

/// `17`, or a letter for the combinator and the children in parentheses.
fn future(s: &[u8], at: &mut usize) -> UnresolvedFuture {
    if s[*at].is_ascii_digit() {
        let mut n = 0;
        while *at < s.len() && s[*at].is_ascii_digit() {
            n = n * 10 + (s[*at] - b'0') as u32;
            *at += 1;
        }
        return UnresolvedFuture::Single(n.into());
    }
    let kind = s[*at];
    *at += 2;
    let mut children = vec![];
    while s[*at] != b')' {
        children.push(future(s, at));
        if s[*at] == b',' {
            *at += 1;
        }
    }
    *at += 1;
    match kind {
        b'F' => UnresolvedFuture::FirstCompleted(children),
        b'A' => UnresolvedFuture::AllCompleted(children),
        b'S' => UnresolvedFuture::FirstSucceededOrAllFailed(children),
        b'R' => UnresolvedFuture::AllSucceededOrFirstFailed(children),
        _ => UnresolvedFuture::Unknown(children),
    }
}

fn target(w: &[String]) -> Target {
    Target {
        service: w[0].clone(),
        handler: w[1].clone(),
        key: opt(&w[2]),
        idempotency_key: opt(&w[3]),
        scope: opt(&w[4]),
        limit_key: opt(&w[5]),
        affinity: match w[6].as_str() {
            "0" => DeploymentAffinity::None,
            "1" => DeploymentAffinity::Preferred,
            _ => DeploymentAffinity::Required,
        },
        headers: opt(&w[7])
            .map(|h| {
                vec![Header {
                    key: h.into(),
                    value: "v".into(),
                }]
            })
            .unwrap_or_default(),
    }
}

/// `i:<id>`, `w:<name>:<key>:<scope>` or `r:<service>:<key>:<handler>:<idempotency key>:<scope>`
fn attach(s: &str) -> AttachInvocationTarget {
    let p: Vec<&str> = s.split(':').collect();
    match p[0] {
        "i" => AttachInvocationTarget::InvocationId(p[1].into()),
        "w" => AttachInvocationTarget::WorkflowId {
            name: p[1].into(),
            key: p[2].into(),
            scope: opt(p[3]),
        },
        _ => AttachInvocationTarget::IdempotencyId {
            service_name: p[1].into(),
            service_key: opt(p[2]),
            handler_name: p[3].into(),
            idempotency_key: p[4].into(),
            scope: opt(p[5]),
        },
    }
}

fn millis(s: &str) -> Option<Duration> {
    opt(s).map(|ms| Duration::from_millis(ms.parse().unwrap()))
}

/// `inf`, `none`, `fix:<interval>:<attempts>:<duration>:<pause>` or
/// `exp:<initial>:<factor>:<max interval>:<attempts>:<duration>:<pause>`
fn policy(s: &str) -> RetryPolicy {
    let p: Vec<&str> = s.split(':').collect();
    let on_max = |s: &str| {
        if s == "1" {
            OnMaxAttempts::Pause
        } else {
            OnMaxAttempts::FailAsTerminal
        }
    };
    let count = |s: &str| opt(s).map(|n| n.parse().unwrap());
    match p[0] {
        "inf" => RetryPolicy::Infinite,
        "none" => RetryPolicy::None,
        "fix" => RetryPolicy::FixedDelay {
            interval: millis(p[1]),
            max_attempts: count(p[2]),
            max_duration: millis(p[3]),
            on_max_attempts: on_max(p[4]),
        },
        _ => RetryPolicy::Exponential {
            initial_interval: millis(p[1]).unwrap(),
            factor: p[2].parse::<u32>().unwrap() as f32 / 4.0,
            max_interval: millis(p[3]),
            max_attempts: count(p[4]),
            max_duration: millis(p[5]),
            on_max_attempts: on_max(p[6]),
        },
    }
}

fn show_error(e: &Error) -> String {
    format!("E{} {}", e.code(), e.message().replace('\n', "\\n"))
}

fn show_value(v: Option<Value>) -> String {
    match v {
        None => "none".into(),
        Some(Value::Void) => "void".into(),
        Some(Value::Success(b)) => format!("s:{}", hex(&b)),
        Some(Value::Failure(f)) => {
            let mut s = format!("f:{}:{}", f.code, f.message);
            for (k, v) in f.metadata {
                write!(s, ":{k}:{v}").unwrap();
            }
            s
        }
        Some(Value::StateKeys(k)) => format!("keys:{}", k.join(",")),
        Some(Value::InvocationId(i)) => format!("id:{i}"),
    }
}

fn answer<T>(r: Result<T, Error>, show: impl FnOnce(T) -> String) -> String {
    match r {
        Ok(v) => show(v),
        Err(e) => show_error(&e),
    }
}

fn unit(r: Result<(), Error>) -> String {
    answer(r, |_| "ok".into())
}

fn handle(r: Result<NotificationHandle, Error>) -> String {
    answer(r, |h| format!("h{}", u32::from(h)))
}

fn h(s: &str) -> NotificationHandle {
    s.parse::<u32>().unwrap().into()
}

fn bit(b: bool) -> char {
    if b {
        't'
    } else {
        'f'
    }
}

fn new_vm(w: &Op) -> CoreVM {
    let n = |i: usize| w[i].parse::<usize>().unwrap();
    CoreVM::new(
        vec![(
            "content-type".to_string(),
            format!("application/vnd.restate.invocation.v{}", w[1]),
        )],
        VMOptions {
            implicit_cancellation: match n(2) {
                0 => ImplicitCancellationOption::Disabled,
                k => ImplicitCancellationOption::Enabled {
                    cancel_children_calls: k & 1 != 0,
                    cancel_children_one_way_calls: k & 2 != 0,
                },
            },
            non_determinism_checks: if n(3) == 1 {
                NonDeterministicChecksOption::Enabled
            } else {
                NonDeterministicChecksOption::PayloadChecksDisabled
            },
            awaiting_on_policy: match n(4) {
                0 => AwaitingOnPolicy::SendAlways,
                1 => AwaitingOnPolicy::DontSendWhenExecutingRun,
                _ => AwaitingOnPolicy::DontSend,
            },
            journal_mismatch_retry_behavior: match n(5) {
                0 => JournalMismatchRetryBehavior::Pause,
                1 => JournalMismatchRetryBehavior::FailTerminally,
                _ => JournalMismatchRetryBehavior::FollowRetryPolicy,
            },
            signal_delivery: if n(6) == 0 {
                SignalDelivery::Queued
            } else {
                SignalDelivery::Overwrite
            },
        },
    )
    .unwrap()
}

fn apply(vm: &mut CoreVM, w: &Op) -> String {
    match w[0].as_str() {
        "in" => bit(vm.notify_input(unhex(&w[1]).into())).to_string(),
        "close" => {
            vm.notify_input_closed();
            "ok".into()
        }
        "ready" => answer(vm.is_ready_to_execute(), |b| bit(b).to_string()),
        "state" => format!("{:?} {}", vm.state(), vm.last_command_index()),
        "input" => answer(vm.sys_input(), |i| {
            let headers: Vec<String> = i
                .headers
                .iter()
                .map(|h| format!("{}={}", h.key, h.value))
                .collect();
            format!(
                "{} {} [{}] [{}] {} {:?} {:?} {:?}",
                i.invocation_id,
                i.random_seed,
                i.key,
                headers.join(","),
                hex(&i.input),
                i.scope,
                i.limit_key,
                i.idempotency_key
            )
        }),
        "get" => handle(vm.sys_state_get(w[1].clone(), name(&w[2]), payload_options(&w[3]))),
        "keys" => handle(vm.sys_state_get_keys(name(&w[1]))),
        "set" => unit(vm.sys_state_set(
            w[1].clone(),
            unhex(&w[2]).into(),
            name(&w[3]),
            payload_options(&w[4]),
        )),
        "clear" => unit(vm.sys_state_clear(w[1].clone(), name(&w[2]))),
        "clearall" => unit(vm.sys_state_clear_all(name(&w[1]))),
        "eget" => answer(vm.ephemeral_state_get(w[1].clone()), |i| {
            format!("e{}", u32::from(i))
        }),
        "etake" => answer(
            vm.take_ephemeral_notification(w[1].parse::<u32>().unwrap().into()),
            show_value,
        ),
        "sleep" => handle(vm.sys_sleep(
            name(&w[2]).unwrap_or_default(),
            millis(&w[1]).unwrap(),
            None,
        )),
        "call" => answer(
            vm.sys_call(
                target(&w[1..]),
                unhex(&w[9]).into(),
                name(&w[10]),
                payload_options(&w[11]),
            ),
            |c| {
                format!(
                    "c{} {}",
                    u32::from(c.invocation_id_notification_handle),
                    u32::from(c.call_notification_handle)
                )
            },
        ),
        "send" => handle(
            vm.sys_send(
                target(&w[1..]),
                unhex(&w[9]).into(),
                millis(&w[12]),
                name(&w[10]),
                payload_options(&w[11]),
            )
            .map(|s| s.invocation_id_notification_handle),
        ),
        "awk" => answer(vm.sys_awakeable(), |a| {
            format!("a{} {}", u32::from(a.handle), a.id)
        }),
        "awkdone" => {
            unit(vm.sys_complete_awakeable(w[1].clone(), value(&w[2]), payload_options(&w[3])))
        }
        "sig" => handle(vm.create_signal_handle(w[1].clone())),
        "sigdone" => unit(vm.sys_complete_signal(w[1].clone(), w[2].clone(), value(&w[3]))),
        "cancel" => unit(vm.sys_cancel_invocation(w[1].clone())),
        "pget" => handle(vm.sys_get_promise(w[1].clone())),
        "ppeek" => handle(vm.sys_peek_promise(w[1].clone())),
        "pdone" => {
            handle(vm.sys_complete_promise(w[1].clone(), value(&w[2]), payload_options(&w[3])))
        }
        "run" => answer(vm.sys_run(w[1].clone()), |r| {
            format!("r{} {}", u32::from(r.handle), bit(r.replayed))
        }),
        "prop" => {
            let result = match w[2].split_once(':').unwrap() {
                ("s", v) => RunExitResult::Success(unhex(v).into()),
                ("f", f) => RunExitResult::TerminalFailure(failure(f)),
                (_, f) => {
                    let f = failure(f);
                    RunExitResult::RetryableFailure {
                        attempt_duration: millis(&w[3]).unwrap(),
                        error: Error::new(f.code, f.message).with_metadata(f.metadata),
                    }
                }
            };
            unit(vm.propose_run_completion(h(&w[1]), result, policy(&w[4])))
        }
        "attach" => handle(vm.sys_attach_invocation(attach(&w[1]))),
        "output" => handle(vm.sys_get_invocation_output(attach(&w[1]))),
        "out" => unit(vm.sys_write_output(value(&w[1]), payload_options(&w[2]))),
        "end" => unit(vm.sys_end()),
        "await" => answer(vm.do_await(future(w[1].as_bytes(), &mut 0)), |r| match r {
            AwaitResponse::AnyCompleted => "any".into(),
            AwaitResponse::WaitingExternalProgress {
                waiting_input,
                waiting_run_proposal,
            } => format!("wait {}{}", bit(waiting_input), bit(waiting_run_proposal)),
            AwaitResponse::ExecuteRun(h) => format!("run {}", u32::from(h)),
            AwaitResponse::CancelSignalReceived => "cancel".into(),
            AwaitResponse::EphemeralNotificationReady(i) => format!("eph {}", u32::from(i)),
        }),
        "take" => answer(vm.take_notification(h(&w[1])), show_value),
        "done" => bit(vm.is_completed(h(&w[1]))).to_string(),
        "err" => {
            let ty = CommandType::Sleep;
            vm.notify_error(
                Error::new(w[1].parse::<u16>().unwrap(), w[2].clone())
                    .with_stacktrace("at line 1")
                    .with_should_pause(w[3] == "1"),
                match w[4].as_str() {
                    "last" => Some(CommandRelationship::Last),
                    "next" => Some(CommandRelationship::Next {
                        ty,
                        name: Some("nap".into()),
                    }),
                    "third" => Some(CommandRelationship::Specific {
                        command_index: 3,
                        ty,
                        name: None,
                    }),
                    _ => None,
                },
            );
            "ok".into()
        }
        other => panic!("unknown operation {other}"),
    }
}

fn frame(ty: u16, payload: &[u8]) -> Vec<u8> {
    let mut f = ty.to_be_bytes().to_vec();
    f.extend([0, 0]);
    f.extend((payload.len() as u32).to_be_bytes());
    f.extend(payload);
    f
}

/// What the runtime will answer to a command.
#[derive(Clone)]
struct Due {
    ty: MessageType,
    completion: u32,
}

/// What carries over to the attempts that follow.
#[derive(Default, Clone)]
struct Invocation {
    /// Frames after the start message.
    journal: Vec<Vec<u8>>,
    due: Vec<Due>,
    /// The operations of the handler, in order.
    handler: Vec<Op>,
    state: Vec<(String, String)>,
    partial: bool,
}

struct Attempt {
    rng: Rng,
    version: usize,
    vm: CoreVM,
    log: String,
    invocation: Invocation,
    /// Handles there are.
    handles: Vec<u32>,
    /// Runs neither picked for execution nor ended; the awaited ones are chosen from at random.
    to_execute: BTreeSet<u32>,
    executing: BTreeSet<u32>,
    ephemeral: Option<u32>,
    cleared: bool,
    closed_input: bool,
    over: bool,
    recording: bool,
    signals: u32,
    /// Acks, or before V7 whole results, of the runs proposed.
    acks: Vec<Vec<u8>>,
}

impl Attempt {
    fn act(&mut self, op: Op) -> String {
        let result = apply(&mut self.vm, &op);
        let out = self.vm.take_output();
        writeln!(self.log, "{}\n= {}\n> {}", op.join(" "), result, hex(&out)).unwrap();
        self.observe(&op, &result);
        self.read_output(out);
        if self.recording && !matches!(op[0].as_str(), "in" | "close" | "ready" | "state" | "err") {
            self.invocation.handler.push(op);
        }
        result
    }

    fn observe(&mut self, op: &Op, result: &str) {
        if result.starts_with('E') {
            self.over = true;
            return;
        }
        let words: Vec<&str> = result.split(' ').collect();
        match (result.as_bytes().first(), op[0].as_str()) {
            (_, "await") => {
                if words[0] == "run" {
                    let run = words[1].parse().unwrap();
                    self.to_execute.remove(&run);
                    self.executing.insert(run);
                }
            }
            (_, "prop") => {
                let run = op[1].parse().unwrap();
                self.to_execute.remove(&run);
                self.executing.remove(&run);
            }
            (_, "etake") => {
                if result != "none" {
                    self.ephemeral = None
                }
            }
            (Some(b'e'), "eget") => self.ephemeral = Some(result[1..].parse().unwrap()),
            (Some(b'h'), _) => self.handles.push(result[1..].parse().unwrap()),
            (Some(b'a'), "awk") => {
                self.handles.push(words[0][1..].parse().unwrap());
                self.signals += 1;
            }
            (Some(b'c'), "call") => {
                self.handles.push(words[0][1..].parse().unwrap());
                self.handles.push(words[1].parse().unwrap());
            }
            (Some(b'r'), "run") => {
                let run = words[0][1..].parse().unwrap();
                self.handles.push(run);
                if words[1] == "f" {
                    self.to_execute.insert(run);
                }
            }
            (_, "clear") => self.cleared = true,
            (_, "end") => self.over = true,
            _ => {}
        }
    }

    /// Plays the runtime's part: stores commands, and notes what to answer.
    fn read_output(&mut self, out: Bytes) {
        let mut out = &out[..];
        while !out.is_empty() {
            let id = u16::from_be_bytes([out[0], out[1]]);
            let length = u32::from_be_bytes([out[4], out[5], out[6], out[7]]) as usize;
            let payload = &out[8..8 + length];
            out = &out[8 + length..];
            let ty = MessageType::try_from(id).unwrap();
            let mut due = |ty, completion| self.invocation.due.push(Due { ty, completion });
            macro_rules! completable {
                ($message:ident, $answer:ident) => {{
                    let m = pb::$message::decode(payload).unwrap();
                    due(MessageType::$answer, m.result_completion_id);
                }};
            }
            match ty {
                MessageType::GetLazyStateCommand => {
                    completable!(
                        GetLazyStateCommandMessage,
                        GetLazyStateCompletionNotification
                    )
                }
                MessageType::GetLazyStateKeysCommand => completable!(
                    GetLazyStateKeysCommandMessage,
                    GetLazyStateKeysCompletionNotification
                ),
                MessageType::GetPromiseCommand => {
                    completable!(GetPromiseCommandMessage, GetPromiseCompletionNotification)
                }
                MessageType::PeekPromiseCommand => {
                    completable!(PeekPromiseCommandMessage, PeekPromiseCompletionNotification)
                }
                MessageType::CompletePromiseCommand => completable!(
                    CompletePromiseCommandMessage,
                    CompletePromiseCompletionNotification
                ),
                MessageType::SleepCommand => {
                    completable!(SleepCommandMessage, SleepCompletionNotification)
                }
                MessageType::AttachInvocationCommand => completable!(
                    AttachInvocationCommandMessage,
                    AttachInvocationCompletionNotification
                ),
                MessageType::GetInvocationOutputCommand => completable!(
                    GetInvocationOutputCommandMessage,
                    GetInvocationOutputCompletionNotification
                ),
                MessageType::CallCommand => {
                    let m = pb::CallCommandMessage::decode(payload).unwrap();
                    due(
                        MessageType::CallInvocationIdCompletionNotification,
                        m.invocation_id_notification_idx,
                    );
                    due(
                        MessageType::CallCompletionNotification,
                        m.result_completion_id,
                    );
                }
                MessageType::OneWayCallCommand => {
                    let m = pb::OneWayCallCommandMessage::decode(payload).unwrap();
                    due(
                        MessageType::CallInvocationIdCompletionNotification,
                        m.invocation_id_notification_idx,
                    );
                }
                MessageType::ProposeRunCompletion => {
                    let m = pb::ProposeRunCompletionMessage::decode(payload).unwrap();
                    self.store_run(m);
                }
                MessageType::GetStateEphemeralCommand => {
                    let m = pb::GetStateEphemeralCommandMessage::decode(payload).unwrap();
                    due(
                        MessageType::GetStateEphemeralNotification,
                        m.ephemeral_completion_id,
                    );
                }
                MessageType::End | MessageType::Error | MessageType::Suspension => self.over = true,
                _ => {}
            }
            if ty.is_command() {
                self.invocation.journal.push(frame(id, payload));
            }
        }
    }

    fn store_run(&mut self, m: pb::ProposeRunCompletionMessage) {
        use pb::propose_run_completion_message::Result as Proposed;
        let result = match m.result.unwrap() {
            Proposed::Value(v) => pb::notification_template::Result::Value(v.into()),
            Proposed::Failure(f) => pb::notification_template::Result::Failure(f),
        };
        let stored = frame(
            MessageType::RunCompletionNotification.into(),
            &pb::NotificationTemplate {
                id: Some(pb::notification_template::Id::CompletionId(
                    m.result_completion_id,
                )),
                result: Some(result),
            }
            .encode_to_vec(),
        );
        self.invocation.journal.push(stored.clone());
        let answer = if self.version >= 7 {
            frame(
                MessageType::ProposeRunCompletionAck.into(),
                &pb::ProposeRunCompletionAckMessage {
                    completion_id: m.result_completion_id,
                }
                .encode_to_vec(),
            )
        } else {
            stored
        };
        self.acks.push(answer);
    }
}

fn notification(
    ty: MessageType,
    id: pb::notification_template::Id,
    result: pb::notification_template::Result,
) -> Vec<u8> {
    let payload = pb::NotificationTemplate {
        id: Some(id),
        result: Some(result),
    }
    .encode_to_vec();
    frame(ty.into(), &payload)
}

fn some_failure(rng: &mut Rng) -> pb::Failure {
    pb::Failure {
        code: *rng.pick(&[409, 500, 500 + (1 << 16)]),
        message: "no".into(),
        metadata: if rng.percent(20) {
            vec![pb::FailureMetadata {
                key: "k".into(),
                value: "v".into(),
            }]
        } else {
            vec![]
        },
    }
}

fn some_bytes(rng: &mut Rng) -> Vec<u8> {
    rng.pick(&[&b""[..], b"1", b"hello", &[0xff, 0, 10, 34], b"\"quoted\""])
        .to_vec()
}

fn some_value(rng: &mut Rng) -> String {
    match rng.below(10) {
        0 => "f:409:conflict:k:v".into(),
        1 | 2 => "f:500:broken".into(),
        _ => format!("s:{}", hex(&some_bytes(rng))),
    }
}

/// Answers the runtime owes, one of them picked at random.
fn some_answer(a: &mut Attempt) -> Option<Vec<u8>> {
    use pb::notification_template::{Id, Result as R};
    if !a.acks.is_empty() && a.rng.percent(60) {
        return Some(a.acks.remove(0));
    }
    if a.rng.percent(12) {
        let id = match a.rng.below(8) {
            0 => Id::SignalId(1),
            1..=4 => Id::SignalId(17 + a.rng.below(a.signals as usize + 1) as u32),
            _ => Id::SignalName(a.rng.pick(&["x", "y"]).to_string()),
        };
        let result = match a.rng.below(4) {
            0 => R::Void(Default::default()),
            1 => R::Failure(some_failure(&mut a.rng)),
            _ => R::Value(Bytes::from(some_bytes(&mut a.rng)).into()),
        };
        let f = notification(MessageType::SignalNotification, id, result);
        a.invocation.journal.push(f.clone());
        return Some(f);
    }
    if a.invocation.due.is_empty() {
        return None;
    }
    let i = a.rng.below(a.invocation.due.len());
    let due = a.invocation.due.remove(i);
    if due.ty == MessageType::GetStateEphemeralNotification {
        use pb::get_state_ephemeral_notification_message::Result as E;
        let message = pb::GetStateEphemeralNotificationMessage {
            ephemeral_completion_id: due.completion,
            result: Some(if a.rng.percent(50) {
                E::Void(Default::default())
            } else {
                E::Value(Bytes::from(some_bytes(&mut a.rng)).into())
            }),
        };
        return Some(frame(due.ty.into(), &message.encode_to_vec()));
    }
    let result = match due.ty {
        MessageType::CallInvocationIdCompletionNotification => {
            R::InvocationId(format!("inv_{}", due.completion))
        }
        MessageType::SleepCompletionNotification => R::Void(Default::default()),
        MessageType::GetLazyStateKeysCompletionNotification => R::StateKeys(pb::StateKeys {
            keys: vec!["a".into(), Bytes::from_static(b"\xffz")],
        }),
        _ => match a.rng.below(4) {
            0 => R::Void(Default::default()),
            1 => R::Failure(some_failure(&mut a.rng)),
            _ => R::Value(Bytes::from(some_bytes(&mut a.rng)).into()),
        },
    };
    let f = notification(due.ty, Id::CompletionId(due.completion), result);
    a.invocation.journal.push(f.clone());
    Some(f)
}

fn some_future(a: &mut Attempt, depth: usize) -> String {
    if depth == 0 || a.rng.percent(45) {
        let from_end = a.rng.below(a.handles.len().min(6));
        return a.handles[a.handles.len() - 1 - from_end].to_string();
    }
    let n = a.rng.below(4);
    let children: Vec<String> = (0..n).map(|_| some_future(a, depth - 1)).collect();
    format!(
        "{}({})",
        a.rng.pick(&["F", "A", "S", "R", "U"]),
        children.join(",")
    )
}

/// Whether the Rust VM has at most one run to choose from.
fn is_deterministic(a: &Attempt, future: &str) -> bool {
    let awaited: BTreeSet<u32> = future
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|n| n.parse().ok())
        .collect();
    awaited.intersection(&a.to_execute).count() <= 1
}

fn some_target(rng: &mut Rng, version: usize) -> Vec<String> {
    // Mostly what the version supports: anything else ends the attempt.
    let scoped = version >= 7 && rng.percent(30) || rng.percent(2);
    op(&[
        rng.pick(&["Svc", "Other"]),
        "run",
        rng.pick(&["-", "key"]),
        if rng.percent(2) {
            "''"
        } else {
            *rng.pick(&["-", "-", "idem"])
        },
        if !scoped {
            "-"
        } else if rng.percent(3) {
            "''"
        } else {
            "tenant"
        },
        if !scoped {
            "-"
        } else if rng.percent(3) {
            "''"
        } else {
            *rng.pick(&["-", "limit"])
        },
        if version >= 9 || rng.percent(2) {
            *rng.pick(&["0", "1", "2"])
        } else {
            "0"
        },
        rng.pick(&["-", "h"]),
    ])
}

fn some_attach(rng: &mut Rng, version: usize) -> String {
    let scope = if version >= 7 && rng.percent(30) || rng.percent(2) {
        if rng.percent(4) {
            "''"
        } else {
            "tenant"
        }
    } else {
        "-"
    };
    match rng.below(3) {
        0 => "i:inv_9".into(),
        1 => format!("w:Flow:id:{scope}"),
        _ => format!("r:Svc:{}:run:idem:{scope}", rng.pick(&["-", "key"])),
    }
}

fn some_policy(rng: &mut Rng, version: usize) -> String {
    let pause = if (version >= 7 && rng.percent(20)) || rng.percent(2) {
        1
    } else {
        0
    };
    let limit = |rng: &mut Rng| rng.pick(&["-", "1", "2", "5"]).to_string();
    match rng.below(5) {
        0 => "inf".into(),
        1 => "none".into(),
        2 => format!(
            "fix:{}:{}:{}:{pause}",
            rng.pick(&["-", "100"]),
            limit(rng),
            rng.pick(&["-", "50", "5000"])
        ),
        _ => format!(
            "exp:{}:{}:{}:{}:{}:{pause}",
            rng.pick(&["10", "333", "100000"]),
            rng.pick(&["2", "5", "8", "400"]),
            rng.pick(&["-", "1000"]),
            limit(rng),
            rng.pick(&["-", "50", "5000"])
        ),
    }
}

fn some_op(a: &mut Attempt) -> Op {
    let version = a.version;
    let known = !a.handles.is_empty();
    let unstable = if a.rng.percent(10) { "1" } else { "0" };
    let label = *a.rng.pick(&["-", "-", "step"]);
    let key = *a.rng.pick(&["a", "b", "c"]);
    let bytes = hex(&some_bytes(&mut a.rng));
    let outcome = some_value(&mut a.rng);
    loop {
        return match a.rng.below(100) {
            0..=4 => op(&["get", key, label, unstable]),
            5..=6 if !a.cleared => op(&["keys", label]),
            7..=10 => op(&["set", key, &bytes, label, unstable]),
            11..=12 => op(&["clear", key, label]),
            13 => op(&["clearall", label]),
            14..=16 if a.ephemeral.is_none() && (version >= 8 || a.rng.percent(3)) => {
                op(&["eget", key])
            }
            17..=19 if a.ephemeral.is_some() => op(&["etake", &a.ephemeral.unwrap().to_string()]),
            20..=22 => op(&["sleep", &(1000 + a.rng.below(100)).to_string(), label]),
            23..=27 => {
                let mut o = op(&["call"]);
                o.extend(some_target(&mut a.rng, version));
                o.extend(op(&[&bytes, label, unstable]));
                o
            }
            28..=30 => {
                let mut o = op(&["send"]);
                o.extend(some_target(&mut a.rng, version));
                o.extend(op(&[&bytes, label, unstable, a.rng.pick(&["-", "77"])]));
                o
            }
            31..=33 => op(&["awk"]),
            34 => op(&["awkdone", "sign_1abc", &outcome, unstable]),
            35..=37 => op(&["sig", a.rng.pick(&["x", "y"])]),
            38 => op(&["sigdone", "inv_9", "x", &outcome]),
            39 => op(&["cancel", "inv_9"]),
            40 => op(&["pget", key]),
            41 => op(&["ppeek", key]),
            42 => op(&["pdone", key, &outcome, unstable]),
            43..=47 => op(&["run", if label == "-" { "side" } else { label }]),
            48..=55 if !a.executing.is_empty() => {
                let running: Vec<u32> = a.executing.iter().copied().collect();
                let run = a.rng.pick(&running).to_string();
                let result = match a.rng.below(8) {
                    0 | 1 => format!("r:500:flaky{}", if a.rng.percent(20) { ":k:v" } else { "" }),
                    _ => outcome,
                };
                let policy = some_policy(&mut a.rng, version);
                op(&[
                    "prop",
                    &run,
                    &result,
                    a.rng.pick(&["0", "20", "900"]),
                    &policy,
                ])
            }
            56 => op(&["attach", &some_attach(&mut a.rng, version)]),
            57 => op(&["output", &some_attach(&mut a.rng, version)]),
            58 if a.rng.percent(50) => op(&["out", &outcome, unstable]),
            59 if a.rng.percent(25) => op(&["end"]),
            60..=74 if known => {
                let future = some_future(a, 3);
                if !is_deterministic(a, &future) {
                    continue;
                }
                op(&["await", &future])
            }
            75..=79 if known => {
                let i = a.rng.below(a.handles.len());
                op(&["take", &a.handles[i].to_string()])
            }
            80..=81 if known => op(&["done", &a.handles[a.handles.len() - 1].to_string()]),
            82 => op(&["state"]),
            83 if a.rng.percent(20) => op(&[
                "err",
                "500",
                "oops",
                if version >= 7 && a.rng.percent(50) || a.rng.percent(3) {
                    "1"
                } else {
                    "0"
                },
                a.rng.pick(&["last", "next", "third", "-"]),
            ]),
            84 if a.rng.percent(30) && !a.closed_input => {
                a.closed_input = true;
                op(&["close"])
            }
            85..=99 if !a.closed_input => match some_answer(a) {
                Some(f) => op(&["in", &hex(&f)]),
                None => continue,
            },
            _ => continue,
        };
    }
}

fn start(a: &mut Attempt) -> Vec<u8> {
    let message = pb::StartMessage {
        id: Bytes::from_static(b"\x01inv"),
        debug_id: "inv_1".into(),
        known_entries: a.invocation.journal.len() as u32,
        state_map: a
            .invocation
            .state
            .iter()
            .map(|(k, v)| pb::start_message::StateEntry {
                key: k.clone().into(),
                value: v.clone().into(),
            })
            .collect(),
        partial_state: a.invocation.partial,
        key: "obj".into(),
        retry_count_since_last_stored_entry: a.rng.below(3) as u32,
        duration_since_last_stored_entry: a.rng.below(2) as u64 * 777,
        random_seed: 42,
        scope: a.rng.percent(20).then(|| "tenant".into()),
        limit_key: a.rng.percent(20).then(|| "limit".into()),
        idempotency_key: a.rng.percent(20).then(|| "idem".into()),
    };
    frame(MessageType::Start.into(), &message.encode_to_vec())
}

/// Runs one attempt, and gives back its log and what the next one starts from.
fn attempt(seed: u64, invocation: Invocation, config: Op) -> (String, Invocation, u64) {
    let mut rng = Rng(seed);
    let replayed: Vec<Op> = invocation.handler.clone();
    let mut a = Attempt {
        version: config[1].parse().unwrap(),
        vm: new_vm(&config),
        log: format!("{}\n", config.join(" ")),
        invocation: Invocation {
            handler: vec![],
            ..invocation
        },
        handles: vec![1],
        to_execute: BTreeSet::new(),
        executing: BTreeSet::new(),
        ephemeral: None,
        cleared: false,
        closed_input: false,
        over: false,
        recording: true,
        signals: 0,
        acks: vec![],
        rng: Rng(rng.next()),
    };
    // Ephemeral commands and the runs executing end with the attempt.
    a.invocation
        .due
        .retain(|d| d.ty != MessageType::GetStateEphemeralNotification);

    let mut wire = start(&mut a);
    for f in &a.invocation.journal {
        wire.extend(f);
    }
    if rng.percent(3) {
        // Something is missing, or isn't what it should be.
        match rng.below(3) {
            0 => wire.truncate(wire.len() - 3),
            1 => wire.extend(frame(0x0123, b"")),
            _ => wire.extend(frame(MessageType::End.into(), b"")),
        }
    }
    let mut rest = &wire[..];
    while !rest.is_empty() {
        let n = if rng.percent(50) {
            rest.len()
        } else {
            1 + rng.below(rest.len())
        };
        let _ = a.act(op(&["in", &hex(&rest[..n])]));
        rest = &rest[n..];
    }
    a.act(op(&["ready"]));
    if rng.percent(20) {
        a.closed_input = true;
        a.act(op(&["close"]));
    }
    let changed_at = if rng.percent(25) {
        rng.below(replayed.len() + 1)
    } else {
        usize::MAX
    };
    if replayed.is_empty() {
        a.act(op(&["input"]));
    }
    for (i, o) in replayed.into_iter().enumerate() {
        if a.over {
            break;
        }
        if i == changed_at {
            // The code changed.
            if rng.percent(50) {
                continue;
            }
            let extra = some_op(&mut a);
            if !matches!(extra[0].as_str(), "in" | "close") {
                a.act(extra);
            }
        }
        match o[0].as_str() {
            "await" if !is_deterministic(&a, &o[1]) => break,
            // The run may have been executed by an earlier attempt.
            "prop" if !a.executing.contains(&o[1].parse().unwrap()) => continue,
            "eget" if a.ephemeral.is_some() => continue,
            "keys" if a.cleared => continue,
            "eget" | "etake" if a.vm.state() != State::Processing => continue,
            _ => {}
        }
        a.act(o);
    }
    let steps = 5 + rng.below(30);
    for _ in 0..steps {
        if a.over {
            break;
        }
        let o = some_op(&mut a);
        a.act(o);
    }
    // What a VM that is done, or failed, still answers.
    a.recording = false;
    for _ in 0..rng.below(4) {
        let o = some_op(&mut a);
        a.act(o);
    }
    a.act(op(&["state"]));
    (a.log, a.invocation, rng.next())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut rng = Rng(args[1]
        .parse::<u64>()
        .unwrap()
        .wrapping_mul(0x9E3779B97F4A7C15)
        | 1);
    let scripts: usize = args[2].parse().unwrap();
    std::panic::set_hook(Box::new(|_| {}));
    let (mut written, mut panics) = (0, 0);
    while written < scripts {
        let version = 5 + rng.below(5);
        let config = op(&[
            "new",
            &version.to_string(),
            rng.pick(&["0", "1", "2", "3"]),
            rng.pick(&["1", "1", "0"]),
            rng.pick(&["0", "1", "1", "2"]),
            rng.pick(&["0", "1", "2"]),
            rng.pick(&["0", "1"]),
        ]);
        let mut invocation = Invocation {
            journal: vec![{
                let input = pb::InputCommandMessage {
                    value: Some(Bytes::from_static(b"in").into()),
                    headers: vec![pb::Header {
                        key: "x".into(),
                        value: "y".into(),
                    }],
                    ..Default::default()
                };
                frame(MessageType::InputCommand.into(), &input.encode_to_vec())
            }],
            state: if rng.percent(60) {
                vec![("a".into(), "1".into()), ("c".into(), "3".into())]
            } else {
                vec![]
            },
            partial: rng.percent(50),
            ..Default::default()
        };
        let mut seed = rng.next() | 1;
        for _ in 0..1 + rng.below(4) {
            let from = invocation.clone();
            // The Rust VM panics when the SDK breaks its contract: nothing to compare with.
            match catch_unwind(AssertUnwindSafe(|| attempt(seed, from, config.clone()))) {
                Ok((log, next, next_seed)) => {
                    println!("{log}");
                    written += 1;
                    invocation = next;
                    seed = next_seed | 1;
                }
                Err(_) => {
                    panics += 1;
                    break;
                }
            }
        }
    }
    eprintln!("{written} scripts, {panics} panics of the Rust VM left out");
}
