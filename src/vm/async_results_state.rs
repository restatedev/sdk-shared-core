use crate::service_protocol::messages::{CombinatorType, Future};
use crate::service_protocol::{CompletionId, Notification, NotificationId, NotificationResult};
use crate::vm::errors::BadProposeRunCompletionAck;
use crate::{
    Error, NotificationHandle, SignalDelivery, UnresolvedFuture, CANCEL_NOTIFICATION_HANDLE,
};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use tracing::instrument;

#[derive(Debug)]
pub(crate) struct AsyncResultsState {
    to_process: VecDeque<Notification>,
    // Deliveries ready to be taken, in arrival order per notification id.
    // Entries are never empty: the entry is removed when its last delivery is taken.
    ready: HashMap<NotificationId, VecDeque<NotificationResult>>,
    signal_delivery: SignalDelivery,

    // We cache the results of the run completions executed during this attempt.
    // From protocol >= v7
    cached_run_completions: HashMap<CompletionId, NotificationResult>,

    handle_mapping: HashMap<NotificationHandle, NotificationId>,
    next_notification_handle: NotificationHandle,
}

impl Default for AsyncResultsState {
    fn default() -> Self {
        Self::new(SignalDelivery::default())
    }
}

#[derive(Debug)]
#[cfg_attr(test, derive(Eq, PartialEq))]
pub(crate) enum ResolveFutureResult {
    // The shared core has enough information to unblock the SDK, allowing it to take notifications.
    AnyCompleted,
    // The shared core needs some external input to make progress on this future.
    WaitExternalInput(PendingFuture),
}

#[derive(Debug)]
#[cfg_attr(test, derive(Eq, PartialEq))]
pub(crate) struct PendingFuture {
    // The future, trimmed of the completed nodes.
    pub(crate) future: UnresolvedFuture,
    // The leaf handles of the trimmed future.
    pub(crate) handles: Vec<NotificationHandle>,
    // True if the future would complete once the proposed run completions waiting for their ack get acked.
    // This information IS NOT DETERMINISTIC, thus it must not be used to drive user code.
    // This can be used only to decide what to send in the AwaitingOnMessage.
    pub(crate) resolvable_by_run_acks: bool,
}

impl AsyncResultsState {
    pub(crate) fn new(signal_delivery: SignalDelivery) -> Self {
        Self {
            to_process: Default::default(),
            ready: Default::default(),
            signal_delivery,

            cached_run_completions: Default::default(),

            // First 15 are reserved for built-in signals!
            handle_mapping: HashMap::from([(
                CANCEL_NOTIFICATION_HANDLE,
                NotificationId::SignalId(1),
            )]),
            next_notification_handle: NotificationHandle(17),
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.journal.notification.id = ?notification.id,
        ),
        ret
    )]
    pub(crate) fn enqueue(&mut self, notification: Notification) {
        self.to_process.push_back(notification);
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.journal.completion.id = ?completion_id,
        ),
        ret
    )]
    pub(crate) fn cache_run_completion(
        &mut self,
        completion_id: CompletionId,
        notification_result: NotificationResult,
    ) {
        self.cached_run_completions
            .insert(completion_id, notification_result);
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.journal.completion.id = ?completion_id,
        ),
        ret
    )]
    pub(crate) fn enqueue_run_completion_ack(
        &mut self,
        completion_id: CompletionId,
    ) -> Result<(), Error> {
        if let Some(res) = self.cached_run_completions.remove(&completion_id) {
            self.to_process.push_back(Notification {
                id: NotificationId::CompletionId(completion_id),
                result: res,
            });
            Ok(())
        } else {
            Err(BadProposeRunCompletionAck::new(completion_id).into())
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.journal.notification.id = ?notification.id,
        ),
        ret
    )]
    pub(crate) fn insert_ready(&mut self, notification: Notification) {
        self.push_ready(notification.id, notification.result);
    }

    fn push_ready(&mut self, id: NotificationId, result: NotificationResult) {
        // Completion ids are delivered once, so only signals can have more than one delivery queued.
        let queue = self.signal_delivery == SignalDelivery::Queued
            && matches!(
                id,
                NotificationId::SignalId(_) | NotificationId::SignalName(_)
            );
        match self.ready.entry(id) {
            Entry::Occupied(mut e) if queue => e.get_mut().push_back(result),
            Entry::Occupied(mut e) => *e.get_mut() = VecDeque::from([result]),
            Entry::Vacant(e) => {
                e.insert(VecDeque::from([result]));
            }
        }
    }

    pub(crate) fn create_handle_mapping(
        &mut self,
        notification_id: NotificationId,
    ) -> NotificationHandle {
        let assigned_handle = self.next_notification_handle;
        self.next_notification_handle.0 += 1;
        self.handle_mapping.insert(assigned_handle, notification_id);
        assigned_handle
    }

    #[instrument(level = "trace", skip(self), ret)]
    pub(crate) fn try_resolve_future(
        &mut self,
        mut unresolved_future: UnresolvedFuture,
    ) -> ResolveFutureResult {
        // A bit of theory on future resolution.
        //
        // ## What is a future?
        // A Future represents one or more results the SDK is awaiting before resuming user code.
        //
        // Futures are modeled as a tree: leaves reference Notifications in the restate service-protocol,
        // while intermediate nodes are combinators that compose child futures.
        //
        // A future at any point in time can be in any of these 3 states:
        // * PENDING (initial state)
        // * SUCCEEDED (completed with success)
        // * FAILED (completed with failure)
        //
        // Once in SUCCEEDED or FAILED, the Future is immutable, that is it cannot change state.
        //
        // In the data model we have several types of combinators:
        // * SINGLE -> Resolve as soon as the operation is completed
        // * FIRST_COMPLETED -> Resolve as soon as any one child future completes with success, or with failure (same as JS Promise.race).
        // * ALL_COMPLETED -> Wait for every child to complete, regardless of success or failure. Completes always with success (same as JS Promise.allSettled).
        // * FIRST_SUCCEEDED_OR_ALL_FAILED -> Resolve on the first success; fail only if all children fail (same as JS Promise.any).
        // * ALL_SUCCEEDED_OR_FIRST_FAILED -> Resolve when all children succeed; short-circuit on the first failure (same as JS Promise.all).
        // * UNKNOWN -> Unknown combinator made of 1 or more children futures. Only the SDK can determine its state (success/failure/pending).
        //              The SDK uses this for futures that are not representable in any of the above types.
        //              A notable example if RestatePromise.map in Javascript or Java SDK.
        //
        // Implementation note: for performance reasons, the nested combinators use Vec to store children nodes, but they're conceptually sets.
        // Duplicates should not influence the wake-up algorithm.
        //
        // # SDK and restate-server expectations
        // The SDK will try to resolve the nodes of the tree it can resolve.
        //
        // If the SDK can fully resolve the future with the local information, it will unblock the user code and move on
        // If the SDK cannot resolve the future, it will shave off the tree the Completed nodes, and propagate back the remaining part of the future tree.
        //      Propagation will happen depending on the situation, via AwaitingOnMessage or SuspensionMessage.
        //
        // # About this function
        // try_resolve_future loops:
        // * If the future can be resolved against the current `ready` state, return AnyCompleted
        //   and let the SDK consume the completed notifications.
        // * Otherwise, pop the next notification from `to_process` and retry.
        //   If the queue is empty, the only way to resolve the future is either read more input, or execute a pending ctx.run.
        //
        // The loop shortcircuits when some of the intermediate combinator nodes complete (see _try_resolve_future).
        // The shared core resolves the tree by reading from `ready` non-destructively, so a single
        // notification can satisfy multiple subtrees (e.g. a shared handle across two races). But the
        // SDK consumes notifications destructively via take_notification: once a handle is taken, it
        // is no longer visible. That means the SDK — not the shared core — ultimately decides which
        // notification value resolves each combinator, and the order in which the SDK observes completed
        // subtrees is part of the user-visible semantics!
        //
        // Wanna understand this better? In _try_resolve_future change all the Err to Ok, then run the unit tests below.

        let mut pending_handles = Vec::new();
        loop {
            pending_handles.clear();
            let reduce_future_res =
                self._try_resolve_future(&mut unresolved_future, &mut pending_handles);

            match reduce_future_res {
                Ok(lanes) if lanes.state.is_completed() => {
                    // Future is completed!
                    return ResolveFutureResult::AnyCompleted;
                }
                Err(_) => {
                    // Some of the nested combinator made progress, and shortcircuited the rest of the resolution.
                    // We need to give chance to the SDK to consume the new notifications.
                    return ResolveFutureResult::AnyCompleted;
                }
                Ok(lanes) => {
                    // HandleState is not completed

                    // If we pop some element from the notification queue, we can try to resolve the future again.
                    // Otherwise, the only possible way to make progress now is either reading from input stream, or running a ctx.run if any.
                    if !self.pop_notification_queue() {
                        return ResolveFutureResult::WaitExternalInput(PendingFuture {
                            future: unresolved_future,
                            handles: pending_handles,
                            resolvable_by_run_acks: lanes.state_resolving_acks.is_completed(),
                        });
                    }
                }
            }
        }
    }

    // Err() is used to resolve a future, but also "shortcircuit" the reduction process when "one at the time semantics" are required.
    fn _try_resolve_future(
        &self,
        unresolved_future: &mut UnresolvedFuture,
        pending_handles: &mut Vec<NotificationHandle>,
    ) -> Result<ResolutionState, HandleState> {
        match unresolved_future {
            UnresolvedFuture::Single(h) => {
                let now = self.resolve_handle_state(*h);
                if now.is_completed() {
                    // Shortcircuit in this case, as the handle is completed.
                    return Ok(ResolutionState {
                        state: now,
                        state_resolving_acks: now,
                    });
                }
                // Still pending: this handle is part of the trimmed tree.
                pending_handles.push(*h);
                Ok(ResolutionState {
                    state: now,
                    state_resolving_acks: self.resolve_handle_state_after_run_ack(*h),
                })
            }
            UnresolvedFuture::FirstCompleted(futures) | UnresolvedFuture::Unknown(futures) => {
                let mut any_completed = false;
                let mut any_completed_resolving_acks = false;
                for fut in futures.iter_mut() {
                    let res = self._try_resolve_future(fut, pending_handles)?;
                    if res.state.is_completed() {
                        any_completed = true;
                        break;
                    }
                    if res.state_resolving_acks.is_completed() {
                        any_completed_resolving_acks = true;
                    }
                }

                // Resolve on any child completion (success or failure)
                if any_completed {
                    futures.clear();
                    // First completed short-circuits!
                    Err(HandleState::Succeeded)
                } else if any_completed_resolving_acks {
                    // Not short-circuiting -> even if this is an ack, and it succeeds, other siblings are not, so we need to move on.
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Succeeded,
                    })
                } else {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Pending,
                    })
                }
            }
            UnresolvedFuture::AllCompleted(futures) => {
                // Wait for every child to complete
                let mut all_completed_resolving_acks = true;
                let mut i = 0;
                while i < futures.len() {
                    let res = self._try_resolve_future(&mut futures[i], pending_handles)?;
                    if res.state.is_completed() {
                        futures.swap_remove(i);
                    } else {
                        if !res.state_resolving_acks.is_completed() {
                            all_completed_resolving_acks = false;
                        }
                        i += 1;
                    }
                }
                if futures.is_empty() {
                    Ok(ResolutionState {
                        state: HandleState::Succeeded,
                        state_resolving_acks: HandleState::Succeeded,
                    })
                } else if all_completed_resolving_acks {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Succeeded,
                    })
                } else {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Pending,
                    })
                }
            }
            UnresolvedFuture::FirstSucceededOrAllFailed(futures) => {
                // First success wins; fail only if all fail
                let mut any_succeeded_resolving_acks = false;
                let mut all_failed_resolving_acks = true;
                let mut i = 0;
                while i < futures.len() {
                    let res = self._try_resolve_future(&mut futures[i], pending_handles)?;
                    if res.state == HandleState::Succeeded {
                        futures.clear();
                        return Err(HandleState::Succeeded);
                    } else if res.state == HandleState::Failed {
                        futures.swap_remove(i);
                    } else {
                        if res.state_resolving_acks == HandleState::Succeeded {
                            any_succeeded_resolving_acks = true;
                        } else if res.state_resolving_acks == HandleState::Pending {
                            all_failed_resolving_acks = false;
                        }
                        i += 1;
                    }
                }
                if futures.is_empty() {
                    Ok(ResolutionState {
                        state: HandleState::Failed,
                        state_resolving_acks: HandleState::Failed,
                    })
                } else if any_succeeded_resolving_acks {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Succeeded,
                    })
                } else if all_failed_resolving_acks {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Failed,
                    })
                } else {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Pending,
                    })
                }
            }
            UnresolvedFuture::AllSucceededOrFirstFailed(futures) => {
                // All must succeed; first failure short-circuits
                let mut any_failed_resolving_acks = false;
                let mut all_succeeded_resolving_acks = true;
                let mut i = 0;
                while i < futures.len() {
                    let res = self._try_resolve_future(&mut futures[i], pending_handles)?;
                    if res.state == HandleState::Failed {
                        futures.clear();
                        return Err(HandleState::Failed);
                    } else if res.state == HandleState::Succeeded {
                        futures.swap_remove(i);
                    } else {
                        if res.state_resolving_acks == HandleState::Failed {
                            any_failed_resolving_acks = true;
                        } else if res.state_resolving_acks == HandleState::Pending {
                            all_succeeded_resolving_acks = false;
                        }
                        i += 1;
                    }
                }
                if futures.is_empty() {
                    Ok(ResolutionState {
                        state: HandleState::Succeeded,
                        state_resolving_acks: HandleState::Succeeded,
                    })
                } else if any_failed_resolving_acks {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Failed,
                    })
                } else if all_succeeded_resolving_acks {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Succeeded,
                    })
                } else {
                    Ok(ResolutionState {
                        state: HandleState::Pending,
                        state_resolving_acks: HandleState::Pending,
                    })
                }
            }
        }
    }

    // Returns false if there's no more to_process
    fn pop_notification_queue(&mut self) -> bool {
        if let Some(notif) = self.to_process.pop_front() {
            self.push_ready(notif.id, notif.result);
            true
        } else {
            false
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.shared_core.notification.handle = ?handle,
        ),
        ret
    )]
    pub(crate) fn is_handle_completed(&self, handle: NotificationHandle) -> bool {
        self.handle_mapping
            .get(&handle)
            .is_some_and(|id| self.ready.contains_key(id))
    }

    fn resolve_handle_state(&self, handle: NotificationHandle) -> HandleState {
        match self
            .handle_mapping
            .get(&handle)
            .and_then(|id| self.ready.get(id))
            .and_then(VecDeque::front)
        {
            Some(notif) if notif.is_failure() => HandleState::Failed,
            Some(_) => HandleState::Succeeded,
            None => HandleState::Pending,
        }
    }

    // State of the handle once the proposed run completions waiting for their ack get acked.
    fn resolve_handle_state_after_run_ack(&self, handle: NotificationHandle) -> HandleState {
        let Some(NotificationId::CompletionId(completion_id)) = self.handle_mapping.get(&handle)
        else {
            return HandleState::Pending;
        };
        match self.cached_run_completions.get(completion_id) {
            Some(res) if res.is_failure() => HandleState::Failed,
            Some(_) => HandleState::Succeeded,
            None => HandleState::Pending,
        }
    }

    pub(crate) fn non_deterministic_find_id(&self, id: &NotificationId) -> bool {
        if self.ready.contains_key(id) {
            return true;
        }
        self.to_process.iter().any(|notif| notif.id == *id)
    }

    pub(crate) fn resolve_notification_handles(
        &self,
        handles: &[NotificationHandle],
    ) -> HashSet<NotificationId> {
        handles
            .iter()
            .filter_map(|h| self.handle_mapping.get(h).cloned())
            .collect()
    }

    /// Convert an [`UnresolvedFuture`] tree to the wire-format [`Future`] message.
    ///
    /// Each variant maps 1:1 to a Future message. `Single` children are inlined
    /// into the parent's `waiting_*` fields. All other children (including `Unknown`)
    /// become nested `Future` messages.
    pub(crate) fn resolve_unresolved_future(&self, unresolved_future: UnresolvedFuture) -> Future {
        let mut future = Future::default();

        let children = match unresolved_future {
            UnresolvedFuture::Single(handle) => {
                future.combinator_type = CombinatorType::FirstCompleted as i32;
                self.push_handle(&mut future, &handle);
                return future;
            }
            UnresolvedFuture::Unknown(c) => c,
            UnresolvedFuture::FirstCompleted(c) => {
                future.combinator_type = CombinatorType::FirstCompleted as i32;
                c
            }
            UnresolvedFuture::AllCompleted(c) => {
                future.combinator_type = CombinatorType::AllCompleted as i32;
                c
            }
            UnresolvedFuture::FirstSucceededOrAllFailed(c) => {
                future.combinator_type = CombinatorType::FirstSucceededOrAllFailed as i32;
                c
            }
            UnresolvedFuture::AllSucceededOrFirstFailed(c) => {
                future.combinator_type = CombinatorType::AllSucceededOrFirstFailed as i32;
                c
            }
        };

        for child in children {
            match child {
                UnresolvedFuture::Single(handle) => self.push_handle(&mut future, &handle),
                other => future
                    .nested_futures
                    .push(self.resolve_unresolved_future(other)),
            }
        }
        future
    }

    /// Add a handle's notification ID to the appropriate `waiting_*` field.
    fn push_handle(&self, future: &mut Future, handle: &NotificationHandle) {
        match self.handle_mapping.get(handle) {
            Some(NotificationId::CompletionId(id)) => future.waiting_completions.push(*id),
            Some(NotificationId::SignalId(id)) => future.waiting_signals.push(*id),
            Some(NotificationId::SignalName(name)) => {
                future.waiting_named_signals.push(name.clone())
            }
            None => {}
        }
    }

    pub(crate) fn must_resolve_notification_handle(
        &self,
        handle: &NotificationHandle,
    ) -> NotificationId {
        self.handle_mapping
            .get(handle)
            .expect("If there is an handle, there must be a corresponding id")
            .clone()
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.shared_core.notification.handle = ?handle,
        ),
        ret
    )]
    pub(crate) fn take_handle(&mut self, handle: NotificationHandle) -> Option<NotificationResult> {
        let id = self.handle_mapping.get(&handle)?;
        let deliveries = self.ready.get_mut(id)?;
        let res = deliveries.pop_front();
        if deliveries.is_empty() {
            self.ready.remove(id);
        }
        if handle != CANCEL_NOTIFICATION_HANDLE {
            self.handle_mapping.remove(&handle);
            // Don't remove the CANCEL handle mapping
            // TODO improve the code here around handling built-in signals handles
        }
        res
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.shared_core.notification.handle = ?handle,
        ),
        ret
    )]
    pub(crate) fn copy_handle(&mut self, handle: NotificationHandle) -> Option<NotificationResult> {
        self.ready
            .get(self.handle_mapping.get(&handle)?)?
            .front()
            .cloned()
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum HandleState {
    Succeeded,
    Failed,
    Pending,
}

impl HandleState {
    fn is_completed(&self) -> bool {
        matches!(self, HandleState::Succeeded | HandleState::Failed)
    }
}

// State of a future node, now and once the proposed run completions waiting for their ack get acked.
#[derive(Debug, Clone, Copy)]
struct ResolutionState {
    state: HandleState,
    /// Used to compute the state of the future in case acks would be all received.
    state_resolving_acks: HandleState,
}

#[cfg(test)]
impl UnresolvedFuture {
    pub(crate) fn handles(&self) -> Vec<NotificationHandle> {
        let mut handles = vec![];
        match self {
            UnresolvedFuture::Single(h) => handles.push(*h),
            UnresolvedFuture::Unknown(inner)
            | UnresolvedFuture::FirstCompleted(inner)
            | UnresolvedFuture::AllCompleted(inner)
            | UnresolvedFuture::FirstSucceededOrAllFailed(inner)
            | UnresolvedFuture::AllSucceededOrFirstFailed(inner) => {
                for fut in inner {
                    handles.extend(fut.handles());
                }
            }
        };
        handles
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::service_protocol::messages::{Failure, Void};
    use crate::service_protocol::{Notification, NotificationId, NotificationResult};
    use crate::{
        all_completed, all_succeeded_or_first_failed, first_completed,
        first_succeeded_or_all_failed, single, unknown,
    };
    use bytes::Bytes;
    use googletest::prelude::*;
    use pastey::paste;
    use Res::*;

    // --- Helpers ---

    fn success(id: u32) -> Notification {
        Notification {
            id: NotificationId::CompletionId(id),
            result: NotificationResult::Void(Void {}),
        }
    }

    fn failure(id: u32) -> Notification {
        Notification {
            id: NotificationId::CompletionId(id),
            result: NotificationResult::Failure(Failure {
                code: 500,
                message: "fail".to_string(),
                ..Default::default()
            }),
        }
    }

    fn state(enqueued: impl IntoIterator<Item = Notification>) -> AsyncResultsState {
        let mut state = AsyncResultsState::default();
        for i in 1..=10 {
            state
                .handle_mapping
                .insert(i.into(), NotificationId::CompletionId(i));
        }
        for notification in enqueued {
            state.enqueue(notification);
        }
        state
    }

    fn state_with_run_acks(
        enqueued: impl IntoIterator<Item = Notification>,
        waiting_ack: impl IntoIterator<Item = Notification>,
    ) -> AsyncResultsState {
        let mut state = state(enqueued);
        for notification in waiting_ack {
            let NotificationId::CompletionId(id) = notification.id else {
                unreachable!()
            };
            state.cache_run_completion(id, notification.result);
        }
        state
    }

    fn handles(handles: impl IntoIterator<Item = (u32, NotificationId)>) -> AsyncResultsState {
        let mut state = AsyncResultsState::default();
        for (handle, id) in handles {
            state.handle_mapping.insert(handle.into(), id);
        }
        state
    }

    #[derive(Debug, Eq, PartialEq)]
    enum Res {
        Resolved,
        Unresolved(UnresolvedFuture),
        ResolvedByAcks(UnresolvedFuture),
    }

    macro_rules! test_try_future_resolve {
        ($test_name:ident: $state:expr, $input:expr => $expected:expr) => {
            paste! {
                #[test]
                fn [<try_resolve_ $test_name>] () {
                    let mut state = $state;
                    let resolved = match state.try_resolve_future($input.into()) {
                        ResolveFutureResult::AnyCompleted => Resolved,
                        ResolveFutureResult::WaitExternalInput(PendingFuture {
                            future,
                            mut handles,
                            resolvable_by_run_acks,
                        }) => {
                            let mut expected_handles = future.handles();
                            handles.sort();
                            expected_handles.sort();
                            assert_eq!(handles, expected_handles);
                            if resolvable_by_run_acks {
                                ResolvedByAcks(future)
                            } else {
                                Unresolved(future)
                            }
                        }
                    };

                    assert_eq!(resolved, $expected);
                }
            }
        };
    }

    macro_rules! test_convert_unresolved_future {
        ($test_name:ident: $state:expr, $input:expr => $expected:expr) => {
            paste! {
                #[test]
                fn [<unresolved_future_to_message_ $test_name>] () {
                    let state = $state;
                    let fut: UnresolvedFuture = ($input).into();
                    assert_that!(state.resolve_unresolved_future(fut), $expected);
                }
            }
        };
    }

    // ==================== Single ====================

    test_try_future_resolve!(single_succeeded:
        state([success(1)]), 1 => Resolved);
    test_try_future_resolve!(single_failed:
        state([failure(1)]), 1 => Resolved);
    test_try_future_resolve!(single_pending:
        state([]), 1 => Unresolved(single!(1)));

    // ==================== FirstCompleted ====================

    test_try_future_resolve!(first_completed_none_ready:
        state([]), first_completed!(1, 2, 3)
        => Unresolved(first_completed!(1, 2, 3)));
    test_try_future_resolve!(first_completed_one_succeeded:
        state([success(2)]), first_completed!(1, 2, 3)
        => Resolved);
    // Resolves on any completion, even failure
    test_try_future_resolve!(first_completed_one_failed:
        state([failure(1)]), first_completed!(1, 2, 3)
        => Resolved);
    // first_completed(1, unknown(2)) — unknown(2) completes
    test_try_future_resolve!(first_completed_with_unknown_resolves:
        state([success(2)]), first_completed!(1, unknown!(2))
        => Resolved);
    // first_completed(unknown(all_completed(1, 2)), 3) — completing 3 resolves
    test_try_future_resolve!(first_completed_unknown_wrapping_combinator_resolves_on_leaf:
        state([success(3)]),
        first_completed!(unknown!(all_completed!(1, 2)), 3)
        => Resolved);
    // Completing 1 alone doesn't resolve: unknown(all_completed(1,2)) needs both
    test_try_future_resolve!(first_completed_unknown_wrapping_combinator_partial_inner:
        state([success(1)]),
        first_completed!(unknown!(all_completed!(1, 2)), 3)
        => Unresolved(first_completed!(unknown!(all_completed!(2)), 3)));
    // Completing 1 and 2 resolves
    test_try_future_resolve!(first_completed_unknown_wrapping_combinator_inner_done:
        state([success(1), success(2)]),
        first_completed!(unknown!(all_completed!(1, 2)), 3)
        => Resolved);
    // Completing just 1 is NOT enough
    test_try_future_resolve!(deep_unknown_not_prematurely_resolved:
        state([success(1)]),
        first_completed!(unknown!(all_completed!(1, unknown!(2))))
        => Unresolved(first_completed!(unknown!(all_completed!(unknown!(2))))));
    test_try_future_resolve!(deep_unknown_resolves_when_all_done:
        state([success(1), success(2)]),
        first_completed!(unknown!(all_completed!(1, unknown!(2))))
        => Resolved);

    // ==================== AllCompleted ====================

    test_try_future_resolve!(all_completed_none_ready:
        state([]), all_completed!(1, 2, 3)
        => Unresolved(all_completed!(1, 2, 3)));
    test_try_future_resolve!(all_completed_partial:
        state([success(1), failure(3)]), all_completed!(1, 2, 3)
        => Unresolved(all_completed!(2)));
    test_try_future_resolve!(all_completed_all_done:
        state([success(1), failure(2)]), all_completed!(1, 2)
        => Resolved);
    // Handle 1 completes but unknown(2) still pending
    test_try_future_resolve!(all_completed_with_unknown_partial:
        state([success(1)]), all_completed!(1, unknown!(2))
        => Unresolved(all_completed!(unknown!(2))));
    test_try_future_resolve!(all_completed_with_unknown_all_done:
        state([success(1), success(2)]), all_completed!(1, unknown!(2))
        => Resolved);

    // ==================== FirstSucceededOrAllFailed ====================

    test_try_future_resolve!(first_succeeded_or_all_failed_none_ready:
        state([]), first_succeeded_or_all_failed!(1, 2, 3)
        => Unresolved(first_succeeded_or_all_failed!(1, 2, 3)));
    test_try_future_resolve!(first_succeeded_or_all_failed_one_succeeded:
        state([success(2)]), first_succeeded_or_all_failed!(1, 2, 3)
        => Resolved);
    // swap_remove changes order
    test_try_future_resolve!(first_succeeded_or_all_failed_some_failed_some_pending:
        state([failure(1)]), first_succeeded_or_all_failed!(1, 2, 3)
        => Unresolved(first_succeeded_or_all_failed!(3, 2)));
    test_try_future_resolve!(first_succeeded_or_all_failed_all_failed:
        state([failure(1), failure(2)]), first_succeeded_or_all_failed!(1, 2)
        => Resolved);

    test_try_future_resolve!(fsaf_asff_unknown_success:
        state([success(3)]),
        first_succeeded_or_all_failed!(1, all_succeeded_or_first_failed!(2, unknown!(3)))
        => Resolved);
    test_try_future_resolve!(fsaf_asff_unknown_failure:
        state([failure(3)]),
        first_succeeded_or_all_failed!(1, all_succeeded_or_first_failed!(2, unknown!(3)))
        => Resolved);
    // 1 fails → fsaf prunes it, fsaf(2) still pending. 3 still pending.
    test_try_future_resolve!(nested_fsaf_asff_partial:
        state([failure(1)]),
        first_succeeded_or_all_failed!(1, all_succeeded_or_first_failed!(2, unknown!(3)))
        => Unresolved(first_succeeded_or_all_failed!(all_succeeded_or_first_failed!(2, unknown!(3)))));
    // fsaf(1, all_completed(2, unknown(3))) — deep extraction
    test_try_future_resolve!(fsaf_with_nested_unknown_in_all_completed:
        state([success(3)]),
        first_succeeded_or_all_failed!(1, all_completed!(2, unknown!(3)))
        => Resolved);
    // fsaf(1, unknown(asff(2, 3))) → unknown(1, asff(2, 3))
    test_try_future_resolve!(fsaf_unknown_asff_resolves_when_inner_done:
        state([success(2), success(3)]),
        first_succeeded_or_all_failed!(1, unknown!(all_succeeded_or_first_failed!(2, 3)))
        => Resolved);
    test_try_future_resolve!(fsaf_unknown_asff_inner_failure_resolves:
        state([failure(2)]),
        first_succeeded_or_all_failed!(1, unknown!(all_succeeded_or_first_failed!(2, 3)))
        => Resolved);
    test_try_future_resolve!(fsaf_unknown_asff_inner_partial:
        state([success(2)]),
        first_succeeded_or_all_failed!(1, unknown!(all_succeeded_or_first_failed!(2, 3)))
        => Unresolved(first_succeeded_or_all_failed!(1, unknown!(all_succeeded_or_first_failed!(3)))));

    // ==================== AllSucceededOrFirstFailed ====================

    test_try_future_resolve!(all_succeeded_or_first_failed_none_ready:
        state([]), all_succeeded_or_first_failed!(1, 2, 3)
        => Unresolved(all_succeeded_or_first_failed!(1, 2, 3)));
    test_try_future_resolve!(all_succeeded_or_first_failed_all_succeeded:
        state([success(1), success(2)]), all_succeeded_or_first_failed!(1, 2)
        => Resolved);
    test_try_future_resolve!(all_succeeded_or_first_failed_one_failed:
        state([failure(2)]), all_succeeded_or_first_failed!(1, 2, 3)
        => Resolved);
    // swap_remove changes order
    test_try_future_resolve!(all_succeeded_or_first_failed_some_succeeded_some_pending:
        state([success(1)]), all_succeeded_or_first_failed!(1, 2, 3)
        => Unresolved(all_succeeded_or_first_failed!(3, 2)));
    // Inner failure propagates up
    test_try_future_resolve!(promise_all_short_circuits_on_nested_failure:
        state([failure(2)]),
        all_succeeded_or_first_failed!(all_succeeded_or_first_failed!(1, 2), 3)
        => Resolved);

    // asff(1, unknown(2)) → unknown(1, 2). Failure of 2 wakes.
    test_try_future_resolve!(asff_with_unknown_shortcircuits:
        state([failure(2)]),
        all_succeeded_or_first_failed!(1, unknown!(2))
        => Resolved);
    test_try_future_resolve!(asff_unknown_fsaf_resolves_on_leaf:
        state([success(1)]),
        all_succeeded_or_first_failed!(1, unknown!(2, first_succeeded_or_all_failed!(3, 4)))
        => Unresolved(all_succeeded_or_first_failed!(unknown!(2, first_succeeded_or_all_failed!(3, 4)))));
    test_try_future_resolve!(asff_unknown_fsaf_resolves_on_inner_fsaf_success:
        state([success(3)]),
        all_succeeded_or_first_failed!(1, unknown!(2, first_succeeded_or_all_failed!(3, 4)))
        => Resolved);
    // 3 fails but 4 pending → fsaf pending → nothing AnyCompleted
    test_try_future_resolve!(asff_unknown_fsaf_failure_doesnt_resolve:
        state([failure(3)]),
        all_succeeded_or_first_failed!(1, unknown!(2, first_succeeded_or_all_failed!(3, 4)))
        => Unresolved(all_succeeded_or_first_failed!(1, unknown!(2, first_succeeded_or_all_failed!(4)))));
    // Both 3 and 4 fail → fsaf AnyCompleted → unknown wakes
    test_try_future_resolve!(asff_unknown_fsaf_all_inner_fail:
        state([failure(3), failure(4)]),
        all_succeeded_or_first_failed!(1, unknown!(2, first_succeeded_or_all_failed!(3, 4)))
        => Resolved);
    test_try_future_resolve!(asff_unknown_fsaf_pending:
        state([]),
        all_succeeded_or_first_failed!(1, unknown!(2, first_succeeded_or_all_failed!(3, 4)))
        => Unresolved(all_succeeded_or_first_failed!(1, unknown!(2, first_succeeded_or_all_failed!(3, 4)))));

    test_try_future_resolve!(asff_unknown_all_completed_with_unknown_partial_1:
        state([success(1)]),
        all_succeeded_or_first_failed!(1, unknown!(all_completed!(2, unknown!(3))))
        => Unresolved(all_succeeded_or_first_failed!(unknown!(all_completed!(2, unknown!(3))))));
    test_try_future_resolve!(asff_unknown_all_completed_with_unknown_partial_2:
        state([success(2)]),
        all_succeeded_or_first_failed!(1, unknown!(all_completed!(2, unknown!(3))))
        => Unresolved(all_succeeded_or_first_failed!(1, unknown!(all_completed!(unknown!(3))))));
    test_try_future_resolve!(asff_unknown_all_completed_with_unknown_shortcircuits_failure:
        state([failure(1)]),
        all_succeeded_or_first_failed!(1, unknown!(all_completed!(2, unknown!(3))))
        => Resolved);
    test_try_future_resolve!(asff_unknown_all_completed_with_unknown_all_done:
        state([success(2), success(3)]),
        all_succeeded_or_first_failed!(1, unknown!(all_completed!(2, unknown!(3))))
        => Resolved);

    test_try_future_resolve!(asff_with_nested_first_completed:
        state([failure(2)]),
        all_succeeded_or_first_failed!(first_completed!(1, 2), first_completed!(3, 4))
        => Resolved);

    test_try_future_resolve!(asff_with_nested_all_completed:
        state([failure(1), failure(2)]),
        all_succeeded_or_first_failed!(all_completed!(1, 2), all_completed!(3, 4))
         => Unresolved(all_succeeded_or_first_failed!(all_completed!(3, 4))));
    test_try_future_resolve!(asff_with_nested_all_completed_only_one_resolved:
        state([failure(1)]),
        all_succeeded_or_first_failed!(all_completed!(1, 2), all_completed!(3, 4))
         => Unresolved(all_succeeded_or_first_failed!(all_completed!(2), all_completed!(3, 4))));

    // ==================== Unknown ====================

    test_try_future_resolve!(unknown_none_ready:
        state([]), unknown!(1, 2)
        => Unresolved(unknown!(1, 2)));
    test_try_future_resolve!(unknown_one_ready:
        state([success(2)]), unknown!(1, 2)
        => Resolved);

    // ==================== Nested combinators ====================

    test_try_future_resolve!(nested_all_inside_first_completed:
        state([success(3)]), first_completed!(all_completed!(1, 2), 3)
        => Resolved);
    test_try_future_resolve!(nested_first_completed_inside_all_partial:
        state([success(1)]),
        all_completed!(first_completed!(1, 2), first_completed!(3, 4))
        => Resolved);
    test_try_future_resolve!(nested_first_completed_inside_all_complete:
        state([success(1), success(4)]),
        all_completed!(first_completed!(1, 2), first_completed!(3, 4))
        => Resolved);
    test_try_future_resolve!(nested_asff_inside_all_partial:
        state([failure(1)]),
        all_completed!(all_succeeded_or_first_failed!(1, 2), first_completed!(3, 4))
        => Resolved);
    test_try_future_resolve!(nested_fsaf_inside_all_partial:
        state([success(1)]),
        all_completed!(first_succeeded_or_all_failed!(1, 2), first_completed!(3, 4))
        => Resolved);

    // ==================== Duplicated leaves and subtrees ====================

    test_try_future_resolve!(duplicated_leaf_in_all_completed:
        state([success(1)]), all_completed!(1, 1)
        => Resolved);
    test_try_future_resolve!(duplicated_leaf_in_first_completed:
        state([success(1)]), first_completed!(1, 1, 2)
        => Resolved);
    test_try_future_resolve!(duplicated_leaf_failure_in_promise_all:
        state([failure(1)]), all_succeeded_or_first_failed!(1, 1, 2)
        => Resolved);
    test_try_future_resolve!(duplicated_leaf_success_in_promise_any:
        state([success(1)]), first_succeeded_or_all_failed!(1, 1)
        => Resolved);
    test_try_future_resolve!(duplicated_leaf_across_nested_combinators:
        state([success(1)]),
        all_completed!(first_completed!(1, 2), first_completed!(1, 3))
        => Resolved);
    test_try_future_resolve!(duplicated_subtree_all_succeeded:
        state([success(1), success(2)]),
        all_completed!(all_succeeded_or_first_failed!(1, 2), all_succeeded_or_first_failed!(1, 2))
        => Resolved);
    test_try_future_resolve!(duplicated_subtree_with_failure:
        state([failure(1)]),
        all_completed!(all_succeeded_or_first_failed!(1, 2), all_succeeded_or_first_failed!(1, 2))
        => Resolved);
    test_try_future_resolve!(duplicated_leaf_with_unknown_in_all_completed:
        state([success(1)]),
        all_completed!(1, unknown!(1, 2))
        => Resolved);
    test_try_future_resolve!(duplicated_leaf_partial_resolution:
        state([success(1)]), all_completed!(1, 2, 1)
        => Unresolved(all_completed!(2)));

    // ==================== Resolvable by run acks ====================

    test_try_future_resolve!(run_ack_single:
        state_with_run_acks([], [success(1)]), 1
        => ResolvedByAcks(single!(1)));
    test_try_future_resolve!(run_ack_single_failure:
        state_with_run_acks([], [failure(1)]), 1
        => ResolvedByAcks(single!(1)));
    test_try_future_resolve!(run_ack_single_other_run:
        state_with_run_acks([], [success(2)]), 1
        => Unresolved(single!(1)));
    test_try_future_resolve!(run_ack_first_completed:
        state_with_run_acks([], [success(2)]), first_completed!(1, 2)
        => ResolvedByAcks(first_completed!(1, 2)));
    test_try_future_resolve!(run_ack_unknown:
        state_with_run_acks([], [failure(2)]), unknown!(1, 2)
        => ResolvedByAcks(unknown!(1, 2)));
    test_try_future_resolve!(run_ack_all_completed_partial:
        state_with_run_acks([], [success(1)]), all_completed!(1, 2)
        => Unresolved(all_completed!(1, 2)));
    test_try_future_resolve!(run_ack_all_completed_all_runs:
        state_with_run_acks([], [success(1), failure(2)]), all_completed!(1, 2)
        => ResolvedByAcks(all_completed!(1, 2)));
    // 1 completed now gets trimmed (swap_remove changes order), 2 waits for the ack, 3 pending
    test_try_future_resolve!(run_ack_all_completed_mixed_ready_and_run:
        state_with_run_acks([success(1)], [success(2)]), all_completed!(1, 2, 3)
        => Unresolved(all_completed!(3, 2)));
    test_try_future_resolve!(run_ack_all_completed_ready_and_run:
        state_with_run_acks([success(1)], [success(2)]), all_completed!(1, 2)
        => ResolvedByAcks(all_completed!(2)));
    test_try_future_resolve!(run_ack_fsaf_run_success:
        state_with_run_acks([], [success(2)]), first_succeeded_or_all_failed!(1, 2)
        => ResolvedByAcks(first_succeeded_or_all_failed!(1, 2)));
    test_try_future_resolve!(run_ack_fsaf_run_failure:
        state_with_run_acks([], [failure(2)]), first_succeeded_or_all_failed!(1, 2)
        => Unresolved(first_succeeded_or_all_failed!(1, 2)));
    test_try_future_resolve!(run_ack_fsaf_all_failed:
        state_with_run_acks([failure(1)], [failure(2)]), first_succeeded_or_all_failed!(1, 2)
        => ResolvedByAcks(first_succeeded_or_all_failed!(2)));
    test_try_future_resolve!(run_ack_asff_run_failure:
        state_with_run_acks([], [failure(2)]), all_succeeded_or_first_failed!(1, 2)
        => ResolvedByAcks(all_succeeded_or_first_failed!(1, 2)));
    test_try_future_resolve!(run_ack_asff_run_success:
        state_with_run_acks([], [success(2)]), all_succeeded_or_first_failed!(1, 2)
        => Unresolved(all_succeeded_or_first_failed!(1, 2)));
    test_try_future_resolve!(run_ack_asff_all_succeeded:
        state_with_run_acks([success(1)], [success(2)]), all_succeeded_or_first_failed!(1, 2)
        => ResolvedByAcks(all_succeeded_or_first_failed!(2)));
    test_try_future_resolve!(run_ack_nested:
        state_with_run_acks([], [success(3)]),
        all_completed!(first_completed!(1, 3), first_succeeded_or_all_failed!(2, 3))
        => ResolvedByAcks(all_completed!(first_completed!(1, 3), first_succeeded_or_all_failed!(2, 3))));
    test_try_future_resolve!(run_ack_nested_partial:
        state_with_run_acks([], [success(3)]),
        all_completed!(first_completed!(1, 3), first_succeeded_or_all_failed!(2, 4))
        => Unresolved(all_completed!(first_completed!(1, 3), first_succeeded_or_all_failed!(2, 4))));

    // ==================== Conversions to protocol future type ====================

    test_convert_unresolved_future!(single_completion:
        handles([(1, NotificationId::CompletionId(1))]),
        1
        => pat!(Future {
            waiting_completions: eq(&[1]),
            waiting_signals: empty(),
            waiting_named_signals: empty(),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    test_convert_unresolved_future!(single_signal:
        handles([(1, NotificationId::SignalId(17))]),
        1
        => pat!(Future {
            waiting_completions: empty(),
            waiting_signals: eq(&[17]),
            waiting_named_signals: empty(),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    test_convert_unresolved_future!(single_named_signal:
        handles([(1, NotificationId::SignalName("foo".to_string()))]),
        1
        => pat!(Future {
            waiting_completions: empty(),
            waiting_signals: empty(),
            waiting_named_signals: eq(&["foo".to_string()]),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    // first_completed(1, 2) — both are completions, flattened into waiting_completions
    test_convert_unresolved_future!(first_completed_flat:
        handles([(1, NotificationId::CompletionId(1)), (2, NotificationId::CompletionId(2))]),
        first_completed!(1, 2)
        => pat!(Future {
            waiting_completions: unordered_elements_are![eq(1), eq(2)],
            waiting_signals: empty(),
            waiting_named_signals: empty(),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    // first_completed(completion, signal) — mixed types flattened
    test_convert_unresolved_future!(first_completed_mixed:
        handles([(1, NotificationId::CompletionId(1)), (2, NotificationId::SignalId(5))]),
        first_completed!(1, 2)
        => pat!(Future {
            waiting_completions: eq(&[1]),
            waiting_signals: eq(&[5]),
            waiting_named_signals: empty(),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    // all_completed(1, 2)
    test_convert_unresolved_future!(all_completed_flat:
        handles([(1, NotificationId::CompletionId(1)), (2, NotificationId::CompletionId(2))]),
        all_completed!(1, 2)
        => pat!(Future {
            waiting_completions: unordered_elements_are![eq(1), eq(2)],
            waiting_signals: empty(),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::AllCompleted as i32)
        })
    );

    // fsaf(1, 2)
    test_convert_unresolved_future!(fsaf_flat:
        handles([(1, NotificationId::CompletionId(1)), (2, NotificationId::CompletionId(2))]),
        first_succeeded_or_all_failed!(1, 2)
        => pat!(Future {
            waiting_completions: unordered_elements_are![eq(1), eq(2)],
            waiting_signals: empty(),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::FirstSucceededOrAllFailed as i32)
        })
    );

    // asff(1, 2)
    test_convert_unresolved_future!(asff_flat:
        handles([(1, NotificationId::CompletionId(1)), (2, NotificationId::CompletionId(2))]),
        all_succeeded_or_first_failed!(1, 2)
        => pat!(Future {
            waiting_completions: unordered_elements_are![eq(1), eq(2)],
            waiting_signals: empty(),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::AllSucceededOrFirstFailed as i32)
        })
    );

    // unknown(1, 2) — Unknown has no combinator_type, children flattened
    test_convert_unresolved_future!(unknown_flat:
        handles([(1, NotificationId::CompletionId(1)), (2, NotificationId::SignalId(5))]),
        unknown!(1, 2)
        => pat!(Future {
            waiting_completions: eq(&[1]),
            waiting_signals: eq(&[5]),
            nested_futures: empty(),
            combinator_type: eq(CombinatorType::Unknown as i32)
        })
    );

    // first_completed(1, all_completed(2, 3)) — nested combinator becomes nested Future
    test_convert_unresolved_future!(nested_combinator:
        handles([
            (1, NotificationId::CompletionId(1)),
            (2, NotificationId::CompletionId(2)),
            (3, NotificationId::CompletionId(3))
        ]),
        first_completed!(1, all_completed!(2, 3))
        => pat!(Future {
            waiting_completions: eq(&[1]),
            waiting_signals: empty(),
            nested_futures: elements_are![pat!(Future {
                waiting_completions: unordered_elements_are![eq(2), eq(3)],
                nested_futures: empty(),
                combinator_type: eq(CombinatorType::AllCompleted as i32)
            })],
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    // first_completed(unknown(1, 2), 3) — unknown child preserved as nested Future
    test_convert_unresolved_future!(unknown_child_nested:
        handles([
            (1, NotificationId::CompletionId(1)),
            (2, NotificationId::CompletionId(2)),
            (3, NotificationId::CompletionId(3))
        ]),
        first_completed!(unknown!(1, 2), 3)
        => pat!(Future {
            waiting_completions: eq(&[3]),
            waiting_signals: empty(),
            nested_futures: elements_are![pat!(Future {
                waiting_completions: unordered_elements_are![eq(1), eq(2)],
                combinator_type: eq(CombinatorType::Unknown as i32)
            })],
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    // first_completed(unknown(all_completed(1, 2)), 3) — unknown wrapping combinator:
    // unknown becomes nested Future, all_completed nested inside it
    test_convert_unresolved_future!(unknown_wrapping_combinator:
        handles([
            (1, NotificationId::CompletionId(1)),
            (2, NotificationId::CompletionId(2)),
            (3, NotificationId::CompletionId(3))
        ]),
        first_completed!(unknown!(all_completed!(1, 2)), 3)
        => pat!(Future {
            waiting_completions: eq(&[3]),
            waiting_signals: empty(),
            nested_futures: elements_are![pat!(Future {
                waiting_completions: empty(),
                nested_futures: elements_are![pat!(Future {
                    waiting_completions: unordered_elements_are![eq(1), eq(2)],
                    combinator_type: eq(CombinatorType::AllCompleted as i32)
                })],
                combinator_type: eq(CombinatorType::Unknown as i32)
            })],
            combinator_type: eq(CombinatorType::FirstCompleted as i32)
        })
    );

    // unknown(fsaf(1, 2), 3) — root unknown: fsaf nested, 3 inlined (Single)
    test_convert_unresolved_future!(unknown_root_with_nested_combinator:
        handles([
            (1, NotificationId::CompletionId(1)),
            (2, NotificationId::CompletionId(2)),
            (3, NotificationId::SignalId(5))
        ]),
        unknown!(first_succeeded_or_all_failed!(1, 2), 3)
        => pat!(Future {
            waiting_completions: empty(),
            waiting_signals: eq(&[5]),
            nested_futures: elements_are![pat!(Future {
                waiting_completions: unordered_elements_are![eq(1), eq(2)],
                combinator_type: eq(CombinatorType::FirstSucceededOrAllFailed as i32)
            })],
            combinator_type: eq(CombinatorType::Unknown as i32)
        })
    );

    // all_completed(1, unknown(2)) — unknown child preserved as nested Future
    test_convert_unresolved_future!(all_completed_with_unknown_child:
        handles([
            (1, NotificationId::CompletionId(1)),
            (2, NotificationId::SignalId(17))
        ]),
        all_completed!(1, unknown!(2))
        => pat!(Future {
            waiting_completions: eq(&[1]),
            waiting_signals: empty(),
            nested_futures: elements_are![pat!(Future {
                waiting_signals: eq(&[17]),
                combinator_type: eq(CombinatorType::Unknown as i32)
            })],
            combinator_type: eq(CombinatorType::AllCompleted as i32)
        })
    );

    // --- Repeated deliveries of the same id ---

    fn signal_delivery_state(
        signal_delivery: SignalDelivery,
        id: NotificationId,
        values: &[&'static [u8]],
    ) -> (AsyncResultsState, NotificationHandle) {
        let mut state = AsyncResultsState::new(signal_delivery);
        let handle = state.create_handle_mapping(id.clone());
        for v in values {
            state.enqueue(Notification {
                id: id.clone(),
                result: NotificationResult::Value(Bytes::from_static(v).into()),
            });
        }
        // Drain to_process into ready
        while state.pop_notification_queue() {}
        (state, handle)
    }

    fn value(v: &'static [u8]) -> NotificationResult {
        NotificationResult::Value(Bytes::from_static(v).into())
    }

    #[test]
    fn queued_signal_deliveries_are_taken_in_order() {
        let (mut state, h1) = signal_delivery_state(
            SignalDelivery::Queued,
            NotificationId::SignalName("a".to_owned()),
            &[b"1", b"2"],
        );
        assert_eq!(state.copy_handle(h1), Some(value(b"1")));
        assert_eq!(state.take_handle(h1), Some(value(b"1")));

        let h2 = state.create_handle_mapping(NotificationId::SignalName("a".to_owned()));
        assert!(state.is_handle_completed(h2));
        assert_eq!(state.take_handle(h2), Some(value(b"2")));

        let h3 = state.create_handle_mapping(NotificationId::SignalName("a".to_owned()));
        assert!(!state.is_handle_completed(h3));
        assert!(state.ready.is_empty());
    }

    #[test]
    fn overwrite_signal_deliveries_keep_the_last() {
        let (mut state, h1) = signal_delivery_state(
            SignalDelivery::Overwrite,
            NotificationId::SignalName("a".to_owned()),
            &[b"1", b"2"],
        );
        assert_eq!(state.take_handle(h1), Some(value(b"2")));

        let h2 = state.create_handle_mapping(NotificationId::SignalName("a".to_owned()));
        assert!(!state.is_handle_completed(h2));
    }

    #[test]
    fn queued_does_not_apply_to_completion_ids() {
        let (mut state, h1) = signal_delivery_state(
            SignalDelivery::Queued,
            NotificationId::CompletionId(1),
            &[b"1", b"2"],
        );
        assert_eq!(state.take_handle(h1), Some(value(b"2")));
        assert!(state.ready.is_empty());
    }
}
