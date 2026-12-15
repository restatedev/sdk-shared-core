use crate::explicit_recovery::StateScope;
use bytes::Bytes;
use std::collections::HashMap;

pub(crate) enum LocalGet {
    /// Not known here: the VM asks the runtime, which sees the attempt's own writes (G6).
    Unknown,
    Absent,
    Value(Bytes),
}

pub(crate) enum LocalGetKeys {
    Unknown,
    Keys(Vec<String>),
}

#[derive(Debug)]
enum Entry {
    Value(Bytes),
    /// The key has no value: preloaded so, or cleared by this attempt.
    Absent,
    /// This attempt wrote a value the VM did not keep.
    Written,
}

/// A change this attempt makes to a scope.
#[derive(Debug)]
pub(crate) enum StateOp {
    Set(StateScope, String, Bytes),
    Clear(StateScope, String),
    ClearAll(StateScope),
}

#[derive(Debug)]
struct ScopeState {
    /// Whether keys not in `entries` may have a value.
    is_partial: bool,
    entries: HashMap<String, Entry>,
}

impl ScopeState {
    fn get(&self, key: &str) -> LocalGet {
        match self.entries.get(key) {
            Some(Entry::Value(value)) => LocalGet::Value(value.clone()),
            Some(Entry::Absent) => LocalGet::Absent,
            Some(Entry::Written) => LocalGet::Unknown,
            None if self.is_partial => LocalGet::Unknown,
            None => LocalGet::Absent,
        }
    }

    fn get_keys(&self) -> LocalGetKeys {
        if self.is_partial {
            return LocalGetKeys::Unknown;
        }
        let mut keys: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, entry)| !matches!(entry, Entry::Absent))
            .map(|(key, _)| key.clone())
            .collect();
        keys.sort();
        LocalGetKeys::Keys(keys)
    }
}

/// Whether the start message preloaded only part of each scope.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PartialScopes {
    pub(crate) user_object: bool,
    pub(crate) system_object: bool,
    pub(crate) user_invocation: bool,
    pub(crate) system_invocation: bool,
}

/// The state known without asking the runtime, by state key (a scope, and a key in it): what
/// the start message preloaded, and what this attempt wrote since, as far as it was kept.
#[derive(Debug)]
pub(crate) struct LocalState {
    user_object: ScopeState,
    system_object: ScopeState,
    user_invocation: ScopeState,
    system_invocation: ScopeState,
}

impl LocalState {
    /// `preloaded`: each state key with its value, or `None` when it is known to have none.
    pub(crate) fn new(
        preloaded: Vec<(StateScope, String, Option<Bytes>)>,
        partial: PartialScopes,
    ) -> Self {
        let scope_state = |is_partial| ScopeState {
            is_partial,
            entries: Default::default(),
        };
        let mut this = Self {
            user_object: scope_state(partial.user_object),
            system_object: scope_state(partial.system_object),
            user_invocation: scope_state(partial.user_invocation),
            system_invocation: scope_state(partial.system_invocation),
        };
        for (scope, key, value) in preloaded {
            this.scope_mut(scope).entries.insert(
                key,
                match value {
                    Some(value) => Entry::Value(value),
                    None => Entry::Absent,
                },
            );
        }
        this
    }

    fn scope(&self, scope: StateScope) -> &ScopeState {
        match scope {
            StateScope::UserObject => &self.user_object,
            StateScope::SystemObject => &self.system_object,
            StateScope::UserInvocation => &self.user_invocation,
            StateScope::SystemInvocation => &self.system_invocation,
        }
    }

    fn scope_mut(&mut self, scope: StateScope) -> &mut ScopeState {
        match scope {
            StateScope::UserObject => &mut self.user_object,
            StateScope::SystemObject => &mut self.system_object,
            StateScope::UserInvocation => &mut self.user_invocation,
            StateScope::SystemInvocation => &mut self.system_invocation,
        }
    }

    pub(crate) fn get(&self, scope: StateScope, key: &str) -> LocalGet {
        self.scope(scope).get(key)
    }

    pub(crate) fn get_keys(&self, scope: StateScope) -> LocalGetKeys {
        self.scope(scope).get_keys()
    }

    /// Apply a change the attempt sent. A value larger than `keep_up_to` is not kept.
    pub(crate) fn apply(&mut self, op: StateOp, keep_up_to: usize) {
        match op {
            StateOp::Set(scope, key, value) => {
                let scope = self.scope_mut(scope);
                if value.len() <= keep_up_to {
                    scope.entries.insert(key, Entry::Value(value));
                } else if scope.is_partial {
                    // A key that is not there is asked for anyway: nothing to remember.
                    scope.entries.remove(&key);
                } else {
                    scope.entries.insert(key, Entry::Written);
                }
            }
            StateOp::Clear(scope, key) => {
                let scope = self.scope_mut(scope);
                if scope.is_partial {
                    scope.entries.insert(key, Entry::Absent);
                } else {
                    scope.entries.remove(&key);
                }
            }
            StateOp::ClearAll(scope) => {
                let scope = self.scope_mut(scope);
                scope.entries.clear();
                scope.is_partial = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clear_on_complete_scope_removes_entry_without_tombstone() {
        let mut state = LocalState::new(
            vec![],
            PartialScopes {
                user_object: false,
                user_invocation: true,
                ..PartialScopes::default()
            },
        );
        state.apply(
            StateOp::Set(
                StateScope::UserObject,
                "k1".to_owned(),
                Bytes::from_static(b"v"),
            ),
            1024,
        );
        state.apply(
            StateOp::Clear(StateScope::UserObject, "k1".to_owned()),
            1024,
        );
        assert!(state.user_object.entries.is_empty());
        assert!(matches!(
            state.get(StateScope::UserObject, "k1"),
            LocalGet::Absent
        ));

        state.apply(
            StateOp::Clear(StateScope::UserInvocation, "k2".to_owned()),
            1024,
        );
        assert_eq!(state.user_invocation.entries.len(), 1);
        assert!(matches!(
            state.get(StateScope::UserInvocation, "k2"),
            LocalGet::Absent
        ));
    }

    #[test]
    fn scopes_are_apart() {
        let mut state = LocalState::new(
            vec![
                (
                    StateScope::UserObject,
                    "k".to_owned(),
                    Some(Bytes::from_static(b"user")),
                ),
                (
                    StateScope::SystemObject,
                    "k".to_owned(),
                    Some(Bytes::from_static(b"system")),
                ),
            ],
            PartialScopes {
                user_object: true,
                system_object: false,
                user_invocation: true,
                system_invocation: false,
            },
        );
        assert!(matches!(
            state.get(StateScope::UserObject, "k"),
            LocalGet::Value(v) if v == "user"
        ));
        assert!(matches!(
            state.get(StateScope::SystemObject, "k"),
            LocalGet::Value(v) if v == "system"
        ));
        // Partial: not known. Complete: known to have no value.
        assert!(matches!(
            state.get(StateScope::UserInvocation, "k"),
            LocalGet::Unknown
        ));
        assert!(matches!(
            state.get(StateScope::SystemInvocation, "k"),
            LocalGet::Absent
        ));

        state.apply(StateOp::ClearAll(StateScope::SystemObject), 1024);
        assert!(matches!(
            state.get(StateScope::SystemObject, "k"),
            LocalGet::Absent
        ));
        assert!(matches!(
            state.get(StateScope::UserObject, "k"),
            LocalGet::Value(v) if v == "user"
        ));
    }
}
