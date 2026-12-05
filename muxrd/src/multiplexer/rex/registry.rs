//! Stable numeric ids for Rex's string ids.
//!
//! muxrd speaks numeric ids on the wire: a pane is a `PaneRef { id: u32 }` and
//! a tab a `TabSnapshot.tab_id: u64`. Rex names blocks and windows by string
//! ids (`block:<uuid>`, `window:<uuid>`) that never change and are never
//! reused. [`IdRegistry`] hands each one a number the first time it is seen
//! and keeps it for as long as muxrd runs, so the id a client read from a
//! layout round-trips to the same block or window in a later action.
//!
//! Each entry also records the session the block or window was last seen in.
//! Rex ids are server-wide, so the backend checks that a client-supplied id
//! belongs to the session the request names before it calls Rex; a later
//! sighting in another session (`session.transfer_window`) moves the record.
//!
//! Entries are never pruned and numbers are never reused: a stale id a client
//! still holds resolves to its old block (which Rex then reports gone), never
//! to a newer one. Numbers start at 1 so a real id is never proto3's unset 0.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// A Rex id, the session it was last seen in, and its assigned number.
#[derive(Debug)]
struct Inner {
    next: u64,
    max: u64,
    by_rex: HashMap<String, u64>,
    by_num: HashMap<u64, Entry>,
}

#[derive(Debug, Clone)]
struct Entry {
    rex_id: String,
    session_id: String,
}

/// A thread-safe, bidirectional `number <-> Rex id` map.
#[derive(Debug)]
pub struct IdRegistry {
    inner: Mutex<Inner>,
}

impl IdRegistry {
    fn with_max(max: u64) -> Self {
        Self {
            inner: Mutex::new(Inner {
                next: 1,
                max,
                by_rex: HashMap::new(),
                by_num: HashMap::new(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The number for `rex_id`, assigned on first sight, recording
    /// `session_id` as where it now lives.
    fn assign(&self, rex_id: &str, session_id: &str) -> u64 {
        let mut inner = self.lock();
        if let Some(&num) = inner.by_rex.get(rex_id) {
            if let Some(entry) = inner.by_num.get_mut(&num)
                && entry.session_id != session_id
            {
                entry.session_id = session_id.to_owned();
            }
            return num;
        }
        let num = inner.next;
        if num < inner.max {
            inner.next += 1;
        } else {
            // Unreachable in practice (2^32 distinct blocks). Pinning at the
            // maximum would alias two ids, so log loudly.
            log::error!("rex id registry exhausted at {num}");
        }
        inner.by_rex.insert(rex_id.to_owned(), num);
        inner.by_num.insert(
            num,
            Entry {
                rex_id: rex_id.to_owned(),
                session_id: session_id.to_owned(),
            },
        );
        num
    }

    fn lookup(&self, num: u64) -> Option<(String, String)> {
        self.lock()
            .by_num
            .get(&num)
            .map(|e| (e.rex_id.clone(), e.session_id.clone()))
    }

    #[cfg(test)]
    fn number_of(&self, rex_id: &str) -> Option<u64> {
        self.lock().by_rex.get(rex_id).copied()
    }
}

/// Block id (`block:<uuid>`) to pane id (`u32`).
#[derive(Debug)]
pub struct BlockRegistry(IdRegistry);

impl Default for BlockRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockRegistry {
    pub fn new() -> Self {
        Self(IdRegistry::with_max(u64::from(u32::MAX)))
    }

    /// The pane id for `block_id`, assigned on first sight; records that the
    /// block lives in `session_id`.
    pub fn assign(&self, block_id: &str, session_id: &str) -> u32 {
        // `with_max(u32::MAX)` keeps every number within u32.
        u32::try_from(self.0.assign(block_id, session_id)).unwrap_or(u32::MAX)
    }

    /// `(block_id, session_id)` for a pane id, if it was ever assigned.
    pub fn lookup(&self, pane: u32) -> Option<(String, String)> {
        self.0.lookup(u64::from(pane))
    }

    /// The pane id already assigned to `block_id`, without assigning one.
    #[cfg(test)]
    pub fn pane_of(&self, block_id: &str) -> Option<u32> {
        self.0
            .number_of(block_id)
            .and_then(|n| u32::try_from(n).ok())
    }
}

/// Window id (`window:<uuid>`) to tab id (`u64`).
#[derive(Debug)]
pub struct WindowRegistry(IdRegistry);

impl Default for WindowRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl WindowRegistry {
    pub fn new() -> Self {
        Self(IdRegistry::with_max(u64::MAX))
    }

    /// The tab id for `window_id`, assigned on first sight; records that the
    /// window lives in `session_id`.
    pub fn assign(&self, window_id: &str, session_id: &str) -> u64 {
        self.0.assign(window_id, session_id)
    }

    /// `(window_id, session_id)` for a tab id, if it was ever assigned.
    pub fn lookup(&self, tab: u64) -> Option<(String, String)> {
        self.0.lookup(tab)
    }

    /// The tab id already assigned to `window_id`, without assigning one.
    #[cfg(test)]
    pub fn tab_of(&self, window_id: &str) -> Option<u64> {
        self.0.number_of(window_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn ids_start_at_one_and_are_stable() {
        let blocks = BlockRegistry::new();
        assert_eq!(blocks.assign("block:a", "session:s"), 1);
        assert_eq!(blocks.assign("block:b", "session:s"), 2);
        assert_eq!(blocks.assign("block:a", "session:s"), 1);
        assert_eq!(
            blocks.lookup(2),
            Some(("block:b".into(), "session:s".into()))
        );
        assert_eq!(blocks.pane_of("block:a"), Some(1));
        assert_eq!(blocks.pane_of("block:z"), None);
        assert_eq!(blocks.lookup(99), None);

        let windows = WindowRegistry::new();
        assert_eq!(windows.assign("window:a", "session:s"), 1);
        assert_eq!(windows.assign("window:b", "session:t"), 2);
        assert_eq!(windows.assign("window:a", "session:s"), 1);
        assert_eq!(
            windows.lookup(2),
            Some(("window:b".into(), "session:t".into()))
        );
        assert_eq!(windows.tab_of("window:b"), Some(2));
    }

    #[test]
    fn a_later_sighting_in_another_session_moves_the_record_not_the_id() {
        let windows = WindowRegistry::new();
        let id = windows.assign("window:w", "session:one");
        assert_eq!(windows.assign("window:w", "session:two"), id);
        assert_eq!(windows.lookup(id).unwrap().1, "session:two");
    }

    #[test]
    fn concurrent_assigns_never_collide() {
        let blocks = Arc::new(BlockRegistry::new());
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let blocks = Arc::clone(&blocks);
                thread::spawn(move || {
                    (0..200)
                        .map(|i| {
                            // Half the ids are shared between threads.
                            let id = if i % 2 == 0 {
                                format!("block:shared-{i}")
                            } else {
                                format!("block:{t}-{i}")
                            };
                            (id.clone(), blocks.assign(&id, "session:s"))
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut by_id = std::collections::HashMap::new();
        for h in handles {
            for (rex, num) in h.join().unwrap() {
                let prev = by_id.insert(rex.clone(), num);
                assert!(prev.is_none() || prev == Some(num), "{rex} changed id");
            }
        }
        let nums: HashSet<u32> = by_id.values().copied().collect();
        assert_eq!(nums.len(), by_id.len(), "two Rex ids share a number");
        for (rex, num) in &by_id {
            assert_eq!(blocks.lookup(*num).unwrap().0, *rex);
        }
    }
}
