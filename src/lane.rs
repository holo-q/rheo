//! Lane state — who holds it, who's waiting. Held under the admission engine's
//! mutex; never accessed from a free task. Wait queue is a VecDeque so head
//! ordering is FIFO (focus jobs jump the queue via `prepend_focus`).

use std::collections::VecDeque;

use rheo_protocol::ClaimMode;

#[derive(Debug, Clone)]
pub struct Holder {
    pub jid: String,
    pub lease_id: String,
    pub mode: ClaimMode,
}

#[derive(Debug, Default)]
pub struct LaneState {
    /// `None` = lane is idle. Multiple `Holder`s with `Shared` mode coexist;
    /// otherwise the vec is a single Exclusive entry.
    pub holders: Vec<Holder>,
    pub waiting: VecDeque<String>,
}

impl LaneState {
    pub fn is_idle(&self) -> bool {
        self.holders.is_empty()
    }

    pub fn can_admit(&self, mode: ClaimMode) -> bool {
        match (self.holders.first().map(|h| h.mode), mode) {
            (None, _) => true,
            (Some(ClaimMode::Shared), ClaimMode::Shared) => true,
            _ => false,
        }
    }

    pub fn enqueue_back(&mut self, jid: String) {
        if !self.waiting.iter().any(|j| j == &jid) {
            self.waiting.push_back(jid);
        }
    }

    pub fn prepend_focus(&mut self, jid: String) {
        if !self.waiting.iter().any(|j| j == &jid) {
            self.waiting.push_front(jid);
        }
    }

    pub fn dequeue(&mut self, jid: &str) {
        self.waiting.retain(|j| j != jid);
    }
}
