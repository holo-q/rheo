//! Broadcast bus. One `tokio::sync::broadcast` channel; subscribers tail it.
//! Capacity is generous (1024) — slow subscribers will lag and get a `Lagged`
//! error; we treat that as their problem (drop the connection).

use rheo_protocol::{Event, TopologyEvent};
use tokio::sync::broadcast;

#[derive(Debug, Clone)]
pub enum BusEvent {
    Job(Event),
    Topology(TopologyEvent),
}

#[derive(Clone)]
pub struct EventBus {
    sender: broadcast::Sender<BusEvent>,
}

impl EventBus {
    pub fn new() -> Self {
        let (sender, _) = broadcast::channel(1024);
        Self { sender }
    }

    pub fn emit(&self, event: Event) {
        // Errors here mean zero subscribers — fine, events are fire-and-forget.
        let _ = self.sender.send(BusEvent::Job(event));
    }

    pub fn emit_topology(&self, event: TopologyEvent) {
        let _ = self.sender.send(BusEvent::Topology(event));
    }

    pub fn subscribe(&self) -> broadcast::Receiver<BusEvent> {
        self.sender.subscribe()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}
