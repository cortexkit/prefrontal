//! Memory-only display batching and harness_v1 stream frame types.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use prefrontal_core::harness::PublicEvent;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DisplayPartType {
    Text,
    Reasoning,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisplayDeltaIngress {
    pub session_id: String,
    pub message_id: String,
    pub delta_text: String,
    pub part_type: DisplayPartType,
    pub flush: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisplayChunk {
    pub session_id: String,
    pub message_id: String,
    pub chunk: String,
    pub part_type: DisplayPartType,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DisplayStreamFrame {
    Display {
        #[serde(rename = "sessionID")]
        session_id: String,
        #[serde(rename = "messageID")]
        message_id: String,
        chunk: String,
        #[serde(rename = "partType")]
        part_type: DisplayPartType,
    },
    DisplayGap,
    DisplayEnd,
}

impl From<DisplayChunk> for DisplayStreamFrame {
    fn from(value: DisplayChunk) -> Self {
        Self::Display {
            session_id: value.session_id,
            message_id: value.message_id,
            chunk: value.chunk,
            part_type: value.part_type,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum HarnessV1StreamEvent {
    Projection(PublicEvent),
    Display(DisplayStreamFrame),
}
prefrontal_core::held_bytes!(serialized: HarnessV1StreamEvent);

/// A display frame stamped by the memory-only polling ring.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SequencedDisplayFrame {
    pub seq: u64,
    pub frame: DisplayStreamFrame,
}
prefrontal_core::held_bytes!(serialized: SequencedDisplayFrame);

/// Why a display read cannot offer a cursor or current display state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DisplayReadAbsent {
    NoRingAttached,
    RingQuiet,
}

/// The oldest retained display sequence after a polling cursor falls behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DisplayWindowExpired {
    #[serde(rename = "oldestSeq")]
    pub oldest_seq: u64,
}

/// Read-only reply from the display polling ring.
///
/// `frame` is a cold-read baseline with the current accumulated display text.
/// Incremental reads carry the original coalesced frames, while an expired cursor
/// deliberately omits `frames` so a consumer cannot mistake a partial window for
/// a contiguous stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum DisplayReadReply {
    Absent {
        absent: DisplayReadAbsent,
    },
    Baseline {
        seq: u64,
        frame: DisplayStreamFrame,
    },
    Incremental {
        seq: u64,
        frames: Vec<SequencedDisplayFrame>,
    },
    Expired {
        seq: u64,
        #[serde(rename = "windowExpired")]
        window_expired: DisplayWindowExpired,
    },
}

/// A bounded, non-consuming display-only view over the shared harness stream.
///
/// Stream subscribers dequeue their events, but phone polling owns its cursor and
/// must be repeatable. Keeping these frames separate preserves that read-only
/// contract without changing the existing held-stream delivery behavior.
#[derive(Debug)]
pub struct DisplayRing {
    capacity: usize,
    frames: VecDeque<SequencedDisplayFrame>,
    current: Option<DisplayStreamFrame>,
    next_seq: u64,
}
prefrontal_core::held_bytes!(entries(frames) DisplayRing { frames });

impl DisplayRing {
    pub fn new(capacity: usize) -> Self {
        debug_assert!(capacity > 0);
        Self {
            capacity,
            frames: VecDeque::with_capacity(capacity),
            current: None,
            next_seq: 0,
        }
    }

    pub fn push(&mut self, frame: DisplayStreamFrame) {
        // A delta for the same session, message and part type extends the current baseline in
        // place. Rebuilding `current` would copy the whole accumulated chunk on every delta, which
        // grows quadratically over a long streamed message.
        let extended = match (&mut self.current, &frame) {
            (
                Some(DisplayStreamFrame::Display {
                    session_id,
                    message_id,
                    chunk,
                    part_type,
                }),
                DisplayStreamFrame::Display {
                    session_id: next_session_id,
                    message_id: next_message_id,
                    chunk: next_chunk,
                    part_type: next_part_type,
                },
            ) if session_id == next_session_id
                && message_id == next_message_id
                && part_type == next_part_type =>
            {
                chunk.push_str(next_chunk);
                true
            }
            _ => false,
        };
        if !extended {
            // Only the incoming frame is copied here; the ring below keeps the original.
            self.current = Some(frame.clone());
        }
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .expect("display polling sequence exhausted");
        if self.frames.len() == self.capacity {
            self.frames.pop_front();
        }
        self.frames.push_back(SequencedDisplayFrame {
            seq: self.next_seq,
            frame,
        });
    }

    pub fn read(&self, since_seq: Option<u64>) -> DisplayReadReply {
        // Borrow the accumulated baseline and copy it only when the reply actually carries it;
        // incremental and expired replies never need the full text.
        let Some(current) = self.current.as_ref() else {
            return DisplayReadReply::Absent {
                absent: DisplayReadAbsent::RingQuiet,
            };
        };
        let Some(since_seq) = since_seq else {
            return DisplayReadReply::Baseline {
                seq: self.next_seq,
                frame: current.clone(),
            };
        };
        let oldest_seq = self
            .frames
            .front()
            .map(|frame| frame.seq)
            .expect("current display frame is retained");
        if since_seq > self.next_seq || since_seq.saturating_add(1) < oldest_seq {
            return DisplayReadReply::Expired {
                seq: self.next_seq,
                window_expired: DisplayWindowExpired { oldest_seq },
            };
        }
        DisplayReadReply::Incremental {
            seq: self.next_seq,
            frames: self
                .frames
                .iter()
                .filter(|frame| frame.seq > since_seq)
                .cloned()
                .collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisplayTimer {
    pub session_id: String,
    pub message_id: String,
    generation: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct DisplayPush {
    pub flushed: Vec<DisplayChunk>,
    pub timer: Option<DisplayTimer>,
}

#[derive(Debug)]
struct PendingDisplay {
    chunk: String,
    part_type: DisplayPartType,
    generation: u64,
    ordinal: u64,
}
prefrontal_core::held_bytes!(PendingDisplay { chunk });

#[derive(Debug, Default)]
struct DisplayBatchState {
    pending: HashMap<(String, String), PendingDisplay>,
    next_generation: u64,
    next_ordinal: u64,
}
prefrontal_core::held_bytes!(entries(pending) DisplayBatchState { pending });

/// Coalesces display text without observing clocks or touching durable state. The caller owns
/// the 300ms tick, derived from reading-rate arithmetic within the 250-400ms perceptual
/// window, and uses its generation token to prevent an old timer from flushing a newer batch
/// after a completion-triggered drain.
#[derive(Debug, Default)]
pub struct DisplayBatcher {
    state: Mutex<DisplayBatchState>,
}

impl DisplayBatcher {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("harness.display_batches", &self.state);
    }
}

impl DisplayBatcher {
    pub fn push(&self, delta: DisplayDeltaIngress) -> DisplayPush {
        if delta.delta_text.is_empty() {
            return DisplayPush::default();
        }
        let key = (delta.session_id.clone(), delta.message_id.clone());
        let mut state = self.state.lock().expect("display batcher poisoned");
        if let Some(pending) = state.pending.get_mut(&key) {
            if pending.part_type == delta.part_type {
                pending.chunk.push_str(&delta.delta_text);
                return DisplayPush::default();
            }
        }

        let flushed = state
            .pending
            .remove(&key)
            .map(|pending| chunk_from_pending(&key, pending))
            .into_iter()
            .collect();
        state.next_generation = state.next_generation.saturating_add(1);
        state.next_ordinal = state.next_ordinal.saturating_add(1);
        let generation = state.next_generation;
        let ordinal = state.next_ordinal;
        state.pending.insert(
            key,
            PendingDisplay {
                chunk: delta.delta_text,
                part_type: delta.part_type,
                generation,
                ordinal,
            },
        );
        DisplayPush {
            flushed,
            timer: Some(DisplayTimer {
                session_id: delta.session_id,
                message_id: delta.message_id,
                generation,
            }),
        }
    }

    pub fn take_if_current(&self, timer: &DisplayTimer) -> Option<DisplayChunk> {
        let key = (timer.session_id.clone(), timer.message_id.clone());
        let mut state = self.state.lock().expect("display batcher poisoned");
        if state.pending.get(&key)?.generation != timer.generation {
            return None;
        }
        state
            .pending
            .remove(&key)
            .map(|pending| chunk_from_pending(&key, pending))
    }

    pub fn drain_session(&self, session_id: &str) -> Vec<DisplayChunk> {
        let mut state = self.state.lock().expect("display batcher poisoned");
        let keys = state
            .pending
            .keys()
            .filter(|(pending_session, _)| pending_session == session_id)
            .cloned()
            .collect::<Vec<_>>();
        let mut pending = keys
            .into_iter()
            .filter_map(|key| state.pending.remove(&key).map(|value| (key, value)))
            .collect::<Vec<_>>();
        pending.sort_by_key(|(_, value)| value.ordinal);
        pending
            .into_iter()
            .map(|(key, value)| chunk_from_pending(&key, value))
            .collect()
    }

    pub fn discard_session(&self, session_id: &str) {
        self.state
            .lock()
            .expect("display batcher poisoned")
            .pending
            .retain(|(pending_session, _), _| pending_session != session_id);
    }

    #[cfg(test)]
    pub fn pending_count(&self) -> usize {
        self.state
            .lock()
            .expect("display batcher poisoned")
            .pending
            .len()
    }
}

fn chunk_from_pending(key: &(String, String), pending: PendingDisplay) -> DisplayChunk {
    DisplayChunk {
        session_id: key.0.clone(),
        message_id: key.1.clone(),
        chunk: pending.chunk,
        part_type: pending.part_type,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(text: &str, part_type: DisplayPartType) -> DisplayDeltaIngress {
        DisplayDeltaIngress {
            session_id: "ses".into(),
            message_id: "msg".into(),
            delta_text: text.into(),
            part_type,
            flush: false,
        }
    }

    #[test]
    fn batcher_concatenates_and_stale_timer_cannot_flush_a_completion_successor() {
        let batcher = DisplayBatcher::default();
        let first_timer = batcher
            .push(delta("hel", DisplayPartType::Text))
            .timer
            .unwrap();
        assert_eq!(
            batcher.push(delta("lo", DisplayPartType::Text)),
            DisplayPush::default()
        );
        assert_eq!(batcher.drain_session("ses")[0].chunk, "hello");

        let next_timer = batcher
            .push(delta("new", DisplayPartType::Text))
            .timer
            .unwrap();
        assert!(batcher.take_if_current(&first_timer).is_none());
        assert_eq!(batcher.take_if_current(&next_timer).unwrap().chunk, "new");
    }

    #[test]
    fn part_type_change_flushes_before_starting_the_next_chunk() {
        let batcher = DisplayBatcher::default();
        batcher.push(delta("why", DisplayPartType::Reasoning));
        let pushed = batcher.push(delta("answer", DisplayPartType::Text));
        assert_eq!(pushed.flushed[0].chunk, "why");
        assert_eq!(pushed.flushed[0].part_type, DisplayPartType::Reasoning);
        assert_eq!(batcher.pending_count(), 1);
    }

    fn display(text: &str, part_type: DisplayPartType) -> DisplayStreamFrame {
        DisplayStreamFrame::Display {
            session_id: "ses".into(),
            message_id: "msg".into(),
            chunk: text.into(),
            part_type,
        }
    }

    fn json<T: Serialize>(value: &T) -> String {
        serde_json::to_string(value).expect("display reply serializes")
    }

    #[test]
    fn batched_delta_sequence_emits_exact_frame_bytes() {
        let batcher = DisplayBatcher::default();
        let mut emitted = Vec::new();
        for (text, part_type) in [
            ("hel", DisplayPartType::Text),
            ("lo", DisplayPartType::Text),
            (" world", DisplayPartType::Text),
            ("why", DisplayPartType::Reasoning),
            ("?", DisplayPartType::Reasoning),
        ] {
            emitted.extend(batcher.push(delta(text, part_type)).flushed);
        }
        emitted.extend(batcher.drain_session("ses"));
        let frames = emitted
            .into_iter()
            .map(DisplayStreamFrame::from)
            .collect::<Vec<_>>();
        assert_eq!(
            json(&frames),
            concat!(
                r#"[{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"hello world","partType":"text"},"#,
                r#"{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"why?","partType":"reasoning"}]"#,
            )
        );

        let mut ring = DisplayRing::new(8);
        for frame in frames {
            ring.push(frame);
        }
        assert_eq!(
            json(&ring.read(Some(0))),
            concat!(
                r#"{"seq":2,"frames":["#,
                r#"{"seq":1,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"hello world","partType":"text"}},"#,
                r#"{"seq":2,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"why?","partType":"reasoning"}}]}"#,
            )
        );
    }

    #[test]
    fn ring_accumulates_matching_frames_into_the_baseline_and_keeps_originals() {
        let mut ring = DisplayRing::new(8);
        assert_eq!(json(&ring.read(None)), r#"{"absent":"ring_quiet"}"#);

        let steps = [
            (
                display("hel", DisplayPartType::Text),
                r#"{"seq":1,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"hel","partType":"text"}}"#,
            ),
            (
                display("lo", DisplayPartType::Text),
                r#"{"seq":2,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"hello","partType":"text"}}"#,
            ),
            (
                display("why", DisplayPartType::Reasoning),
                r#"{"seq":3,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"why","partType":"reasoning"}}"#,
            ),
            (
                display("!", DisplayPartType::Reasoning),
                r#"{"seq":4,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"why!","partType":"reasoning"}}"#,
            ),
            (
                DisplayStreamFrame::DisplayGap,
                r#"{"seq":5,"frame":{"kind":"display_gap"}}"#,
            ),
            (
                display("a", DisplayPartType::Text),
                r#"{"seq":6,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"a","partType":"text"}}"#,
            ),
            (
                display("b", DisplayPartType::Text),
                r#"{"seq":7,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"ab","partType":"text"}}"#,
            ),
            (
                DisplayStreamFrame::DisplayEnd,
                r#"{"seq":8,"frame":{"kind":"display_end"}}"#,
            ),
        ];
        for (frame, baseline) in steps {
            ring.push(frame);
            assert_eq!(json(&ring.read(None)), baseline);
        }

        // Incremental reads replay the original deltas, not the accumulated baseline.
        assert_eq!(
            json(&ring.read(Some(5))),
            concat!(
                r#"{"seq":8,"frames":["#,
                r#"{"seq":6,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"a","partType":"text"}},"#,
                r#"{"seq":7,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"b","partType":"text"}},"#,
                r#"{"seq":8,"frame":{"kind":"display_end"}}]}"#,
            )
        );

        let mut small = DisplayRing::new(2);
        for text in ["x", "y", "z"] {
            small.push(display(text, DisplayPartType::Text));
        }
        assert_eq!(
            json(&small.read(Some(0))),
            r#"{"seq":3,"windowExpired":{"oldestSeq":2}}"#
        );
        assert_eq!(
            json(&small.read(None)),
            r#"{"seq":3,"frame":{"kind":"display","sessionID":"ses","messageID":"msg","chunk":"xyz","partType":"text"}}"#
        );
    }
}
