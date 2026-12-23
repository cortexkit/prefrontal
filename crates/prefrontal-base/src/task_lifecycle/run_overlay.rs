//! The overlay part of a worker's run state, read without serializing the rest.
//!
//! The store keeps a run's observations, freshness clocks and Mason report retries
//! beside the run document (see `prefrontal_core_store::task_run_heartbeat::is_run_overlay_key`).
//! A runner control frame inside a running step changes only those, so it writes
//! them alone instead of serializing and comparing the whole run, which holds every
//! recorded send request.

use serde::ser::{Impossible, Serialize, SerializeStruct, Serializer};
use serde_json::{Error, Map, Value};

/// The overlay fields of `state`, each exactly as serializing the whole state would
/// write it, and nothing else. The fields are read through the state's own
/// `Serialize`, so skipped, defaulted and renamed fields come out as they do in the
/// full document, while every other field is passed over without being serialized.
/// Fails for a value that doesn't serialize as a struct.
pub(crate) fn run_overlay<T: Serialize>(state: &T) -> Result<Value, Error> {
    state.serialize(OverlaySerializer)
}

struct OverlaySerializer;

struct OverlayFields(Map<String, Value>);

impl SerializeStruct for OverlayFields {
    type Ok = Value;
    type Error = Error;

    fn serialize_field<V: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &V,
    ) -> Result<(), Error> {
        if prefrontal_core_store::task_run_heartbeat::is_run_overlay_key(key) {
            self.0.insert(key.to_owned(), serde_json::to_value(value)?);
        }
        Ok(())
    }

    fn end(self) -> Result<Value, Error> {
        Ok(Value::Object(self.0))
    }
}

fn not_a_struct() -> Error {
    serde::ser::Error::custom("a run overlay is read from a struct")
}

macro_rules! refuse {
    ($($method:ident($($arg:ty),*);)*) => {
        $(fn $method(self, $(_: $arg),*) -> Result<Value, Error> {
            Err(not_a_struct())
        })*
    };
}

impl Serializer for OverlaySerializer {
    type Ok = Value;
    type Error = Error;
    type SerializeSeq = Impossible<Value, Error>;
    type SerializeTuple = Impossible<Value, Error>;
    type SerializeTupleStruct = Impossible<Value, Error>;
    type SerializeTupleVariant = Impossible<Value, Error>;
    type SerializeMap = Impossible<Value, Error>;
    type SerializeStruct = OverlayFields;
    type SerializeStructVariant = Impossible<Value, Error>;

    refuse! {
        serialize_bool(bool);
        serialize_i8(i8);
        serialize_i16(i16);
        serialize_i32(i32);
        serialize_i64(i64);
        serialize_u8(u8);
        serialize_u16(u16);
        serialize_u32(u32);
        serialize_u64(u64);
        serialize_f32(f32);
        serialize_f64(f64);
        serialize_char(char);
        serialize_str(&str);
        serialize_bytes(&[u8]);
        serialize_none();
        serialize_unit();
        serialize_unit_struct(&'static str);
        serialize_unit_variant(&'static str, u32, &'static str);
    }

    fn serialize_some<V: ?Sized + Serialize>(self, _: &V) -> Result<Value, Error> {
        Err(not_a_struct())
    }

    fn serialize_newtype_struct<V: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: &V,
    ) -> Result<Value, Error> {
        Err(not_a_struct())
    }

    fn serialize_newtype_variant<V: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &V,
    ) -> Result<Value, Error> {
        Err(not_a_struct())
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, Error> {
        Err(not_a_struct())
    }

    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, Error> {
        Err(not_a_struct())
    }

    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleStruct, Error> {
        Err(not_a_struct())
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, Error> {
        Err(not_a_struct())
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Error> {
        Err(not_a_struct())
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<OverlayFields, Error> {
        Ok(OverlayFields(Map::new()))
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, Error> {
        Err(not_a_struct())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm_runner_consumer::{LlmRunnerRunState, RecordedSend};
    use serde_json::json;

    #[test]
    fn the_overlay_matches_the_full_document_on_every_overlay_key() {
        let mut state = LlmRunnerRunState {
            active_run_id: Some("run-live".into()),
            last_control_event_at: Some(7),
            ..Default::default()
        };
        state.control_tool_calls.insert("call-1".into());
        state.send_requests.insert(
            "send-1".into(),
            RecordedSend {
                send_id: "send-1".into(),
                request: json!({"prompt": "p".repeat(64)}).into(),
                project_root: None,
                scope: None,
            },
        );
        for state in [LlmRunnerRunState::default(), state] {
            let full = serde_json::to_value(&state).unwrap();
            let overlay = run_overlay(&state).unwrap();
            let expected: Map<String, Value> = full
                .as_object()
                .unwrap()
                .iter()
                .filter(|(key, _)| {
                    prefrontal_core_store::task_run_heartbeat::is_run_overlay_key(key)
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            assert_eq!(overlay, Value::Object(expected));
            assert!(overlay.get("send_requests").is_none());
        }
        assert!(run_overlay(&"not a struct").is_err());
    }
}
