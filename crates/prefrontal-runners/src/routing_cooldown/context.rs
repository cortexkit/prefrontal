use serde_json::Value;

pub fn decode_routing_context(context: Option<&str>) -> Value {
    context
        .map(|raw| {
            #[cfg(any(test, feature = "test-support"))]
            ROUTING_CONTEXT_DECODES.with(|count| count.set(count.get() + 1));
            serde_json::from_str::<Value>(raw).unwrap_or(Value::Null)
        })
        .unwrap_or(Value::Null)
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static ROUTING_CONTEXT_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-support"))]
pub fn routing_context_decodes_for_test() -> usize {
    ROUTING_CONTEXT_DECODES.with(std::cell::Cell::get)
}
