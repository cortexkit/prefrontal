//! Core's process-wide `tracing` subscriber.
//!
//! Library code reports failures with `tracing::warn!`/`tracing::error!`; without a
//! subscriber those events are discarded. This subscriber writes every event at
//! WARN or above as one line in the same shape as core's own `eprintln!` lines:
//!
//! ```text
//! [prefrontal-core] WARN prefrontal_core_module::inbox::scheduler: message key=value other="two words"
//! ```
//!
//! It is hand-written rather than built from `tracing-subscriber`: core needs one
//! fixed level, one fixed line shape and no spans, and the `fmt` layer would still
//! need a custom formatter for the `[prefrontal-core]` prefix and bare values.
//!
//! Only the binary's `main` installs it, as the global default. Tests that capture
//! events with `tracing::subscriber::set_default` are unaffected: a scoped default
//! takes precedence over the global one on its thread.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::{
    fmt::{self, Write as _},
    io::Write as _,
};

use tracing::{
    field::{Field, Visit},
    level_filters::LevelFilter,
    span,
    subscriber::Interest,
    Event, Level, Metadata, Subscriber,
};

/// The least severe level core writes. Fixed: there is no configuration for it.
const MAX_LEVEL: Level = Level::WARN;

/// Receives each finished line, newline included, in one call. A sink shared by
/// several threads serializes its own writes (the stderr sink locks stderr), so
/// lines from concurrent events never interleave.
pub(crate) type LineSink = Box<dyn Fn(&[u8]) + Send + Sync>;

/// Install the core subscriber as the process-wide default. Returns an error when
/// another global default was already installed.
pub(crate) fn install(sink: LineSink) -> Result<(), tracing::subscriber::SetGlobalDefaultError> {
    tracing::subscriber::set_global_default(CoreLog { sink })
}

/// The production sink: core's stderr, which the daemon records as core's log,
/// plus the durable copy in `daemon_log` once that is open.
pub(crate) fn stderr_sink() -> LineSink {
    Box::new(|line| {
        // A failed log write has nowhere better to be reported.
        let _ = std::io::stderr().lock().write_all(line);
        prefrontal_core_module::daemon_log::copy_line(line);
    })
}

struct CoreLog {
    sink: LineSink,
}

fn wanted(metadata: &Metadata<'_>) -> bool {
    metadata.is_event() && *metadata.level() <= MAX_LEVEL
}

impl Subscriber for CoreLog {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if wanted(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        wanted(metadata)
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::from_level(MAX_LEVEL))
    }

    // Spans are never enabled (see `wanted`), so these are only reached if a
    // caller constructs a span by hand; the id is a placeholder.
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        (self.sink)(format_line(event).as_bytes());
    }
}

/// Render one event as `[prefrontal-core] <LEVEL> <target>: <message> <key>=<value> …\n`.
fn format_line(event: &Event<'_>) -> String {
    let metadata = event.metadata();
    let mut fields = Fields::default();
    event.record(&mut fields);
    let mut line = format!(
        "[{PREFRONTAL_MODULE_ID}] {} {}:",
        metadata.level(),
        metadata.target()
    );
    if !fields.message.is_empty() {
        line.push(' ');
        push_escaped(&mut line, &fields.message);
    }
    line.push_str(&fields.rest);
    line.push('\n');
    line
}

#[derive(Default)]
struct Fields {
    message: String,
    /// The other fields, already rendered as ` key=value` pairs.
    rest: String,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_rendered(field, value);
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_rendered(field, &format!("{value:?}"));
    }
}

impl Fields {
    fn record_rendered(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
            return;
        }
        let _ = write!(self.rest, " {}=", field.name());
        push_value(&mut self.rest, value);
    }
}

/// Write a field value bare when it is one plain token, and quoted with Rust string
/// escapes otherwise, so every `key=value` pair stays on the line and splittable.
fn push_value(out: &mut String, value: &str) {
    let plain = !value.is_empty()
        && !value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '"' || c == '=');
    let already_quoted = value.len() >= 2
        && value.starts_with('"')
        && value.ends_with('"')
        && !value.chars().any(char::is_control);
    if plain || already_quoted {
        // `?value` on a string already renders it quoted and escaped.
        out.push_str(value);
    } else {
        let _ = write!(out, "{value:?}");
    }
}

/// Keep a message on one line: control characters (newlines in an error's
/// `Display`, for example) are written as escapes.
fn push_escaped(out: &mut String, value: &str) {
    for c in value.chars() {
        if c.is_control() {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    fn buffer_sink() -> (Arc<Mutex<Vec<u8>>>, LineSink) {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&buffer);
        let sink: LineSink = Box::new(move |line| writer.lock().unwrap().extend_from_slice(line));
        (buffer, sink)
    }

    fn lines_containing(buffer: &Mutex<Vec<u8>>, marker: &str) -> Vec<String> {
        String::from_utf8(buffer.lock().unwrap().clone())
            .unwrap()
            .lines()
            .filter(|line| line.contains(marker))
            .map(str::to_string)
            .collect()
    }

    /// The installed global subscriber, not a scoped one, carries a WARN from any
    /// thread to the sink in core's line shape, and drops INFO.
    #[test]
    fn installed_subscriber_writes_warn_and_error_lines_and_drops_info() {
        let (buffer, sink) = buffer_sink();
        install(sink).expect("no other global subscriber in this test process");
        // Another thread has no scoped default, so only the global one can see it.
        std::thread::spawn(|| {
            tracing::info!(marker = "core-log-probe", "an info event");
            tracing::warn!(
                marker = "core-log-probe",
                attempt = 3,
                error = %"connection refused",
                "scheduler pass for {} failed",
                "head-1"
            );
            tracing::error!(marker = "core-log-probe", "store unavailable");
            tracing::debug!(marker = "core-log-probe", "a debug event");
        })
        .join()
        .unwrap();
        assert_eq!(
            lines_containing(&buffer, "core-log-probe"),
            [
                format!(
                    "[{}] WARN {}: \
                 scheduler pass for head-1 failed marker=core-log-probe attempt=3 \
                 error=\"connection refused\"",
                    prefrontal_core::MODULE_ID,
                    module_path!()
                ),
                format!(
                    "[{}] ERROR {}: \
                 store unavailable marker=core-log-probe",
                    prefrontal_core::MODULE_ID,
                    module_path!()
                ),
            ]
        );
    }

    /// The event the core-boot e2e test (`core_log_e2e`) waits for, produced by the
    /// real library call that `manager.launch` makes for an `explore` worker. This
    /// pins the target the subscriber prints for library events and the rendering
    /// of a plain string field.
    #[test]
    fn a_library_event_renders_with_the_library_target() {
        let (buffer, sink) = buffer_sink();
        tracing::subscriber::with_default(CoreLog { sink }, || {
            tracing::warn!(target: "prefrontal_core_module::module_config", "sample warning");
        });
        let text = String::from_utf8(buffer.lock().unwrap().clone()).unwrap();
        assert_eq!(
            text,
            prefrontal_core::module_name!(
                "[",
                "] WARN prefrontal_core_module::module_config: sample warning\n"
            )
        );
    }

    #[test]
    fn every_event_stays_on_one_line() {
        let (buffer, sink) = buffer_sink();
        tracing::subscriber::with_default(CoreLog { sink }, || {
            tracing::warn!(
                target: "probe",
                detail = "line one\nline two",
                quoted = ?"already quoted",
                empty = "",
                "first\nsecond"
            );
        });
        let text = String::from_utf8(buffer.lock().unwrap().clone()).unwrap();
        assert_eq!(
            text,
            prefrontal_core::module_name!(
                "[",
                "] WARN probe: first\\nsecond detail=\"line one\\nline two\" \
             quoted=\"already quoted\" empty=\"\"\n"
            )
        );
    }
}
