//! The phrases Prefrontal publishes beside its English notices.

pub use cortexkit_causes::{Join, Text, Value};
use cortexkit_causes::{Phrase, StaticPhraseDefinition, StaticValueSpec as Spec, ValueType};

macro_rules! phrases {
    ($($code:ident($($arg:ident: $ty:ty),*) => $place:literal, $about:literal,
        [$($spec:expr => $value:expr),*];)*) => {
        pub const LIST: &[StaticPhraseDefinition] = &[
            $(StaticPhraseDefinition::new(stringify!($code), $place, $about).with_values(&[$($spec),*]),)*
        ];
        $(pub fn $code($($arg: $ty),*) -> Text {
            const SPECS: &[Spec] = &[$($spec),*];
            let values: &[Option<Value>] = &[$($value),*];
            Text::Phrase(SPECS.iter().zip(values).fold(Phrase::new(stringify!($code)), |phrase, (spec, value)| {
                match value {
                    Some(value) => phrase.with_value(spec.name, value.clone()),
                    None => phrase,
                }
            }))
        })*
    };
}

mod catalog;
pub use catalog::*;
pub mod forms;

/// A named object the app may already know by its id.
#[derive(Debug, Clone)]
pub struct Thing {
    id: String,
    name: String,
}

impl Thing {
    pub fn new(id: impl Into<String>, name: &str) -> Self {
        let id = id.into();
        let name = clean(name, 400);
        let name = if name.is_empty() {
            clean(&id, 400)
        } else {
            name
        };
        Self { id, name }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn value(&self) -> Value {
        Value::thing_named(&self.id, &self.name)
    }
}

#[derive(Debug, Clone)]
pub struct Names {
    pub names: Vec<String>,
    pub total: usize,
}

impl Names {
    pub fn new(names: impl IntoIterator<Item = impl AsRef<str>>, total: usize) -> Self {
        let names = names
            .into_iter()
            .take(cortexkit_causes::MAX_NAMES)
            .map(|name| clean(name.as_ref(), 400))
            .collect::<Vec<_>>();
        Self { names, total }
    }

    pub(in crate::causes) fn value(&self) -> Value {
        Value::names(&self.names, self.total as u64)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Money {
    pub nanos: u64,
    pub currency: &'static str,
}

impl Money {
    /// A sum in dollars, rounded down to whole cents.
    pub fn dollars(nanos: u64) -> Self {
        const CENT: u64 = 10_000_000;
        Self {
            nanos: nanos / CENT * CENT,
            currency: "USD",
        }
    }

    fn value(self) -> Value {
        Value::money(self.nanos, self.currency)
    }
}

pub fn clean(text: &str, max: usize) -> String {
    let text = text.trim();
    let mut chars = text.chars().map(|c| if c.is_control() { ' ' } else { c });
    let mut clean: String = chars.by_ref().take(max - 1).collect();
    if let Some(last) = chars.next() {
        clean.push(if chars.next().is_some() { '…' } else { last });
    }
    clean
}
