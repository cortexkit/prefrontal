use super::CAPABILITY;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

/// Consent provider ids and their advertised capabilities from one catalog snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConsentCatalog {
    pub generation: Option<u64>,
    providers: Arc<BTreeMap<String, Vec<String>>>,
}

impl ConsentCatalog {
    pub fn from_modules(modules: &[Value]) -> Self {
        fn caps(entry: &Value) -> impl Iterator<Item = &str> {
            entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
        }

        let mut providers: BTreeMap<_, Vec<_>> = modules
            .iter()
            .filter(|entry| caps(entry).any(|cap| cap == CAPABILITY))
            .filter_map(|entry| Some((entry["module_id"].as_str()?.to_owned(), Vec::new())))
            .collect();
        // If a module id has multiple entries, keep all its capabilities in catalog order.
        for entry in modules {
            if let Some(list) = entry["module_id"]
                .as_str()
                .and_then(|id| providers.get_mut(id))
            {
                list.extend(caps(entry).map(str::to_owned));
            }
        }
        Self {
            generation: None,
            providers: Arc::new(providers),
        }
    }

    pub(super) fn providers(&self) -> impl Iterator<Item = &String> {
        self.providers.keys()
    }

    pub(crate) fn sole_provider(&self) -> Option<&str> {
        (self.providers.len() == 1).then(|| self.providers.first_key_value().unwrap().0.as_str())
    }

    pub(crate) fn capabilities(&self, provider: &str) -> &[String] {
        self.providers.get(provider).map_or(&[], Vec::as_slice)
    }
}
