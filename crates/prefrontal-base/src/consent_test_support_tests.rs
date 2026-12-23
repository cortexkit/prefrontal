use serde_json::Value;

/// Card facts are short human phrases, not JSON or placeholders for missing values.
pub fn assert_human_facts(facts: &[prefrontal_core_store::consent_card::Fact]) {
    for fact in facts {
        let value = fact.value.trim();
        assert!(!value.is_empty(), "{fact:?}");
        assert!(
            serde_json::from_str::<Value>(value).map_or(true, |parsed| parsed.is_number()),
            "fact holds JSON: {fact:?}"
        );
        for marker in ['{', '[', '"', '\n'] {
            assert!(!value.contains(marker), "{fact:?}");
        }
        for placeholder in ["null", "not stated", "unknown op"] {
            assert!(!value.contains(placeholder), "{fact:?}");
        }
        assert!(!value.contains('\u{2014}'), "no em-dashes: {fact:?}");
    }
}
