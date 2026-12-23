/// The daemon module identity used for all new records and requests.
pub const MODULE_ID: &str = "prefrontal";
/// Historical records retain this identity and remain readable.
pub const LEGACY_MODULE_ID: &str = "prefrontal-core";
/// Directory below the data home; moving existing data is an operator action.
pub const DATA_DIRECTORY: &str = crate::module_name!("cortexkit/", "");

pub fn is_self(module_id: &str) -> bool {
    matches!(module_id, MODULE_ID | LEGACY_MODULE_ID)
}

/// Compare module identities without changing the spelling kept in a historical row.
pub fn same_module(left: &str, right: &str) -> bool {
    left == right || (is_self(left) && is_self(right))
}

/// Use the current identity in new requests derived from historical records.
pub fn canonical_module(module_id: &str) -> &str {
    if is_self(module_id) {
        MODULE_ID
    } else {
        module_id
    }
}

pub fn is_self_principal(principal: &str) -> bool {
    principal.strip_prefix("reserved:").is_some_and(is_self)
}

pub fn is_self_consumer(consumer: &str) -> bool {
    consumer
        .split_once('.')
        .is_some_and(|(owner, _)| is_self(owner))
}

#[doc(hidden)]
pub const fn module_name_bytes<const N: usize>(prefix: &str, suffix: &str) -> [u8; N] {
    let mut result = [0; N];
    let parts = [prefix.as_bytes(), MODULE_ID.as_bytes(), suffix.as_bytes()];
    let mut part = 0;
    let mut offset = 0;
    while part < parts.len() {
        let mut index = 0;
        while index < parts[part].len() {
            result[offset] = parts[part][index];
            index += 1;
            offset += 1;
        }
        part += 1;
    }
    result
}

/// Build a static identity-derived name without duplicating the module id.
#[macro_export]
macro_rules! module_name {
    ($suffix:literal) => {
        $crate::module_name!("", $suffix)
    };
    ($prefix:literal, $suffix:literal) => {{
        const BYTES: [u8; $prefix.len() + $crate::MODULE_ID.len() + $suffix.len()] =
            $crate::identity::module_name_bytes($prefix, $suffix);
        match ::std::str::from_utf8(&BYTES) {
            Ok(name) => name,
            Err(_) => panic!("module identity must be UTF-8"),
        }
    }};
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_accepts_historical_names_but_emits_only_current_names() {
        assert!(is_self(MODULE_ID));
        assert!(is_self(LEGACY_MODULE_ID));
        assert!(!is_self("prefrontal-core-other"));
        assert!(same_module(LEGACY_MODULE_ID, MODULE_ID));
        assert!(!same_module("other", MODULE_ID));
        assert!(is_self_principal("reserved:prefrontal-core"));
        assert!(is_self_principal("reserved:prefrontal"));
        assert!(!is_self_principal("agent:prefrontal"));
        assert!(is_self_consumer("prefrontal-core.mason"));
        assert!(is_self_consumer("prefrontal.mason"));
        assert!(!is_self_consumer("other.mason"));
        assert_eq!(crate::module_name!("reserved:", ""), "reserved:prefrontal");
        assert_eq!(crate::module_name!(".mason"), "prefrontal.mason");
        assert_eq!(DATA_DIRECTORY, "cortexkit/prefrontal");
    }
}
