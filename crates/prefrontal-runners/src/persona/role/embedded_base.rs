//! Embedded base role tier variant.
//!
//! Roles whose base prompts are served from the embedded catalog register their
//! original prompt text here byte-for-byte. Other roles return no embedded layer.

// Test-only override layer, compiled out of release builds; `find` consults it first.
#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static TEST_EMBEDDED_ROLES: std::cell::RefCell<std::collections::HashMap<String, &'static str>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Simulate successive binary revisions on the current test thread.
#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct TestRoleRevisions {
    originals: std::cell::RefCell<std::collections::HashMap<String, Option<&'static str>>>,
    _thread_local: std::marker::PhantomData<std::rc::Rc<()>>,
}

#[cfg(any(test, feature = "test-support"))]
impl TestRoleRevisions {
    pub fn set(&self, role: &str, source: &str) {
        TEST_EMBEDDED_ROLES.with(|roles| {
            let source = Box::leak(source.to_owned().into_boxed_str());
            let previous = roles.borrow_mut().insert(role.to_owned(), source);
            self.originals
                .borrow_mut()
                .entry(role.to_owned())
                .or_insert(previous);
        });
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Drop for TestRoleRevisions {
    fn drop(&mut self) {
        TEST_EMBEDDED_ROLES.with(|roles| {
            let mut roles = roles.borrow_mut();
            for (role, original) in self.originals.get_mut().drain() {
                if let Some(source) = original {
                    roles.insert(role, source);
                } else {
                    roles.remove(&role);
                }
            }
        });
    }
}

/// Test harness helper to temporarily register an embedded base role.
#[cfg(any(test, feature = "test-support"))]
pub fn with_test_embedded_role<T>(
    role: &str,
    persona_md: &'static str,
    f: impl FnOnce() -> T,
) -> T {
    TEST_EMBEDDED_ROLES.with(|roles| {
        roles.borrow_mut().insert(role.to_string(), persona_md);
    });
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    TEST_EMBEDDED_ROLES.with(|roles| {
        roles.borrow_mut().remove(role);
    });
    match result {
        Ok(val) => val,
        Err(err) => std::panic::resume_unwind(err),
    }
}

/// Find the embedded base registered for this role, or `None` when none exists.
pub fn find(role_id: &str) -> Option<&'static str> {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(persona_md) = TEST_EMBEDDED_ROLES.with(|roles| roles.borrow().get(role_id).copied())
    {
        return Some(persona_md);
    }
    match role_id {
        "athena.panel_member" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/athena.panel_member/PERSONA.md"
        )),
        "athena.synthesizer" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/athena.synthesizer/PERSONA.md"
        )),
        "sidekick.gather" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/sidekick.gather/PERSONA.md"
        )),
        "sidekick.reader" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/sidekick.reader/PERSONA.md"
        )),
        "sidekick.reviewer" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/sidekick.reviewer/PERSONA.md"
        )),
        "sidekick.map" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/sidekick.map/PERSONA.md"
        )),
        "sidekick.explore" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/sidekick.explore/PERSONA.md"
        )),
        "wake.author" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/wake.author/PERSONA.md"
        )),
        "spec.gather" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/spec.gather/PERSONA.md"
        )),
        "spec.member" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/spec.member/PERSONA.md"
        )),
        "spec.aggregator" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/spec.aggregator/PERSONA.md"
        )),
        "mason" => Some(include_str!(
            "../../../../prefrontal-core-module/role_base/mason/PERSONA.md"
        )),
        _ => None,
    }
}
