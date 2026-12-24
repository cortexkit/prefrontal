pub mod builtin_templates;

#[cfg(any(test, feature = "test-support"))]
#[path = "catalog_flow_tests.rs"]
pub mod tests;
