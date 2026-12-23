//! Private ownership boundary for the specification pipeline domain.
//!
//! The component owns process-local dispatch state plus the commands, queries,
//! pipeline dispatcher, and recovery contract that use it. The composition root
//! can invoke only named operations; it cannot borrow the registry lock or
//! inspect registrations directly.

pub(crate) use prefrontal_campaign::spec::spend;

pub(crate) use prefrontal_campaign::spec::*;
