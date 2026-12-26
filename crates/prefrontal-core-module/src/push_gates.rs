//! The locks that keep the pushes of one record in order.

use tokio::sync::Mutex;

/// One lock for each family of alerts. A push takes the lock of its family once it
/// is sealed, reads its record again, and keeps the lock until its receipts are
/// written. Alerts that can replace, close or retract each other are in the same
/// family, so a phone gets them in order and none of them twice.
///
/// A submission can take half a minute, so nothing that somebody waits for may be
/// written under one of these locks.
#[derive(Default)]
pub(crate) struct PushGates {
    pub(crate) room_mentions: Mutex<()>,
    /// Questions, with their updates and retractions.
    pub(crate) questions: Mutex<()>,
    /// Permission requests and other cards, with their retractions.
    pub(crate) cards: Mutex<()>,
    /// Notices and `say`, with its retractions. A condition keeps its key across
    /// both tools, so either can replace what the other sent.
    pub(crate) notices: Mutex<()>,
}
