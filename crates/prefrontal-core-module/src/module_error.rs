//! Why the program can't start or serve.

use std::{error::Error, fmt};

use prefrontal_core_store::open_obstacle::OpenObstacle;
use subc_client_rs::SubcModuleError;

#[derive(Debug)]
pub(super) enum ModuleError {
    Message(String),
    DamagedStartup(super::damaged_startup::DamagedStartup),
    /// The store couldn't be opened for a reason outside it, such as another
    /// program holding it or a full disk.
    StoreOutOfReach {
        obstacle: OpenObstacle,
        message: String,
    },
    Json(serde_json::Error),
    Serve(SubcModuleError),
}

impl fmt::Display for ModuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(m) | Self::StoreOutOfReach { message: m, .. } => write!(f, "{m}"),
            Self::DamagedStartup(damage) => f.write_str(damage.summary()),
            Self::Json(e) => write!(f, "json: {e}"),
            Self::Serve(e) => write!(f, "serve: {e}"),
        }
    }
}

impl Error for ModuleError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Json(e) => Some(e),
            Self::Serve(e) => Some(e),
            Self::Message(_) | Self::StoreOutOfReach { .. } | Self::DamagedStartup(_) => None,
        }
    }
}

pub(super) fn store_open_error(obstacle: Option<OpenObstacle>, error: &str) -> ModuleError {
    let message = format!("open prefrontal-core store: {error}");
    match obstacle {
        Some(obstacle) => ModuleError::StoreOutOfReach { obstacle, message },
        None => ModuleError::Message(message),
    }
}
