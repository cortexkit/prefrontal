pub mod diff;
pub mod error;
pub mod input;
pub mod media;
pub mod push;
pub mod tool;

use error::SayError;
use serde_json::Value;

pub fn refused(error: SayError) -> Value {
    crate::tool_result_pages::result(error.text(), Some(error.code()), error.detail())
}
