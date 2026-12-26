use std::error::Error;
use std::fmt;
use std::fs;
use std::path::Path;

use cortexkit_bus_naming::{generate_permission_golden, PINNED_GOLDEN_FIXTURE};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoldenCheck {
    pub generated: String,
    pub committed: String,
}

impl GoldenCheck {
    pub fn is_exact(&self) -> bool {
        self.generated == self.committed
    }

    pub fn require_exact(self) -> Result<Self, GoldenError> {
        if self.is_exact() {
            Ok(self)
        } else {
            Err(GoldenError::Difference {
                first_difference: first_difference(&self.committed, &self.generated),
            })
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GoldenError {
    Generate(String),
    Read(String),
    Difference { first_difference: String },
}

impl fmt::Display for GoldenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Generate(reason) => write!(f, "permission golden generation failed: {reason}"),
            Self::Read(reason) => write!(f, "permission golden read failed: {reason}"),
            Self::Difference { first_difference } => {
                write!(f, "permission golden differs: {first_difference}")
            }
        }
    }
}

impl Error for GoldenError {}

pub fn check_permission_golden(path: &Path) -> Result<GoldenCheck, GoldenError> {
    let generated = generate_permission_golden(PINNED_GOLDEN_FIXTURE)
        .map_err(|error| GoldenError::Generate(error.to_string()))?
        .render();
    let committed =
        fs::read_to_string(path).map_err(|error| GoldenError::Read(error.to_string()))?;
    GoldenCheck {
        generated,
        committed,
    }
    .require_exact()
}

fn first_difference(committed: &str, generated: &str) -> String {
    let committed_lines = committed.lines().collect::<Vec<_>>();
    let generated_lines = generated.lines().collect::<Vec<_>>();
    let count = committed_lines.len().max(generated_lines.len());
    for index in 0..count {
        let left = committed_lines.get(index).copied().unwrap_or("<missing>");
        let right = generated_lines.get(index).copied().unwrap_or("<missing>");
        if left != right {
            return format!(
                "line {} committed {:?}, generated {:?}",
                index + 1,
                left,
                right
            );
        }
    }
    "byte content differs without a line difference".to_owned()
}
