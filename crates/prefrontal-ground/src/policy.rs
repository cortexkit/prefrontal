//! How deep workers may nest, and the refusal of a launch that goes deeper.

/// How many levels of workers may be below a session that isn't a worker itself.
pub const DEFAULT_WORKER_NESTING: i64 = 3;

/// The refusal of a launch that would nest deeper than allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpawnDepthRefusal {
    pub child_depth: i64,
    pub max_depth: i64,
}

impl SpawnDepthRefusal {
    pub const CODE: &'static str = "spawn_depth_exceeded";

    pub fn message(self) -> String {
        format!(
            "Workers may be nested {} deep, and this one would be on level {}. Do this part yourself, or report that it needs a worker of its own.",
            self.max_depth, self.child_depth
        )
    }
}

/// Refuse a worker below the deepest allowed level; the deepest level itself is fine.
pub fn spawn_depth_refusal(child_depth: i64, max_depth: i64) -> Option<SpawnDepthRefusal> {
    (child_depth > max_depth).then_some(SpawnDepthRefusal {
        child_depth,
        max_depth,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_limit_accepts_the_boundary_and_refuses_the_next_generation() {
        assert_eq!(spawn_depth_refusal(3, 3), None);
        assert_eq!(
            spawn_depth_refusal(4, 3),
            Some(SpawnDepthRefusal {
                child_depth: 4,
                max_depth: 3,
            })
        );
        assert_eq!(SpawnDepthRefusal::CODE, "spawn_depth_exceeded");
    }
}
