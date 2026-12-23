#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetFoldOutcome {
    Fits {
        accepted: usize,
        dropped: usize,
        rendered_tokens: usize,
    },
    Unmeetable,
}

/// Selects the longest prefix whose complete rendered package fits the token cap.
///
/// The renderer receives the candidate prefix length and the omitted suffix count,
/// so callers account for package headers, footer, committed units, and the
/// omission record in the same representation ultimately delivered to members.
pub fn fold_ordered_candidates(
    candidate_count: usize,
    max_tokens: usize,
    mut rendered_tokens: impl FnMut(usize, usize) -> usize,
) -> BudgetFoldOutcome {
    for accepted in (0..=candidate_count).rev() {
        let dropped = candidate_count - accepted;
        let tokens = rendered_tokens(accepted, dropped);
        if tokens <= max_tokens {
            return BudgetFoldOutcome::Fits {
                accepted,
                dropped,
                rendered_tokens: tokens,
            };
        }
    }
    BudgetFoldOutcome::Unmeetable
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_fold_accepts_the_longest_prefix_and_replays_identically() {
        let render = |accepted: usize, dropped: usize| {
            4 + accepted * 5 + usize::from(dropped > 0) * (3 + dropped)
        };
        let first = fold_ordered_candidates(4, 19, render);
        let replay = fold_ordered_candidates(4, 19, render);
        assert_eq!(
            first,
            BudgetFoldOutcome::Fits {
                accepted: 2,
                dropped: 2,
                rendered_tokens: 19,
            }
        );
        assert_eq!(replay, first);
    }

    #[test]
    fn omission_that_cannot_fit_makes_the_budget_unmeetable() {
        assert_eq!(
            fold_ordered_candidates(2, 3, |accepted, dropped| {
                5 + accepted + usize::from(dropped > 0)
            }),
            BudgetFoldOutcome::Unmeetable
        );
    }
}
