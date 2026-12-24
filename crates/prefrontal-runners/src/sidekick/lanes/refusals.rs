/// Group identical refusal text in order of its first appearance.
pub fn group_refusals<'a>(
    refusals: impl IntoIterator<Item = (usize, &'a str)>,
) -> Vec<(Vec<usize>, &'a str)> {
    let mut groups: Vec<(Vec<usize>, &str)> = Vec::new();
    for (position, text) in refusals {
        if let Some((positions, _)) = groups.iter_mut().find(|(_, existing)| *existing == text) {
            positions.push(position);
        } else {
            groups.push((vec![position], text));
        }
    }
    groups
}

pub fn refusal_task_prefix(positions: &[usize]) -> String {
    let numbers = match positions {
        [first, .., last] if last - first + 1 == positions.len() => format!("{first}-{last}"),
        _ => positions
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(", "),
    };
    // Names the tasks the refusal after it applies to, so one copy stands for all of them.
    let noun = if positions.len() == 1 {
        "Task"
    } else {
        "Tasks"
    };
    format!("{noun} {numbers}: ")
}
