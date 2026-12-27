//! How a value of a phrase stands in our own English text.
//!
//! A reader of `words` writes the English of a phrase with these fixed forms and compares it
//! with the text that we filed, so both have to write a value alike, letter by letter. A
//! moment needs the computer's time zone and is in the store's `local_time`.

use super::{Money, Names};

/// `1,234`.
pub fn count(count: u64) -> String {
    let digits = count.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index != 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// `Mara`, `Mara and Sable`, or `Mara, Sable and 3 more` when the list was cut.
pub fn names(names: &Names) -> String {
    let shown = &names.names;
    let more = names.total.saturating_sub(shown.len());
    match shown.split_last() {
        _ if more > 0 => format!("{} and {} more", shown.join(", "), count(more as u64)),
        Some((last, first)) if !first.is_empty() => format!("{} and {last}", first.join(", ")),
        _ => shown.join(", "),
    }
}

/// `$5.00`, with more digits only when the sum has them.
pub fn money(money: Money) -> String {
    let whole = money.nanos / 1_000_000_000;
    let mut fraction = format!("{:09}", money.nanos % 1_000_000_000);
    while fraction.len() > 2 && fraction.ends_with('0') {
        fraction.pop();
    }
    match money.currency {
        "USD" => format!("${whole}.{fraction}"),
        other => format!("{other} {whole}.{fraction}"),
    }
}

/// The two largest units of a length of time: `1 hour 15 minutes`.
pub fn span(ms: u64) -> String {
    let mut left = ms;
    let mut parts = Vec::new();
    for (unit, name) in [
        (86_400_000, "day"),
        (3_600_000, "hour"),
        (60_000, "minute"),
        (1_000, "second"),
        (1, "millisecond"),
    ] {
        let units = left / unit;
        if units != 0 && parts.len() < 2 {
            let plural = if units == 1 { "" } else { "s" };
            parts.push(format!("{} {name}{plural}", count(units)));
            left %= unit;
        }
    }
    if parts.is_empty() {
        return "0 seconds".to_owned();
    }
    parts.join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_read_as_a_reader_of_the_phrases_writes_them() {
        assert_eq!(
            [999, 1_000, 1_234_567].map(count),
            ["999", "1,000", "1,234,567"]
        );
        for (list, total, read) in [
            (vec!["Mara"], 1, "Mara"),
            (vec!["Mara", "Sable"], 2, "Mara and Sable"),
            (vec!["Mara", "Sable", "Wren"], 3, "Mara, Sable and Wren"),
            (
                vec!["Mara", "Sable", "Wren"],
                7,
                "Mara, Sable, Wren and 4 more",
            ),
        ] {
            assert_eq!(names(&Names::new(list, total)), read);
        }
        let usd = |nanos| Money {
            nanos,
            currency: "USD",
        };
        assert_eq!(money(usd(5_000_000_000)), "$5.00");
        assert_eq!(money(usd(1_234_500_000)), "$1.2345");
        for (ms, read) in [
            (0, "0 seconds"),
            (60_000, "1 minute"),
            (75 * 60_000, "1 hour 15 minutes"),
            (26 * 3_600_000 + 60_000, "1 day 2 hours"),
        ] {
            assert_eq!(span(ms), read);
        }
    }
}
