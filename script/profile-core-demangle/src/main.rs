use std::io::{self, BufRead, Write};

fn main() -> io::Result<()> {
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    for line in io::stdin().lock().lines() {
        let symbol = line?;
        match rustc_demangle::try_demangle(&symbol) {
            Ok(name) => writeln!(out, "{name:#}")?,
            Err(_) => writeln!(out, "{symbol}")?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn demangles_legacy_and_v0_symbols_without_hashes() {
        for (symbol, expected) in [
            (
                "_ZN22prefrontal_core_module8worktree4scan17h0123456789abcdefE",
                "prefrontal_core_module::worktree::scan",
            ),
            (
                "_RNvCs7qIBXlq9YBB_18ck_prefrontal_core4main",
                "ck_prefrontal_core::main",
            ),
        ] {
            assert_eq!(
                format!("{:#}", rustc_demangle::try_demangle(symbol).unwrap()),
                expected
            );
        }
    }
}
