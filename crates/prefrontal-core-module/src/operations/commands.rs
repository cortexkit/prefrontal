use super::*;

pub(super) static DESCRIBE: Row = Row {
    through: Through::Nothing,
    terminal: Terminal::Served,
    ..query("commands.describe")
};

pub(super) static PREVIEW: Row = Row {
    through: Through::Nothing,
    terminal: Terminal::Served,
    ..query("commands.preview")
};

pub(super) static RUN: Row = Row {
    through: Through::Nothing,
    terminal: Terminal::Served,
    ..mutate("commands.run")
};
