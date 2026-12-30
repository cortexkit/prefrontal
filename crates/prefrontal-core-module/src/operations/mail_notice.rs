use super::*;

const fn own_route(row: Row) -> Row {
    Row {
        through: Through::Nothing,
        terminal: Terminal::Served,
        plain: Some("not_permitted"),
        ..row
    }
}

pub(super) static SUBMIT: Row = own_route(mutate("mail_notice.submit"));
pub(super) static WITHDRAW: Row = own_route(mutate("mail_notice.withdraw"));
pub(super) static READ: Row = own_route(query("mail_notice.read"));
pub(super) static CLOSE: Row = own_route(mutate("mail_notice.close"));
