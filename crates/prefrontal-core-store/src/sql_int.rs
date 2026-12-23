use std::num::TryFromIntError;

use rusqlite::{Error, Result, Row};

pub(crate) fn bind(value: impl TryInto<i64, Error = TryFromIntError>) -> Result<i64> {
    value
        .try_into()
        .map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))
}

pub(crate) fn get<T: TryFrom<i64>>(row: &Row<'_>, index: usize) -> Result<T> {
    decode(row.get(index)?, index)
}

pub(crate) fn get_optional<T: TryFrom<i64>>(row: &Row<'_>, index: usize) -> Result<Option<T>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| decode(value, index))
        .transpose()
}

fn decode<T: TryFrom<i64>>(value: i64, index: usize) -> Result<T> {
    T::try_from(value).map_err(|_| Error::IntegralValueOutOfRange(index, value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsigned_sql_edges_reject_integers_outside_the_destination_range() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let negative = conn.query_row("SELECT -1", [], |row| get::<u64>(row, 0));
        assert!(matches!(
            negative,
            Err(Error::IntegralValueOutOfRange(0, -1))
        ));
        let missing = conn.query_row("SELECT NULL", [], |row| get_optional::<u64>(row, 0));
        assert_eq!(missing.unwrap(), None);
        assert!(matches!(
            bind(u64::MAX),
            Err(Error::ToSqlConversionFailure(_))
        ));
    }
}
