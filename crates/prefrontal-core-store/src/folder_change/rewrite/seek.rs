use rusqlite::{params_from_iter, Connection, OptionalExtension, Row, ToSql};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum Key {
    Text(String),
    Number(i64),
}

impl ToSql for Key {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        match self {
            Self::Text(value) => value.to_sql(),
            Self::Number(value) => value.to_sql(),
        }
    }
}

/// A fixed index order. Each seek fixes earlier columns with equality and
/// ranges over just the next one, including when its order is descending.
pub(super) struct Seek {
    pub table: &'static str,
    pub index: &'static str,
    pub id: &'static str,
    pub fields: &'static [(&'static str, bool)],
    pub filter: &'static str,
}

impl Seek {
    fn queries<'a>(
        &'a self,
        fixed: &'a [(&str, &str, &dyn ToSql)],
        cursor_len: usize,
    ) -> impl Iterator<Item = (String, usize)> + 'a {
        let fields = self
            .fields
            .iter()
            .map(|(field, _)| *field)
            .collect::<Vec<_>>()
            .join(",");
        let order = self
            .fields
            .iter()
            .map(|(field, desc)| {
                if *desc {
                    format!("{field} DESC")
                } else {
                    field.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        let base = format!(
            "SELECT {},{fields} FROM {} INDEXED BY {} WHERE {}",
            self.id, self.table, self.index, self.filter
        );
        (0..cursor_len.max(1)).rev().map(move |at| {
            let mut sql = base.clone();
            for &(field, op, _) in fixed {
                sql.push_str(&format!(" AND {field}{op}?"));
            }
            let key_count = (at + 1).min(cursor_len);
            for (i, &(field, desc)) in self.fields.iter().take(key_count).enumerate() {
                let op = if i < at {
                    "="
                } else if desc {
                    "<"
                } else {
                    ">"
                };
                sql.push_str(&format!(" AND {field}{op}?"));
            }
            sql.push_str(&format!(" ORDER BY {order} LIMIT 1"));
            (sql, key_count)
        })
    }

    fn query(
        &self,
        conn: &Connection,
        fixed: &[(&str, &str, &dyn ToSql)],
        last: &[Key],
    ) -> rusqlite::Result<Option<(String, Vec<Key>)>> {
        let read = |r: &Row<'_>| {
            let keys = (1..=self.fields.len())
                .map(|i| {
                    if r.get_ref(i)?.data_type() == rusqlite::types::Type::Integer {
                        r.get(i).map(Key::Number)
                    } else {
                        r.get(i).map(Key::Text)
                    }
                })
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((r.get(0)?, keys))
        };
        for (sql, key_count) in self.queries(fixed, last.len()) {
            let bind = fixed
                .iter()
                .map(|&(_, _, value)| value)
                .chain(last[..key_count].iter().map(|key| key as &dyn ToSql));
            let candidate = conn
                .prepare_cached(&sql)?
                .query_row(params_from_iter(bind), read)
                .optional()?;
            if candidate.is_some() {
                return Ok(candidate);
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    pub(super) fn plan_sql(&self, field: &str, subtree: bool) -> Vec<String> {
        let scope = [(field, "=", &"" as &dyn ToSql)];
        let range = [(field, ">=", &"" as &dyn ToSql), (field, "<", &"")];
        let render = |fixed| {
            self.queries(fixed, 0)
                .chain(self.queries(fixed, self.fields.len()))
                .map(|(sql, _)| sql)
        };
        if subtree {
            render(&scope[..]).chain(render(&range[..])).collect()
        } else {
            render(&scope[..]).collect()
        }
    }

    pub fn scoped(
        &self,
        conn: &Connection,
        field: &str,
        value: &str,
        last: &[Key],
    ) -> rusqlite::Result<Option<(String, Vec<Key>)>> {
        self.query(conn, &[(field, "=", &value)], last)
    }

    pub fn subtree(
        &self,
        conn: &Connection,
        field: &str,
        root: &str,
        last: &[Key],
    ) -> rusqlite::Result<Option<(String, Vec<Key>)>> {
        let (lower, upper) = below(root);
        let exact = match last.first() {
            None => self.scoped(conn, field, root, &[])?,
            Some(Key::Text(path)) if path == root => self.scoped(conn, field, root, last)?,
            _ => None,
        };
        if exact.is_some() {
            return Ok(exact);
        }
        self.query(conn, &[(field, ">=", &lower), (field, "<", &upper)], last)
    }
}

/// The range of the paths below `root`: from its separator up to the character
/// after it. Windows paths are stored with the separator that the root has.
pub(in crate::folder_change) fn below(root: &str) -> (String, String) {
    let (separator, after) = if root.contains('\\') && !root.contains('/') {
        ('\\', ']')
    } else {
        ('/', '0')
    };
    let root = root.trim_end_matches(separator);
    (format!("{root}{separator}"), format!("{root}{after}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_range_below_a_folder_holds_its_subfolders_and_no_neighbour() {
        for (root, inside, neighbour) in [
            ("/work/a", "/work/a/b", "/work/ab"),
            ("/work/a/", "/work/a/b", "/work/a-b/c"),
            (r"C:\work\a", r"C:\work\a\b", r"C:\work\ab"),
            (r"C:\work\a", r"C:\work\a\b", r"C:\work\a-b\c"),
        ] {
            let (lower, upper) = below(root);
            let holds = |path: &str| path >= lower.as_str() && path < upper.as_str();
            assert!(holds(inside), "{root}: {inside}");
            assert!(!holds(neighbour), "{root}: {neighbour}");
        }
    }
}
