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
    fn query(
        &self,
        conn: &Connection,
        fixed: &[(&str, &str, &dyn ToSql)],
        last: &[Key],
    ) -> rusqlite::Result<Option<(String, Vec<Key>)>> {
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
        for at in (0..=last.len()).rev() {
            if at == last.len() && !last.is_empty() {
                continue;
            }
            let mut sql = base.clone();
            let mut bind: Vec<&dyn ToSql> = Vec::new();
            for &(field, op, value) in fixed {
                sql.push_str(&format!(" AND {field}{op}?"));
                bind.push(value);
            }
            for (i, key) in last.iter().enumerate().take(at + 1) {
                let (field, desc) = self.fields[i];
                let op = if i < at {
                    "="
                } else if desc {
                    "<"
                } else {
                    ">"
                };
                sql.push_str(&format!(" AND {field}{op}?"));
                bind.push(key);
            }
            sql.push_str(&format!(" ORDER BY {order} LIMIT 1"));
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
