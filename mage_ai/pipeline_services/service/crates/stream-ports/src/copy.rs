//! How far a change-capture source's initial copy is: rows read per table, and once a table
//! is read through, the position of its last row. PostgreSQL and MySQL CDC share it.

use crate::TableCopy;

struct CopiedTable {
    table: String,
    /// Rows by the server's estimate, none when it has none: what is left of them is the
    /// source's lag while it copies.
    estimate: Option<i64>,
    copied: i64,
    /// Once every row was read: the position of its last row, done when the sinks took it.
    last: Option<u64>,
}

/// The tables of an initial copy, in the order they are read.
#[derive(Default)]
pub struct CopyProgress {
    tables: Vec<CopiedTable>,
}

impl CopyProgress {
    /// Tables by name with their estimated rows, in the order the copy reads them.
    pub fn new(tables: impl IntoIterator<Item = (String, Option<i64>)>) -> Self {
        CopyProgress {
            tables: tables
                .into_iter()
                .map(|(table, estimate)| CopiedTable {
                    table,
                    estimate,
                    copied: 0,
                    last: None,
                })
                .collect(),
        }
    }

    pub fn len(&self) -> usize {
        self.tables.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// The rows of every table by the estimates the server has.
    pub fn estimate(&self) -> i64 {
        self.tables.iter().filter_map(|t| t.estimate).sum()
    }

    /// The copy read a row of the table at `index`: the tables before it were read through
    /// `delivered`, the last position handed over before this row.
    pub fn row(&mut self, index: usize, delivered: u64) {
        self.reached(index, delivered);
        if let Some(table) = self.tables.get_mut(index) {
            table.copied += 1;
        }
    }

    /// The copy read every table, through `delivered`; returns the rows read.
    pub fn finished(&mut self, delivered: u64) -> i64 {
        self.reached(self.tables.len(), delivered);
        self.tables.iter().map(|t| t.copied).sum()
    }

    fn reached(&mut self, index: usize, delivered: u64) {
        for table in self.tables.iter_mut().take(index) {
            table.last.get_or_insert(delivered);
        }
    }

    /// The rows left by the estimates.
    pub fn left(&self) -> i64 {
        self.tables
            .iter()
            .map(|t| (t.estimate.unwrap_or(0) - t.copied).max(0))
            .sum()
    }

    /// Each table's progress; a table is done when the sinks took its last row, that is
    /// when `committed` reached it.
    pub fn progress(&self, committed: u64) -> Vec<TableCopy> {
        self.tables
            .iter()
            .map(|t| TableCopy {
                table: t.table.clone(),
                estimate: t.estimate,
                copied: t.copied,
                done: t.last.is_some_and(|last| committed >= last),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_is_done_once_the_sinks_took_its_last_row() {
        let mut copy = CopyProgress::new([("a".to_string(), Some(2)), ("b".to_string(), None)]);
        assert_eq!((copy.len(), copy.estimate(), copy.left()), (2, 2, 2));
        copy.row(0, 0);
        copy.row(0, 1);
        // The first row of b: a was read through position 2.
        copy.row(1, 2);
        assert_eq!(copy.left(), 0);
        let progress = copy.progress(1);
        assert_eq!((progress[0].copied, progress[0].done), (2, false));
        assert!(copy.progress(2)[0].done);
        assert!(!copy.progress(2)[1].done);
        assert_eq!(copy.finished(3), 3);
        assert!(copy.progress(3)[1].done);
        assert!(CopyProgress::default().is_empty());
    }
}
