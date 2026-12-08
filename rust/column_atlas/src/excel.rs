//! The first sheet of a workbook as a frame (F1): `.xlsx`, `.xlsm`, `.xlsb`, `.xls` and
//! `.ods`, read with calamine. The first row names the columns. A column whose cells are
//! all numbers is a number column (Int64 when each is whole), all true or false a boolean
//! one, all dates a datetime one; any other mix is text, each cell as the sheet shows its
//! value, so nothing is dropped. Empty cells are nulls.

use calamine::{open_workbook_auto, Data, DataType as CellType, Reader};
use polars::prelude::*;

use crate::error::AtlasError;

/// The frame of the workbook's first sheet, the sheet's name, and every sheet's name.
pub fn first_sheet(path: &str) -> Result<(DataFrame, String, Vec<String>), AtlasError> {
    let mut workbook = open_workbook_auto(path)
        .map_err(|error| AtlasError::invalid(format!("Not a workbook: {error}")))?;
    let sheets = workbook.sheet_names();
    let Some(sheet) = sheets.first().cloned() else {
        return Err(AtlasError::invalid("The workbook has no sheets"));
    };
    let range = workbook
        .worksheet_range(&sheet)
        .map_err(|error| AtlasError::invalid(format!("Sheet {sheet}: {error}")))?;
    let mut rows = range.rows();
    let header: Vec<String> = rows
        .next()
        .map(|cells| cells.iter().map(ToString::to_string).collect())
        .unwrap_or_default();
    let body: Vec<&[Data]> = rows.collect();
    let width = header
        .len()
        .max(body.iter().map(|row| row.len()).max().unwrap_or(0));
    let names = column_names(&header, width);
    let columns = (0..width)
        .zip(names)
        .map(|(index, name)| column(&name, body.iter().map(|row| row.get(index))))
        .collect::<Vec<_>>();
    let frame = DataFrame::new(body.len(), columns).map_err(AtlasError::from)?;
    Ok((frame, sheet, sheets))
}

/// The header's names; an empty one is `column_<n>`, and a repeated one gets `_2`, `_3`.
fn column_names(header: &[String], width: usize) -> Vec<String> {
    let mut seen = std::collections::HashMap::<String, usize>::new();
    (0..width)
        .map(|index| {
            let base = header
                .get(index)
                .map(|name| name.trim().to_string())
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| format!("column_{}", index + 1));
            let count = seen.entry(base.clone()).or_insert(0);
            *count += 1;
            if *count == 1 {
                base
            } else {
                format!("{base}_{count}")
            }
        })
        .collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Empty,
    Int,
    Float,
    Bool,
    Date,
    Text,
}

fn kind_of(cell: &Data) -> Kind {
    match cell {
        Data::Empty => Kind::Empty,
        Data::Int(_) => Kind::Int,
        Data::Float(f) if f.fract() == 0.0 && f.abs() < 9.0e15 => Kind::Int,
        Data::Float(_) => Kind::Float,
        Data::Bool(_) => Kind::Bool,
        Data::DateTime(_) | Data::DateTimeIso(_) if cell.as_datetime().is_some() => Kind::Date,
        _ => Kind::Text,
    }
}

/// The kind that holds every cell: numbers widen to Float, any other mix is Text.
fn column_kind<'a>(cells: impl Iterator<Item = Option<&'a Data>>) -> Kind {
    cells
        .flatten()
        .map(kind_of)
        .fold(Kind::Empty, |kind, cell| match (kind, cell) {
            (kind, Kind::Empty) | (Kind::Empty, kind) => kind,
            (a, b) if a == b => a,
            (Kind::Int | Kind::Float, Kind::Int | Kind::Float) => Kind::Float,
            _ => Kind::Text,
        })
}

fn column<'a>(name: &str, cells: impl Iterator<Item = Option<&'a Data>> + Clone) -> Column {
    let name = PlSmallStr::from(name);
    match column_kind(cells.clone()) {
        Kind::Int => Column::new(
            name,
            cells
                .map(|cell| match cell {
                    Some(Data::Int(i)) => Some(*i),
                    Some(Data::Float(f)) => Some(whole(*f)),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ),
        Kind::Float => Column::new(
            name,
            cells
                .map(|cell| cell.and_then(CellType::as_f64))
                .collect::<Vec<_>>(),
        ),
        Kind::Bool => Column::new(
            name,
            cells
                .map(|cell| cell.and_then(CellType::get_bool))
                .collect::<Vec<_>>(),
        ),
        Kind::Date => {
            let micros: Vec<Option<i64>> = cells
                .map(|cell| {
                    cell.and_then(CellType::as_datetime)
                        .map(|t| t.and_utc().timestamp_micros())
                })
                .collect();
            Column::new(name, micros)
                .cast(&DataType::Datetime(TimeUnit::Microseconds, None))
                .expect("Int64 casts to Datetime")
        }
        Kind::Text | Kind::Empty => Column::new(
            name,
            cells
                .map(|cell| match cell {
                    None | Some(Data::Empty) => None,
                    Some(cell) => Some(cell.to_string()),
                })
                .collect::<Vec<_>>(),
        ),
    }
}

/// A whole float (checked by `kind_of`) as an integer.
#[allow(
    clippy::cast_possible_truncation,
    reason = "a whole value under 9e15, which an i64 holds exactly"
)]
fn whole(value: f64) -> i64 {
    value as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_fill_gaps_and_repeats() {
        let header = vec!["id".to_string(), String::new(), "id".to_string()];
        assert_eq!(
            column_names(&header, 4),
            ["id", "column_2", "id_2", "column_4"]
        );
    }

    #[test]
    fn kinds_widen_numbers_and_keep_mixes_as_text() {
        let int = Data::Int(1);
        let whole = Data::Float(2.0);
        let half = Data::Float(2.5);
        let text = Data::String("x".into());
        let empty = Data::Empty;
        assert!(column_kind([Some(&int), Some(&whole), None].into_iter()) == Kind::Int);
        assert!(column_kind([Some(&int), Some(&half)].into_iter()) == Kind::Float);
        assert!(column_kind([Some(&half), Some(&text)].into_iter()) == Kind::Text);
        assert!(column_kind([Some(&empty), None].into_iter()) == Kind::Empty);
    }
}
