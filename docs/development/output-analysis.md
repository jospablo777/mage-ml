# Output analysis

After a block runs in the editor, `Block.analyze_outputs` profiles each pandas output
(sampled to 100,000 rows, skipped past 100 columns) with `data_cleaner.clean(...,
transform=False)` and stores `metadata.json`, `statistics.json`, `insights.json` and
`suggestions.json` next to the output. The block's run waits for it.

## Rust kernels

Parts of the analysis run in Rust, in `column_atlas_native` (`rust/column_atlas/src/cleaner.rs`).
Each kernel replaces one Python function and gives the same result: the stored JSON is
the same text. `mage_ai/data_cleaner/analysis/native.py` hands the columns over as an
Arrow IPC stream and falls back to the Python function when a kernel does not take a
column or fails.

| Kernel | Python function | 100,000 rows of 50 columns (5 datetime, 25 text) |
| --- | --- | --- |
| `analysis_time_series` | `charts.build_time_series_data` | 0.99 s to 0.11 s |
| `analysis_text_statistics` | the TEXT statistics of `StatisticsCalculator` | statistics stage 1.24 s to 0.70 s (5 of the 50 columns TEXT) |
| `analysis_infer_text_type` | `column_type_detector.infer_object_type` | type inference 0.54 s to 0.07 s (25 of the 50 columns text) |
| `analysis_column_statistics` | `StatisticsCalculator.statistics_overview`, per column | statistics 1.22 s to 0.35 s (with the text kernel inside) |
| pyarrow `utf8_trim` (no kernel) | `clean_series`' first step for text columns | cleaning 0.35 s to 0.04 s |
| `analysis_capitalization` | `StandardizeCapitalizationSubRule.evaluate` (suggestions) | suggestions 0.58 s to 0.14 s (20 of the 50 columns category, text or email) |

Columns the kernels take: int64, float64 and bool; datetime64 of any resolution, with or
without a time zone; pandas `str` columns; object columns holding only str (or only
bool), checked with `pd.api.types.infer_dtype`. Other columns (int32, float32, nullable
extension types, lists, mixed objects) run the Python function. So does a feature listed
twice.

Text: lengths in characters; words after the punctuation becomes spaces, lowercasing,
stripping and splitting on whitespace. Python's whitespace (`str.isspace`) and pyarrow's
(pandas `str` columns) are the same set, checked on every code point. Their lowercase
differs on 'İ', on 'Σ' (Python lowers it by context) and on letters newer than Python
3.12's Unicode 15; a column holding one of them runs Python. Elsewhere Rust's lowercase
is Python's, checked on every code point against `tests/golden/python_lower.txt`.

Type inference on text: the type patterns of `column_type_detector`, matched as pandas
matches them on a `str` column (the inference casts every column with `astype(str)`):
pyarrow's RE2 with the pattern wrapped in `^(...)`, so `\d` is `[0-9]`, `\s` is
`[\t\n\f\r ]` and `$` is the end of the text. `re2_match_pattern` translates them,
checked against `tests/golden/regex_matches.json`. A column of integers in text that is
neither phone numbers nor zip codes by its name runs Python, which decides by an int64
cast.

Golden fixtures: `python scripts/analysis/golden.py` writes them from Python and pandas.

Text cleaning (quotes and spaces stripped from both ends, empty text null) runs as
pyarrow's `utf8_trim` on the Arrow buffers; the result is the `str` column Python's
`apply` and `map` make, for `str` and object columns alike.

Column statistics: number columns (int64, float64), categories and true-or-false
(int64, float64, bool, text), text, datetime, and email, phone number and zip code text
columns; list columns and phone numbers or zip codes held as numbers run Python. Invalid
values are those `find_syntax_errors` finds: no match of the type's pattern and no
leading 'invalid' or 'missing'. Emails match as they are, so an object column uses
Python's `re` (where `$` also matches before a final newline) and a `str` column RE2;
phone numbers and zip codes match after `astype(str)`, so RE2. `python_match_pattern`
translates the Python flavor, checked against the same fixture. Value-count keys are Python's
`str` of each value: floats by `repr`, timestamps as pandas prints them (UTC, the
fraction to 6 or 9 digits). The mode follows Python's `in [None, np.nan]`, which holds
for None and the `np.nan` object only: a float column whose most frequent value is NaN
has NaN as its mode; a `str` column skips it. A falsy mode (0, False) has a mode ratio
of 0. Quartiles are numpy's 'nearest' (the virtual index rounded half to even). Skew and
variance follow pandas' `nanskew` and `nanvar`; integer means sum in numpy's cast
buffers, integer variances on float64 values.

`MAGE_ANALYSIS_NATIVE=off` turns the kernels off.

## Matching pandas exactly

- Sums are numpy's: `0.0 + pairwise(values)` (8 accumulators, blocks of 128, halves cut at
  multiples of 8). An int64 column averaged as float64 is cast in numpy's 8,192-value
  buffers, each summed pairwise. Integer sums wrap on overflow, as numpy's do.
- Medians are numpy's mean of the middle value or values (`0.0 + x`, so `-0.0` gives
  `0.0`).
- Value counts are ordered by count, ties by first appearance; `-0.0` and `0.0` count as
  one value, shown as the first that appeared.
- `Timestamp.timestamp()` is `round(value / units per second, 6)`; bucket edges are
  `build_buckets`'s, with Python's `round` (half to even on the exact binary value).
- Between `-0.0` and `0.0`, numpy's `min`, `max` and quartiles pick either zero, by its
  partition and the platform: a float column holding `-0.0` runs Python.

Test: `mage_ai/tests/data_cleaner/test_native_kernels.py` compares the stored JSON of
both paths on random frames (every column kind, nulls, ties, overflowing sums, every
datetime resolution and zone, empty buckets, one value, no features).
