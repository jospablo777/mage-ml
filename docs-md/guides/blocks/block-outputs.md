# Block outputs

*What a block can return, how MageML stores it, and what the next block receives.*

A block's return value is stored, shown under the block, and passed to the blocks after it.
This page says how each kind of value travels, so the next block receives what you
returned.

## What the next block receives

| The block returns | Stored as | The next block receives |
|---|---|---|
| A pandas DataFrame or Series | Parquet | The same frame: dtypes, index, column names and missing values kept |
| A pandas DataFrame Parquet cannot hold: a column of your own objects, repeated column names, names that are equal as text (`1` and `"1"`) | Pickle, with a warning in the block's log saying why | The same frame. SQL blocks and other languages cannot read it |
| A Polars DataFrame or LazyFrame | Parquet (a LazyFrame is computed when stored) | The same type: a DataFrame, or a LazyFrame that reads the stored data |
| A pyarrow Table, a NumPy array | A file of its own kind | The same type |
| A dict, a string, a number | JSON | The same value |
| A set or frozenset | Pickle | The same set |
| An object of your own class (including one defined in the block's file) | Pickle (with the class itself when needed) | The same object |
| A list | One output per element: `output_0`, `output_1`, ... | Its first element as the first argument, the others after it |
| A dict or list holding values JSON cannot (frames with a `Period`, bytes; a dynamic block's items) | Pickle, with a warning | The same value |
| `None` | Nothing | An empty dict, `{}` |
| A generator or iterator | Its type name, with a warning: it can be read only once | Its type name. Return `list(...)` of it instead |

### Lists are several outputs

A block that returns a list gives each element as a separate output, as Mage always has:

```python
@data_loader
def load(*args, **kwargs):
    return [orders, customers]  # two outputs

@transformer
def join(orders, customers, *args, **kwargs):
    ...
```

So a list of records reaches the next block as its first record. MageML says so in the
block's log when it returns a list of plain values (records, numbers, text). To pass a whole
list as one value, return it as a DataFrame or inside a dict:

```python
    return {'records': records}
```

## What the editor shows

- A table shows a sample of its rows. Columns that cannot be written as JSON (a pandas
  `Period`, for example) show as text, and missing values stay empty.
- An output that cannot be shown at all says so in its place ("This output could not be
  shown: ... It is stored"), and the rest of the page works: the output is stored and the
  next blocks receive it.
- A dict or list nested more than 20 levels deep shows `{...}` or `[...]` below that depth;
  it is stored whole.

## Between languages

- **R blocks** receive Python's tables through Arrow. Columns with repeated names are
  renamed as R's `make.unique()` does (`a`, `a.1`), with a warning, since R's data frames
  need unique names.
- **R complex numbers** have no Arrow type: a complex column reaches the next blocks as text
  (`"1+2i"`), with a warning; `as.complex()` reads it back.
- **SQL blocks** read pandas, Polars and Arrow tables. They cannot read a frame stored with
  pickle (see the table above).

## From a Python worker

A block in a [Python worker](../pipelines/python-workers.md) runs in its own process, on its
own pandas (2 or 3) and Polars. Its outputs reach the next block as above, checked for every
value of this page on pandas 2.3 and 3.0 workers, with these differences:

- A **LazyFrame** arrives as a DataFrame: the worker runs the plan and sends the table, since a
  plan cannot leave its process.
- A **generator** stops the block, with a message to return `list(...)` of it: a generator
  runs inside the block's process.
- **Objects of a class defined in the block's file** reach the next block as objects, with
  their class stored with them (cloudpickle). A worker without cloudpickle uses MageML's,
  and only that package.

## Known limits

- A `DatetimeIndex` comes back without its `freq` (Parquet does not store it); its values
  and time zone are kept.
- A `string[python]` column comes back with pandas' default string storage, with the same
  values.
- A DataFrame with rows but no columns reaches the next block with no rows.
