// Which project files Column Atlas shows, by extension (pure: tests/unit/column_atlas_paths).
// Parquet and Arrow are read as they are; the rest are converted once on the server
// (mage_ai/column_atlas/files.py, the same lists).

const DIRECT = ['.parquet', '.pq', '.arrow', '.ipc', '.feather'];
const TEXT = ['.csv', '.tsv', '.tab', '.jsonl', '.ndjson'];
const JSON_FILES = ['.json'];
const COMPRESSED = [...TEXT, ...JSON_FILES].flatMap(
  extension => ['.gz', '.gzip', '.zst', '.zstd'].map(suffix => `${extension}${suffix}`),
);
const WORKBOOKS = ['.xlsx', '.xlsm', '.xlsb', '.xls', '.ods'];

function endsWithAny(path: string | null | undefined, extensions: string[]): boolean {
  const lower = (path || '').toLowerCase();
  return extensions.some(extension => lower.endsWith(extension));
}

// A folder of Parquet files (a partitioned dataset), opened from the file tree's menu: its
// path ends with a slash.
export function isDataFolderPath(path?: string | null): boolean {
  return decodeURIComponent(path || '').endsWith('/');
}

// Opens as a table first.
export function isDataFilePath(path?: string | null): boolean {
  return isDataFolderPath(path)
    || endsWithAny(path, [...DIRECT, ...TEXT, ...COMPRESSED, ...WORKBOOKS]);
}

// Has text a reader may open instead.
export function isTextDataFilePath(path?: string | null): boolean {
  return endsWithAny(path, [...TEXT, ...JSON_FILES]);
}

// Can be shown as a table: the data files, and JSON (an array of rows).
export function isTableFilePath(path?: string | null): boolean {
  return isDataFilePath(path) || endsWithAny(path, JSON_FILES);
}
