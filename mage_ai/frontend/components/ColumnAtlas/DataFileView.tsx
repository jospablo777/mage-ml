// A data file of the project (CSV, TSV, JSON lines, Parquet, Arrow) opened from the file
// tree, shown in Column Atlas: the rows, and summaries over the whole file. Text formats
// are converted once on the server (mage_ai/column_atlas/files.py); meanwhile the view says
// so and asks again. The file's text stays one click away for text formats.
import { useContext, useEffect, useLayoutEffect, useRef, useState } from 'react';
import styled, { ThemeContext } from 'styled-components';

import { FONT_FAMILY_REGULAR } from '@oracle/styles/fonts/primary';

import { atlasClient, isAbort } from './client';
import { ColumnAtlas } from './ColumnAtlas';
import { resetViewState, sourceKey, subscribeVersion } from './store';
import { themeVariables } from './styles';
import { AtlasMetadata, AtlasReading, FileAtlasSource } from './types';

const DIRECT = ['.parquet', '.pq', '.arrow', '.ipc', '.feather'];
const TEXT = ['.csv', '.tsv', '.tab', '.jsonl', '.ndjson'];
// Larger text files are not loaded into the browser's editor.
export const TEXT_VIEW_LIMIT_BYTES = 5 * 1024 * 1024;
const POLL_MS = 1000;
const MIN_HEIGHT = 320;

export function isDataFilePath(path?: string | null): boolean {
  const lower = (path || '').toLowerCase();
  return [...DIRECT, ...TEXT].some(extension => lower.endsWith(extension));
}

export function isTextDataFilePath(path?: string | null): boolean {
  const lower = (path || '').toLowerCase();
  return TEXT.some(extension => lower.endsWith(extension));
}

export function formatBytes(bytes?: number | null): string {
  if (bytes === null || bytes === undefined) return '';
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  if (bytes < 1024 ** 3) return `${(bytes / 1024 ** 2).toFixed(1)} MB`;
  return `${(bytes / 1024 ** 3).toFixed(2)} GB`;
}

const Root = styled.div`
  font-family: ${FONT_FAMILY_REGULAR};
`;

const Message = styled.div`
  align-items: flex-start;
  border: 1px solid var(--ca-border);
  border-radius: 8px;
  color: var(--ca-muted);
  display: flex;
  flex-direction: column;
  font-size: 13px;
  gap: 12px;
  justify-content: center;
  min-height: 160px;
  padding: 24px;

  strong {
    color: var(--ca-text);
  }

  pre {
    color: var(--ca-text);
    margin: 0;
    white-space: pre-wrap;
    word-break: break-word;
  }
`;

const Bar = styled.div`
  align-items: center;
  color: var(--ca-muted);
  display: flex;
  font-size: 12px;
  gap: 12px;
  justify-content: space-between;
  min-height: 32px;
  padding: 0 4px 8px;
`;

const Note = styled.div`
  border: 1px solid var(--ca-warning);
  border-radius: 6px;
  color: var(--ca-text);
  font-size: 12px;
  margin-bottom: 8px;
  padding: 8px 12px;
`;

const TextButton = styled.button`
  background: transparent;
  border: 1px solid var(--ca-border-strong);
  border-radius: 6px;
  color: var(--ca-text);
  cursor: pointer;
  font-size: 12px;
  padding: 4px 10px;

  &:hover {
    border-color: var(--ca-accent);
  }
`;

type State =
  | { kind: 'opening' }
  | { kind: 'reading'; reading: AtlasReading }
  | { kind: 'failed'; message: string }
  | { kind: 'ready'; metadata: AtlasMetadata };

type DataFileViewProps = {
  filePath: string;
  // Shows the file's text instead (text formats under TEXT_VIEW_LIMIT_BYTES).
  onOpenText?: () => void;
};

// The file editor gets paths URL-encoded (file_contents decodes them once): the same here.
function decodedPath(path: string): string {
  try {
    return decodeURIComponent(path);
  } catch {
    return path;
  }
}

export function DataFileView({ filePath: encodedPath, onOpenText }: DataFileViewProps) {
  const filePath = decodedPath(encodedPath);
  const theme = useContext(ThemeContext);
  const [state, setState] = useState<State>({ kind: 'opening' });
  const [reload, setReload] = useState(0);
  const [height, setHeight] = useState(MIN_HEIGHT);
  const rootRef = useRef<HTMLDivElement>(null);
  const source: FileAtlasSource = { file_path: filePath };
  const key = sourceKey(source);
  const shownVersion = useRef<string | null>(null);

  // A query answered with a newer version of the file: it changed on disk.
  useEffect(
    () =>
      subscribeVersion(key, version => {
        if (shownVersion.current && shownVersion.current !== version) {
          setReload(count => count + 1);
        }
      }),
    [key],
  );

  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | null = null;
    const ask = () => {
      atlasClient
        .metadata(source, controller.signal)
        .then((result: AtlasMetadata | AtlasReading) => {
          if ((result as AtlasReading)?.state === 'reading') {
            setState({ kind: 'reading', reading: result as AtlasReading });
            timer = setTimeout(ask, POLL_MS);
            return;
          }
          const metadata = result as AtlasMetadata;
          if (shownVersion.current && shownVersion.current !== metadata.source_version) {
            // Filters and sort name columns by position; a changed file voids them.
            resetViewState(key);
          }
          shownVersion.current = metadata.source_version;
          setState({ kind: 'ready', metadata });
        })
        .catch(error => {
          if (isAbort(error)) return;
          setState({ kind: 'failed', message: error?.message || String(error) });
        });
    };
    ask();
    return () => {
      controller.abort();
      if (timer) clearTimeout(timer);
    };
    // key stands for the source.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, reload]);

  // The explorer fills the editor's height below its own top.
  useLayoutEffect(() => {
    const measure = () => {
      const top = rootRef.current?.getBoundingClientRect().top ?? 0;
      setHeight(Math.max(MIN_HEIGHT, Math.floor(window.innerHeight - top - 52)));
    };
    measure();
    window.addEventListener('resize', measure);
    return () => window.removeEventListener('resize', measure);
  }, [state.kind]);

  const name = filePath.split('/').pop();
  const bytes = state.kind === 'ready'
    ? state.metadata.file_bytes
    : state.kind === 'reading' ? state.reading.bytes : null;
  const textAllowed = !!onOpenText && isTextDataFilePath(filePath)
    && (bytes === null || bytes === undefined || bytes <= TEXT_VIEW_LIMIT_BYTES);
  const textButton = onOpenText && isTextDataFilePath(filePath) && (
    textAllowed ? (
      <TextButton onClick={onOpenText} type="button">Open as text</TextButton>
    ) : (
      <span>{`${name} is ${formatBytes(bytes)}; shown as a table only`}</span>
    )
  );

  return (
    <Root
      aria-label={`Data file ${name}`}
      data-testid="data-file-view"
      ref={rootRef}
      style={themeVariables(theme)}
    >
      <Bar>
        <span>{[name, formatBytes(bytes)].filter(Boolean).join(' · ')}</span>
        {textButton}
      </Bar>
      {state.kind === 'opening' && <Message aria-busy>Opening {name}…</Message>}
      {state.kind === 'reading' && (
        <Message aria-busy role="status">
          <strong>Reading {name}</strong>
          <span>
            {`${formatBytes(state.reading.bytes)}, ${Math.round(state.reading.seconds)} s. `}
            The table opens when the file has been read once; later visits open at once.
          </span>
        </Message>
      )}
      {state.kind === 'failed' && (
        <Message role="alert">
          <strong>{name} cannot be shown as a table</strong>
          <pre>{state.message}</pre>
        </Message>
      )}
      {state.kind === 'ready' && (
        <>
          {state.metadata.note && <Note role="note">{state.metadata.note}</Note>}
          <ColumnAtlas
            height={height - (state.metadata.note ? 44 : 0)}
            metadata={state.metadata}
            mode="inline"
            source={source}
          />
        </>
      )}
    </Root>
  );
}
