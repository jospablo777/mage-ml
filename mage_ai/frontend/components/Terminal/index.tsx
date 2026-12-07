import styled from 'styled-components';
import { useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { ThemeContext } from 'styled-components';

import AuthToken from '@api/utils/AuthToken';
import KernelOutputType from '@interfaces/KernelOutputType';
import dark from '@oracle/styles/themes/dark';
import useStatus from '@utils/models/status/useStatus';
import { ChevronDown, ChevronUp, Close } from '@oracle/icons';
import { fileHref, fileLinks } from './links';
import { useRouter } from 'next/router';
import {
  FONT_SIZE_STORAGE_KEY,
  nextFontSize,
  storedFontSize,
  terminalShortcut,
} from './keys';
import { MONO_FONT_FAMILY_REGULAR } from '@oracle/styles/fonts/primary';
import { OAUTH2_APPLICATION_CLIENT_ID } from '@api/constants';
import { UNIT } from '@oracle/styles/units/spacing';
import { get, set } from '@storage/localStorage';
import { useKeyboardContext } from '@context/Keyboard';

/*
 * The editor's terminal: a terminal emulator (xterm.js) on the server's pty (terminado
 * through terminal_server.py). Every key goes to the shell as typed, its output is applied
 * as a terminal applies it (carriage returns, cursor moves, screen clears), and the pty
 * knows the pane's size. The line editor this replaced printed each redraw of Python 3.13's
 * REPL as a new line, and programs like vim and less did not work (T1).
 */

export const DEFAULT_TERMINAL_UUID = 'terminal';

type TerminalProps = {
  // Kept for the callers that still pass them; the emulator handles editing itself.
  command?: string;
  commandHistory?: string[];
  commandIndex?: number;
  cursorIndex?: number;
  externalKeyboardShortcuts?: (event: any, keyMapping: any, keyHistory: number[]) => boolean;
  focus?: boolean;
  lastMessage: WebSocketEventMap['message'] | null;
  oauthWebsocketData?: {
    api_key: string;
    token: string;
  };
  onFocus?: () => void;
  outputs?: KernelOutputType[];
  // The terminal's output so far, written when the pane opens (switching tabs).
  replay?: string;
  sendMessage: (message: string, keep?: boolean) => void;
  setCommand?: (prev: (value: string) => string) => void;
  setCommandHistory?: (prev: (value: string[]) => string[]) => void;
  setCommandIndex?: (prev: (value: number) => number) => void;
  setCursorIndex?: (prev: (value: number) => number) => void;
  setFocus?: (prev: (value: boolean) => boolean) => void;
  setStdout?: (prev: (value: string) => string) => void;
  stdout?: string;
  uuid?: string;
  width?: number;
};

const WrapperStyle = styled.div<{ background: string; width?: number }>`
  height: 100%;
  position: relative;
  ${props => `
    background-color: ${props.background};
    ${props.width ? `width: ${props.width}px;` : 'width: 100%;'}
  `}
`;

const ContainerStyle = styled.div`
  height: 100%;
  overflow: hidden;
  padding: ${UNIT}px;
  width: 100%;

  .xterm {
    height: 100%;
  }

  .xterm-viewport {
    scrollbar-width: thin;
  }
`;

// Find in the output: top right, over the terminal, as in an editor.
const SearchStyle = styled.div<{ colors: { background: string; border: string; text: string } }>`
  align-items: center;
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  border-radius: ${UNIT / 2}px;
  display: flex;
  gap: ${UNIT / 2}px;
  padding: ${UNIT / 2}px ${UNIT}px;
  position: absolute;
  right: ${UNIT * 3}px;
  top: ${UNIT}px;
  z-index: 3;
  ${props => `
    background-color: ${props.colors.background};
    border: 1px solid ${props.colors.border};
    color: ${props.colors.text};
  `}

  input {
    background: transparent;
    border: none;
    color: inherit;
    font-family: ${MONO_FONT_FAMILY_REGULAR};
    font-size: 13px;
    outline: none;
    width: ${UNIT * 22}px;
  }

  button {
    align-items: center;
    background: transparent;
    border: none;
    border-radius: ${UNIT / 2}px;
    color: inherit;
    cursor: pointer;
    display: flex;
    padding: ${UNIT / 2}px;
  }

  button:hover {
    ${props => `background-color: ${props.colors.border};`}
  }
`;

const CountStyle = styled.span`
  font-size: 12px;
  min-width: ${UNIT * 8}px;
  opacity: 0.75;
  text-align: right;
  white-space: nowrap;
`;

// The font size for a moment after a zoom, bottom right.
const ZoomStyle = styled.div<{ colors: { background: string; border: string; text: string } }>`
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  border-radius: ${UNIT / 2}px;
  bottom: ${UNIT * 2}px;
  font-size: 12px;
  padding: ${UNIT / 2}px ${UNIT}px;
  pointer-events: none;
  position: absolute;
  right: ${UNIT * 3}px;
  z-index: 3;
  ${props => `
    background-color: ${props.colors.background};
    border: 1px solid ${props.colors.border};
    color: ${props.colors.text};
  `}
`;

function isLight(color: string): boolean {
  const hex = /^#([0-9a-f]{6})$/i.exec(color || '');
  if (!hex) {
    return false;
  }
  const value = parseInt(hex[1], 16);
  const [r, g, b] = [(value >> 16) & 255, (value >> 8) & 255, value & 255];
  return (0.299 * r + 0.587 * g + 0.114 * b) / 255 > 0.5;
}

// Opaque colors with 4.5:1 or more against the dark code background (black aside, which
// programs use as a background). The palette's own "light" accents are translucent and
// would draw faded text.
const DARK_ANSI = {
  black: '#5A5D68',
  blue: '#7AA2FF',
  brightBlack: '#8B8E99',
  brightBlue: '#9DBBFF',
  brightCyan: '#96ECFF',
  brightGreen: '#5EE394',
  brightMagenta: '#F59BD8',
  brightRed: '#FF8A9B',
  brightWhite: '#FFFFFF',
  brightYellow: '#FFE385',
  cyan: '#65E3FF',
  green: '#3FD07A',
  magenta: '#F07ACB',
  red: '#FF6B81',
  white: '#C9CBD1',
  yellow: '#FFCC19',
};

// On a light background the bright ANSI colors (white, yellow, cyan) would vanish: these
// are darker steps that keep 4.5:1 or more against it.
const LIGHT_ANSI = {
  black: '#24292F',
  blue: '#0550AE',
  brightBlack: '#57606A',
  brightBlue: '#0969DA',
  brightCyan: '#1B7C83',
  brightGreen: '#1A7F37',
  brightMagenta: '#7C5BC4',
  brightRed: '#CF222E',
  brightWhite: '#656D76',
  brightYellow: '#7D4E00',
  cyan: '#1B7C83',
  green: '#116329',
  magenta: '#8250DF',
  red: '#A40E26',
  white: '#57606A',
  yellow: '#7D4E00',
};

function chromeColors(theme) {
  const t = theme?.accent ? theme : dark;
  return {
    background: t.background?.popup || '#27292E',
    border: t.borders?.light || '#2F3034',
    text: t.content?.default || '#FFFFFF',
  };
}

// The 16 ANSI colors from the editor's palette, so commands' colors match the editor.
export function terminalTheme(theme) {
  const t = theme?.accent ? theme : dark;
  const background = t.background?.codeArea || '#1E1F24';
  const foreground = t.content?.default || '#FFFFFF';

  if (isLight(background)) {
    return {
      ...LIGHT_ANSI,
      background,
      cursor: '#0969DA',
      cursorAccent: background,
      foreground,
      selectionBackground: 'rgba(9, 105, 218, 0.25)',
    };
  }

  return {
    ...DARK_ANSI,
    background,
    cursor: t.accent?.cyan || '#65E3FF',
    cursorAccent: background,
    foreground,
    selectionBackground: 'rgba(101, 227, 255, 0.3)',
  };
}

// What the server takes: a terminado command with the user's token.
export function terminalMessage(oauth, command: (string | number)[]): string {
  return JSON.stringify({ ...oauth, command });
}

function Terminal({
  lastMessage,
  oauthWebsocketData: oauthWebsocketDataProp,
  onFocus,
  replay,
  sendMessage,
  uuid: terminalUUID = DEFAULT_TERMINAL_UUID,
  width,
}: TerminalProps) {
  const theme = useContext(ThemeContext);
  const router = useRouter();
  const { status } = useStatus({ delay: 0 });
  // Read by the link provider, which the emulator keeps from when it was made.
  const refRepoPath = useRef<string>(null);
  refRepoPath.current = status?.repo_path || null;
  const refBasePath = useRef<string>('');
  refBasePath.current = router?.basePath || '';
  const refContainer = useRef<HTMLDivElement>(null);
  const refTerminal = useRef<any>(null);
  const refFit = useRef<any>(null);
  const refEnded = useRef<boolean>(false);
  const refSearch = useRef<any>(null);
  const refSearchInput = useRef<HTMLInputElement>(null);
  const refResize = useRef<() => void>(null);
  const [searching, setSearching] = useState<boolean>(false);
  // Counts find shortcuts, so pressing it again with the bar open selects its text again.
  const [searchRequests, setSearchRequests] = useState<number>(0);
  const [query, setQuery] = useState<string>('');
  const [results, setResults] = useState<{ count: number; index: number }>(null);
  const [fontSize, setFontSize] = useState<number>(
    () => storedFontSize(get(FONT_SIZE_STORAGE_KEY)),
  );
  const refFontSize = useRef(fontSize);
  refFontSize.current = fontSize;
  const [zoomShown, setZoomShown] = useState<boolean>(false);
  const refSend = useRef(sendMessage);
  refSend.current = sendMessage;

  const token = useMemo(() => new AuthToken(), []);
  const oauth = useMemo(() => oauthWebsocketDataProp || ({
    api_key: OAUTH2_APPLICATION_CLIENT_ID,
    token: token.decodedToken.token,
  }), [oauthWebsocketDataProp, token]);
  const refOauth = useRef(oauth);
  refOauth.current = oauth;

  const { setDisableGlobalKeyboardShortcuts } = useKeyboardContext();

  const send = useCallback((command: (string | number)[]) => {
    refSend.current?.(terminalMessage(refOauth.current, command));
  }, []);

  // One emulator per terminal (a tab), created in the browser only.
  useEffect(() => {
    let disposed = false;
    let observer: ResizeObserver;
    let cleanup = () => null;

    (async () => {
      const [{ Terminal: XTerm }, { FitAddon }, { WebLinksAddon }, { SearchAddon },
        { Unicode11Addon }] = await Promise.all([
        import('@xterm/xterm'),
        import('@xterm/addon-fit'),
        import('@xterm/addon-web-links'),
        import('@xterm/addon-search'),
        import('@xterm/addon-unicode11'),
      ]);
      if (disposed || !refContainer.current) {
        return;
      }
      const term = new XTerm({
        allowProposedApi: true,
        cursorBlink: true,
        cursorStyle: 'bar',
        fontFamily: MONO_FONT_FAMILY_REGULAR,
        fontSize: refFontSize.current,
        lineHeight: 1.2,
        scrollback: 10000,
        theme: terminalTheme(theme),
      });
      const fit = new FitAddon();
      term.loadAddon(fit);
      term.loadAddon(new WebLinksAddon((_event, uri) => window.open(uri, '_blank', 'noopener')));
      const search = new SearchAddon();
      term.loadAddon(search);
      refSearch.current = search;
      const searchResults = search.onDidChangeResults(({ resultCount, resultIndex }) => {
        setResults({ count: resultCount, index: resultIndex });
      });
      term.loadAddon(new Unicode11Addon());
      // Paths of the project's files open them in the file editor, in a new tab (links.ts).
      const files = term.registerLinkProvider({
        provideLinks(y: number, callback) {
          const text = term.buffer.active.getLine(y - 1)?.translateToString(true) || '';
          const links = refRepoPath.current ? fileLinks(text, refRepoPath.current) : [];
          callback(links.length ? links.map(link => ({
            activate: () => window.open(fileHref(refBasePath.current, link), '_blank',
              'noopener'),
            decorations: { pointerCursor: true, underline: true },
            range: { end: { x: link.end, y }, start: { x: link.start + 1, y } },
            text: text.slice(link.start, link.end),
          })) : undefined);
        },
      });
      term.unicode.activeVersion = '11';
      term.open(refContainer.current);
      // The emulator, for tests that read its whole buffer (the page shows only a screen).
      // @ts-ignore
      refContainer.current.xterm = term;
      refTerminal.current = term;
      refFit.current = fit;

      const resize = () => {
        try {
          fit.fit();
        } catch {
          return;
        }
        send(['set_size', term.rows, term.cols]);
      };
      refResize.current = resize;
      resize();
      if (replay) {
        term.write(replay);
      }

      // Copy with a selection; Ctrl-C without one goes to the shell (an interrupt).
      // Find and zoom are the terminal's own keys (keys.ts); all else goes to the shell.
      term.attachCustomKeyEventHandler((event: KeyboardEvent) => {
        const copy = (event.metaKey || event.ctrlKey) && event.key === 'c';
        if (event.type === 'keydown' && copy && term.hasSelection()) {
          navigator.clipboard?.writeText(term.getSelection());
          term.clearSelection();
          return false;
        }
        const action = terminalShortcut(event);
        if (action) {
          if (event.type === 'keydown') {
            event.preventDefault();
            if (action === 'search') {
              setSearching(true);
              setSearchRequests(count => count + 1);
            } else {
              setFontSize(size => nextFontSize(size, action));
            }
          }
          return false;
        }
        return true;
      });
      const data = term.onData((text: string) => {
        if (refEnded.current) {
          // Enter after the shell ended starts a new one.
          refEnded.current = false;
          term.reset();
        }
        send(['stdin', text]);
      });
      const textarea = term.textarea;
      const focus = () => {
        onFocus?.();
        setDisableGlobalKeyboardShortcuts(true);
      };
      const blur = () => setDisableGlobalKeyboardShortcuts(false);
      textarea?.addEventListener('focus', focus);
      textarea?.addEventListener('blur', blur);

      let timer;
      observer = new ResizeObserver(() => {
        clearTimeout(timer);
        timer = setTimeout(resize, 50);
      });
      observer.observe(refContainer.current);

      cleanup = () => {
        clearTimeout(timer);
        data.dispose();
        searchResults.dispose();
        files.dispose();
        textarea?.removeEventListener('focus', focus);
        textarea?.removeEventListener('blur', blur);
        setDisableGlobalKeyboardShortcuts(false);
        term.dispose();
        return null;
      };
    })();

    return () => {
      disposed = true;
      observer?.disconnect();
      cleanup();
      refTerminal.current = null;
      refSearch.current = null;
      refResize.current = null;
    };
    // A new emulator per terminal; the theme updates below without one.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [terminalUUID]);

  useEffect(() => {
    if (refTerminal.current) {
      refTerminal.current.options.theme = terminalTheme(theme);
    }
  }, [theme]);

  // Zoom: the new size, kept for this browser, and the rows and columns that now fit.
  useEffect(() => {
    set(FONT_SIZE_STORAGE_KEY, fontSize);
    const term = refTerminal.current;
    if (!term || term.options.fontSize === fontSize) {
      return;
    }
    term.options.fontSize = fontSize;
    refResize.current?.();
    setZoomShown(true);
    const timer = setTimeout(() => setZoomShown(false), 1200);
    return () => clearTimeout(timer);
  }, [fontSize]);

  // Focus the find box once it is on the page; before that the keys would go to the shell.
  useEffect(() => {
    if (searching) {
      refSearchInput.current?.focus();
      refSearchInput.current?.select();
    }
  }, [searching, searchRequests]);

  const decorations = useMemo(() => {
    const light = isLight(terminalTheme(theme).background);
    return {
      activeMatchBackground: light ? '#FFB000' : '#FFCC19',
      activeMatchColorOverviewRuler: light ? '#FFB000' : '#FFCC19',
      matchBackground: light ? '#FFE9A8' : '#6B5A1A',
      matchOverviewRuler: light ? '#D4A72C' : '#B39200',
    };
  }, [theme]);

  const find = useCallback((text: string, backwards = false) => {
    const search = refSearch.current;
    if (!search) {
      return;
    }
    if (!text) {
      search.clearDecorations();
      setResults(null);
      return;
    }
    const options = { decorations, incremental: !backwards };
    if (backwards) {
      search.findPrevious(text, options);
    } else {
      search.findNext(text, options);
    }
  }, [decorations]);

  const closeSearch = useCallback(() => {
    refSearch.current?.clearDecorations();
    setSearching(false);
    setResults(null);
    refTerminal.current?.focus();
  }, []);

  // The shell's output, applied as it arrives.
  useEffect(() => {
    if (!lastMessage || !refTerminal.current) {
      return;
    }
    let message;
    try {
      message = JSON.parse(lastMessage.data);
    } catch {
      return;
    }
    if (message?.[0] === 'stdout') {
      refTerminal.current.write(message[1]);
    } else if (message?.[0] === 'disconnect') {
      refEnded.current = true;
      refTerminal.current.write(
        '\r\n\x1b[2mThe shell ended. Press Enter to start a new one.\x1b[0m\r\n',
      );
    }
  }, [lastMessage]);

  const colors = chromeColors(theme);
  let count = '';
  if (query && results) {
    count = results.count === 0
      ? 'No results'
      : `${results.index + 1} of ${results.count}${results.count >= 1000 ? '+' : ''}`;
  }

  return (
    <WrapperStyle background={terminalTheme(theme).background} width={width}>
      <ContainerStyle data-testid="terminal" ref={refContainer} />
      {searching && (
        <SearchStyle colors={colors} data-testid="terminal-search" role="search">
          <input
            aria-label="Find in the terminal"
            onChange={(event) => {
              setQuery(event.target.value);
              find(event.target.value);
            }}
            onKeyDown={(event) => {
              if (event.key === 'Escape') {
                event.preventDefault();
                closeSearch();
              } else if (event.key === 'Enter') {
                event.preventDefault();
                find(query, event.shiftKey);
              }
              event.stopPropagation();
            }}
            placeholder="Find"
            ref={refSearchInput}
            value={query}
          />
          <CountStyle aria-live="polite">{count}</CountStyle>
          <button
            aria-label="Previous match"
            onClick={() => find(query, true)}
            title="Previous (Shift+Enter)"
            type="button"
          >
            <ChevronUp size={UNIT * 1.5} />
          </button>
          <button
            aria-label="Next match"
            onClick={() => find(query)}
            title="Next (Enter)"
            type="button"
          >
            <ChevronDown size={UNIT * 1.5} />
          </button>
          <button
            aria-label="Close find"
            onClick={closeSearch}
            title="Close (Escape)"
            type="button"
          >
            <Close size={UNIT * 1.5} />
          </button>
        </SearchStyle>
      )}
      {zoomShown && (
        <ZoomStyle colors={colors} data-testid="terminal-zoom">
          {fontSize} px
        </ZoomStyle>
      )}
    </WrapperStyle>
  );
}

export default Terminal;
