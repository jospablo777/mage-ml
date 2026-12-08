// The 16 ANSI colors in MageML's themes, for the terminal (components/Terminal) and every
// output that renders ANSI text (components/shared/AnsiText.tsx). Each keeps 4.5:1 or more
// against the theme's code background, so colored text stays readable in both themes.

export type AnsiPalette = {
  black: string;
  blue: string;
  brightBlack: string;
  brightBlue: string;
  brightCyan: string;
  brightGreen: string;
  brightMagenta: string;
  brightRed: string;
  brightWhite: string;
  brightYellow: string;
  cyan: string;
  green: string;
  magenta: string;
  red: string;
  white: string;
  yellow: string;
};

// Opaque colors with 4.5:1 or more against the dark code background (black aside, which
// programs use as a background). The palette's own "light" accents are translucent and
// would draw faded text.
export const DARK_ANSI: AnsiPalette = {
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
export const LIGHT_ANSI: AnsiPalette = {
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

export function isLight(color: string): boolean {
  const hex = /^#([0-9a-f]{6})$/i.exec(color || '');
  if (!hex) {
    return false;
  }
  const value = parseInt(hex[1], 16);
  const [r, g, b] = [(value >> 16) & 255, (value >> 8) & 255, value & 255];
  return (0.299 * r + 0.587 * g + 0.114 * b) / 255 > 0.5;
}

// The order of the codes 30 to 37 and 90 to 97 (and of 256-color indexes 0 to 15).
export const ANSI_ORDER: (keyof AnsiPalette)[] = [
  'black', 'red', 'green', 'yellow', 'blue', 'magenta', 'cyan', 'white',
  'brightBlack', 'brightRed', 'brightGreen', 'brightYellow', 'brightBlue', 'brightMagenta',
  'brightCyan', 'brightWhite',
];

// A 256-color index as CSS: 0 to 15 from the palette, then xterm's 6x6x6 cube and grays.
export function color256(index: number, palette: AnsiPalette): string {
  if (index < 16) {
    return palette[ANSI_ORDER[index]];
  }
  if (index < 232) {
    const n = index - 16;
    const level = (v: number) => (v === 0 ? 0 : 55 + v * 40);
    return `rgb(${level(Math.floor(n / 36))}, ${level(Math.floor(n / 6) % 6)}, ${level(n % 6)})`;
  }
  const gray = 8 + (index - 232) * 10;
  return `rgb(${gray}, ${gray}, ${gray})`;
}
