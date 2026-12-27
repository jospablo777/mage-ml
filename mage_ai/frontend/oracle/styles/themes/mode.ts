// The color theme, dark or light: the one the user chose, kept in a cookie so every page,
// including the first one a static export serves, can read it before rendering; until they
// choose, the system's. The server and the build render dark.
export const THEME_COOKIE: 'current_theme' = 'current_theme';
export const THEME_DARK = 0;
export const THEME_LIGHT = 1;

export enum ThemeModeEnum {
  DARK = 'dark',
  LIGHT = 'light',
}

const PREFERS_LIGHT = '(prefers-color-scheme: light)';

function systemThemeMode(): ThemeModeEnum {
  return typeof window !== 'undefined' && window.matchMedia?.(PREFERS_LIGHT)?.matches
    ? ThemeModeEnum.LIGHT
    : ThemeModeEnum.DARK;
}

export function themeModeFromCookie(value?: string | number | null): ThemeModeEnum {
  if (value === undefined || value === null || value === '') {
    return systemThemeMode();
  }
  return Number(value) === THEME_LIGHT ? ThemeModeEnum.LIGHT : ThemeModeEnum.DARK;
}

function readCookie(name: string): string | null {
  if (typeof document === 'undefined') {
    return null;
  }
  const match = document.cookie.match(new RegExp(`(?:^|; )${name}=([^;]*)`));
  return match ? decodeURIComponent(match[1]) : null;
}

// The mode in this browser; dark on the server and at build time.
export function browserThemeMode(): ThemeModeEnum {
  try {
    return themeModeFromCookie(readCookie(THEME_COOKIE));
  } catch {
    return ThemeModeEnum.DARK;
  }
}

export function isLightTheme(): boolean {
  return browserThemeMode() === ThemeModeEnum.LIGHT;
}

// Runs in <head> before the page renders: a light page stays hidden until React has drawn
// it in the light theme, so the prebuilt dark HTML never flashes.
export const THEME_BOOT_SCRIPT = `
(function() {
  try {
    var chosen = document.cookie.match(/(?:^|; )${THEME_COOKIE}=([^;]+)/);
    if (chosen ? chosen[1] !== '${THEME_LIGHT}' : !matchMedia('${PREFERS_LIGHT}').matches) return;
    var root = document.documentElement;
    root.setAttribute('data-theme', 'light');
    var style = document.createElement('style');
    style.textContent = 'html[data-theme=light]{background:#FFFFFF;color-scheme:light}' +
      'html[data-theme=light]:not([data-theme-ready]) body{visibility:hidden}';
    document.head.appendChild(style);
    setTimeout(function() { root.setAttribute('data-theme-ready', ''); }, 4000);
  } catch (e) {}
})();
`;
