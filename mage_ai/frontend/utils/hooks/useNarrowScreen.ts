import { useEffect, useState } from 'react';

// Phones and narrow windows: below this width the side panels start collapsed (G9).
export const NARROW_SCREEN_MAX_WIDTH = 640;

// Whether the window is narrower than NARROW_SCREEN_MAX_WIDTH, kept current as it resizes.
// False on the server and before the first render in the browser.
export default function useNarrowScreen(maxWidth: number = NARROW_SCREEN_MAX_WIDTH): boolean {
  const [narrow, setNarrow] = useState<boolean>(false);

  useEffect(() => {
    if (typeof window === 'undefined' || !window.matchMedia) {
      return;
    }
    const query = window.matchMedia(`(max-width: ${maxWidth}px)`);
    const update = () => setNarrow(query.matches);
    update();
    query.addEventListener?.('change', update);
    return () => query.removeEventListener?.('change', update);
  }, [maxWidth]);

  return narrow;
}
