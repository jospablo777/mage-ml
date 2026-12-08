import { useEffect, useRef } from 'react';

/*
 * An output's HTML, its scripts run (a Plotly figure needs them), as
 * dangerously-set-html-content did, without its three failures: it drew only the first HTML
 * it got, so an output that arrived in parts kept its first part; it threw on an empty one;
 * and a script that did not parse (an output cut while it streamed in) threw from appendChild
 * and failed the page (CI, 2026-12-08). Here every new HTML is drawn, an empty one is
 * nothing, and a script that does not parse leaves the HTML shown without it.
 */
type SafeHTMLProps = {
  className?: string;
  html: string;
};

const CLASSIC_SCRIPT_TYPES = ['', 'text/javascript', 'application/javascript'];

// Leaves out the inline scripts that do not parse: the browser reports one as an error of
// the page when it is inserted, which a try around appendChild does not catch.
export function withoutBrokenScripts(fragment: DocumentFragment): number {
  let removed = 0;
  fragment.querySelectorAll('script:not([src])').forEach((script: HTMLScriptElement) => {
    if (!CLASSIC_SCRIPT_TYPES.includes((script.type || '').toLowerCase())) {
      return;
    }
    try {
      // Parses without running it.
      new Function(script.textContent || '');
    } catch (error) {
      if (error instanceof SyntaxError) {
        script.remove();
        removed += 1;
      }
    }
  });
  return removed;
}

export function insertHTML(container: HTMLElement, html: string): boolean {
  container.innerHTML = '';
  if (!html) {
    return true;
  }
  try {
    const fragment = document.createRange().createContextualFragment(html);
    const removed = withoutBrokenScripts(fragment);
    if (removed) {
      console.warn(`An output had ${removed} script(s) that do not parse; shown without them.`);
    }
    container.appendChild(fragment);
    return removed === 0;
  } catch (error) {
    console.warn('An output\'s script could not run; its HTML is shown without it.', error);
    // innerHTML does not run scripts: the rest of the output is shown.
    container.innerHTML = html;
    return false;
  }
}

function SafeHTML({ className, html }: SafeHTMLProps) {
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (ref.current) {
      insertHTML(ref.current, String(html ?? ''));
    }
  }, [html]);

  return <div className={className} ref={ref} />;
}

export default SafeHTML;
