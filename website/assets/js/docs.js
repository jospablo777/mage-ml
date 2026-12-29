// The documentation's pages: the menu on small screens, where you are, and the diagrams.
const side = document.getElementById('side');
const menu = document.querySelector('[data-menu]');
if (menu && side) {
  menu.hidden = false;
  const set = (open) => {
    side.classList.toggle('open', open);
    menu.setAttribute('aria-expanded', String(open));
    document.body.style.overflow = open ? 'hidden' : '';
  };
  menu.addEventListener('click', () => set(!side.classList.contains('open')));
  document.addEventListener('keydown', (event) => { if (event.key === 'Escape') set(false); });
  // The current page in view, without moving the page itself.
  const here = side.querySelector('[aria-current="page"]');
  if (here) side.scrollTop = here.offsetTop - side.clientHeight / 2;
}

const links = new Map([...document.querySelectorAll('.toc a')].map((link) => [decodeURIComponent(link.hash.slice(1)), link]));
if (links.size) {
  const headings = [...links.keys()].map((id) => document.getElementById(id)).filter(Boolean);
  let asleep = false;
  const mark = () => {
    asleep = false;
    const passed = headings.filter((heading) => heading.getBoundingClientRect().top < 130);
    const at = passed.at(-1) || headings[0];
    for (const [id, link] of links) link.toggleAttribute('aria-current', id === at?.id);
  };
  addEventListener('scroll', () => {
    if (!asleep) { asleep = true; requestAnimationFrame(mark); }
  }, { passive: true });
  mark();
}

if (window.mermaid) {
  const blocks = [...document.querySelectorAll('pre.mermaid')];
  const sources = blocks.map((block) => block.textContent);
  // The diagrams wear the colors of the page: a probe resolves each one for the theme in use.
  const probe = document.body.appendChild(document.createElement('i'));
  const color = (name) => {
    probe.style.color = `var(--${name})`;
    return getComputedStyle(probe).color;
  };
  const draw = async () => {
    window.mermaid.initialize({
      startOnLoad: false,
      theme: 'base',
      themeVariables: {
        background: color('bg'),
        primaryColor: color('raised'),
        primaryBorderColor: color('violet'),
        primaryTextColor: color('text'),
        secondaryColor: color('panel'),
        tertiaryColor: color('panel'),
        clusterBkg: color('panel'),
        clusterBorder: color('line'),
        lineColor: color('soft'),
        textColor: color('text'),
        edgeLabelBackground: color('bg'),
        noteBkgColor: color('panel'),
        noteTextColor: color('text'),
        noteBorderColor: color('yellow'),
        fontFamily: getComputedStyle(document.body).fontFamily,
        fontSize: '15px',
      },
    });
    blocks.forEach((block, index) => {
      block.removeAttribute('data-processed');
      block.textContent = sources[index];
    });
    await window.mermaid.run({ nodes: blocks });
    // Each diagram is named after the section it is in.
    const titles = [...document.querySelectorAll('article :is(h1, h2, h3, h4)')];
    for (const block of blocks) {
      const above = titles.filter((title) => title.compareDocumentPosition(block) & Node.DOCUMENT_POSITION_FOLLOWING).at(-1);
      block.querySelector('svg')?.setAttribute('aria-label', `Diagram: ${above?.firstChild.textContent.trim()}`);
    }
  };
  draw();
  document.addEventListener('themechange', draw);
}
