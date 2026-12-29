// What every page has: the theme, the copy buttons, tabs and the search of the docs.
const base = document.currentScript.dataset.base;
const root = document.documentElement;

const toggle = document.querySelector('[data-theme-toggle]');
toggle.hidden = false;
toggle.addEventListener('click', () => {
  const system = matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  const theme = (root.dataset.theme || system) === 'dark' ? 'light' : 'dark';
  root.dataset.theme = theme;
  try { localStorage.setItem('mageml-theme', theme); } catch { /* storage is off: until the next page */ }
  document.dispatchEvent(new Event('themechange'));
});

const COPY = '<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.6" aria-hidden="true"><rect x="7" y="7" width="10" height="10" rx="2"/><path d="M4.5 13H4a1.6 1.6 0 0 1-1.6-1.6V4A1.6 1.6 0 0 1 4 2.4h7.4A1.6 1.6 0 0 1 13 4v.5"/></svg>';
const COPIED = '<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="m3.4 10 4.2 4.2 9-9"/></svg>';
for (const box of document.querySelectorAll('.command, .code')) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'copy';
  button.setAttribute('aria-label', 'Copy');
  button.innerHTML = COPY;
  button.addEventListener('click', async () => {
    await navigator.clipboard.writeText(box.dataset.copy || box.querySelector('pre').innerText.trimEnd());
    button.innerHTML = COPIED;
    button.classList.add('done');
    button.setAttribute('aria-label', 'Copied');
    setTimeout(() => {
      button.innerHTML = COPY;
      button.classList.remove('done');
      button.setAttribute('aria-label', 'Copy');
    }, 1600);
  });
  box.append(button);
}

// Tabs: the page holds every tab under its title; here they get a list of buttons.
let count = 0;
for (const tabs of document.querySelectorAll('.tabs')) {
  const panels = [...tabs.children].filter((child) => child.matches('.tab, .code'));
  if (panels.length < 2) continue;
  const list = document.createElement('div');
  list.className = 'tablist';
  list.setAttribute('role', 'tablist');
  const buttons = panels.map((panel, index) => {
    const button = document.createElement('button');
    count += 1;
    button.type = 'button';
    button.id = `tab-${count}`;
    button.setAttribute('role', 'tab');
    button.textContent = panel.dataset.title || `Option ${index + 1}`;
    panel.id ||= `panel-${count}`;
    panel.setAttribute('role', 'tabpanel');
    panel.setAttribute('aria-labelledby', button.id);
    button.setAttribute('aria-controls', panel.id);
    button.addEventListener('click', () => show(index));
    list.append(button);
    return button;
  });
  const show = (index, focus = false) => {
    buttons.forEach((button, at) => {
      button.setAttribute('aria-selected', String(at === index));
      button.tabIndex = at === index ? 0 : -1;
      panels[at].hidden = at !== index;
    });
    if (focus) buttons[index].focus();
  };
  list.addEventListener('keydown', (event) => {
    const step = { ArrowRight: 1, ArrowLeft: -1 }[event.key];
    if (!step) return;
    const at = buttons.indexOf(document.activeElement);
    show((at + step + buttons.length) % buttons.length, true);
  });
  tabs.prepend(list);
  tabs.classList.add('ready');
  show(0);
}

// The search: Pagefind's index is read only when somebody opens it.
const opener = document.querySelector('[data-search]');
let dialog;
let pagefind;
async function openSearch() {
  if (!dialog) {
    dialog = document.createElement('dialog');
    dialog.className = 'search';
    dialog.setAttribute('aria-label', 'Search the documentation');
    dialog.innerHTML = '<input type="search" placeholder="Search the docs" autocomplete="off" spellcheck="false" aria-label="Search the docs"><p class="search-state" aria-live="polite">Type a word: contract, worker, retry…</p><ol></ol>';
    document.body.append(dialog);
    const input = dialog.querySelector('input');
    const list = dialog.querySelector('ol');
    const state = dialog.querySelector('.search-state');
    let selected = 0;
    const select = (index) => {
      const links = [...list.querySelectorAll('a')];
      if (!links.length) return;
      selected = (index + links.length) % links.length;
      links.forEach((link, at) => link.setAttribute('aria-selected', String(at === selected)));
      links[selected].scrollIntoView({ block: 'nearest' });
    };
    input.addEventListener('input', async () => {
      const query = input.value.trim();
      if (!query) {
        list.replaceChildren();
        state.hidden = false;
        state.textContent = 'Type a word: contract, worker, retry…';
        return;
      }
      const found = await pagefind.debouncedSearch(query, {}, 120);
      if (!found || input.value.trim() !== query) return;
      const results = await Promise.all(found.results.slice(0, 12).map((result) => result.data()));
      if (input.value.trim() !== query) return;
      state.hidden = results.length > 0;
      state.textContent = `Nothing about “${query}” in the documentation.`;
      list.replaceChildren(...results.map((result) => {
        const best = result.sub_results?.find((sub) => sub.title !== result.meta.title) || result;
        const item = document.createElement('li');
        const link = document.createElement('a');
        link.href = best.url || result.url;
        const title = document.createElement('b');
        title.textContent = result.meta.title;
        const where = document.createElement('small');
        where.textContent = [result.meta.section, best !== result && best.title].filter(Boolean).join(' · ');
        const text = document.createElement('p');
        text.innerHTML = best.excerpt; // Pagefind escapes the page's text and adds <mark>.
        link.append(title, where, text);
        item.append(link);
        return item;
      }));
      select(0);
    });
    input.addEventListener('keydown', (event) => {
      if (event.key === 'ArrowDown') { event.preventDefault(); select(selected + 1); }
      if (event.key === 'ArrowUp') { event.preventDefault(); select(selected - 1); }
      if (event.key === 'Enter') list.querySelectorAll('a')[selected]?.click();
    });
    dialog.addEventListener('click', (event) => {
      if (event.target === dialog || event.target.closest('a')) dialog.close();
    });
  }
  dialog.showModal();
  dialog.querySelector('input').select();
  if (!pagefind) {
    try {
      pagefind = await import(`${base}pagefind/pagefind.js`);
      await pagefind.init();
    } catch {
      dialog.querySelector('.search-state').textContent = 'The search index is not here. Is this a local build with --no-search?';
    }
  }
}
opener.hidden = false;
opener.addEventListener('click', openSearch);
document.addEventListener('keydown', (event) => {
  const typing = event.target.closest?.('input, textarea, select, [contenteditable]');
  if ((event.key === '/' && !typing) || (event.key === 'k' && (event.metaKey || event.ctrlKey))) {
    event.preventDefault();
    openSearch();
  }
});
