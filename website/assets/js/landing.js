// The landing page: the pipeline that runs, the page as a pipeline, and the crab.
const still = matchMedia('(prefers-reduced-motion: reduce)');
const wait = (seconds) => new Promise((done) => { setTimeout(done, seconds * 1000); });
const recorded = JSON.parse(document.getElementById('recorded').textContent);

// ---------- the crab ----------
const crab = document.querySelector('[data-crab]');
const moods = { blink: 130, step: 160 };
const mood = (name) => {
  crab.classList.add(name);
  setTimeout(() => crab.classList.remove(name), moods[name]);
};
if (!still.matches) {
  setInterval(() => { if (!document.hidden) mood(Math.random() < 0.7 ? 'blink' : 'step'); }, 2900);
}
const cast = (on) => crab.classList.toggle('casting', on);
crab.addEventListener('click', async () => { cast(true); await wait(1.1); cast(false); });

// ---------- the editor ----------
const editor = document.querySelector('[data-editor]');
const nodes = new Map([...editor.querySelectorAll('[data-open]')].map((node) => [node.dataset.open, node]));
const panels = new Map([...editor.querySelectorAll('[data-panel]')].map((panel) => [panel.dataset.panel, panel]));
const output = editor.querySelector('[data-console]');
const button = editor.querySelector('[data-run]');

function open(name) {
  for (const [key, panel] of panels) panel.classList.toggle('open', key === name);
  for (const [key, node] of nodes) node.setAttribute('aria-current', String(key === name));
  const node = nodes.get(name);
  const list = node.closest('.tree');
  if (list.scrollWidth > list.clientWidth) {
    list.scrollTo({ left: node.parentElement.offsetLeft - 60, behavior: still.matches ? 'auto' : 'smooth' });
  }
}

let running = false;
async function run() {
  running = true;
  button.disabled = true;
  button.querySelector('span').textContent = 'Running';
  cast(true);
  output.textContent = '';
  const items = recorded.blocks.map((block) => nodes.get(block.name).parentElement);
  const times = recorded.blocks.map((block) => nodes.get(block.name).querySelector('[data-seconds]'));
  items.forEach((item, index) => { item.classList.add('waiting'); times[index].textContent = ' · waiting'; });
  const print = (line) => { output.textContent += `${line}\n`; output.scrollTop = output.scrollHeight; };
  for (const [index, block] of recorded.blocks.entries()) {
    const at = `[${index + 1}/${recorded.blocks.length}] ${block.name}`;
    items[index].classList.replace('waiting', 'running');
    if (index) items[index - 1].classList.add('flowing');
    open(block.name);
    print(at);
    const start = performance.now();
    const clock = setInterval(() => {
      times[index].textContent = ` · ${((performance.now() - start) / 1000).toFixed(1)} s`;
    }, 100);
    await wait(block.seconds);
    clearInterval(clock);
    block.log.forEach(print);
    print(`${at} done in ${block.seconds} s${block.tests ? `, ${block.tests}` : ''}`);
    times[index].textContent = ` · ${block.seconds} s`;
    items[index].classList.remove('running');
    if (index) items[index - 1].classList.remove('flowing');
  }
  print('');
  recorded.summary.forEach(print);
  cast(false);
  button.disabled = false;
  button.querySelector('span').textContent = 'Run it again';
  running = false;
}
button.hidden = false;
button.addEventListener('click', run);
for (const link of document.querySelectorAll('[data-open]')) {
  link.addEventListener('click', (event) => {
    event.preventDefault();
    if (running) return;
    open(link.dataset.open);
    if (!editor.contains(link)) {
      editor.scrollIntoView({ behavior: still.matches ? 'auto' : 'smooth', block: 'start' });
    }
  });
}
const asked = [...panels.keys()].find((name) => location.hash === `#run-${name}`);
open(asked || recorded.blocks[0].name);

// ---------- compiled or not ----------
const compile = document.querySelector('[data-compile]');
const setCompiled = (state) => {
  compile.classList.toggle('apart', state === 'apart');
  for (const choice of compile.querySelectorAll('[data-state]')) {
    choice.setAttribute('aria-pressed', String(choice.dataset.state === state));
  }
};
let chosen = false;
for (const choice of compile.querySelectorAll('[data-state]')) {
  choice.addEventListener('click', () => { chosen = true; setCompiled(choice.dataset.state); });
}
setCompiled('apart');
new IntersectionObserver(async (entries, observer) => {
  if (!entries[0].isIntersecting) return;
  observer.disconnect();
  await wait(1.8);
  if (!chosen) setCompiled('joined');
}, { threshold: 0.8 }).observe(compile);

// ---------- the project's folder ----------
const folder = document.querySelector('[data-folder]');
const files = [...folder.querySelectorAll('[data-file]')];
const show = (id) => {
  for (const file of files) file.setAttribute('aria-current', String(file.dataset.file === id));
  for (const panel of folder.querySelectorAll('[data-file-panel]')) {
    panel.classList.toggle('open', panel.dataset.filePanel === id);
  }
};
for (const file of files) {
  file.addEventListener('click', (event) => {
    event.preventDefault();
    show(file.dataset.file);
    if (matchMedia('(max-width: 859px)').matches) {
      folder.querySelector('.folder-files').scrollIntoView({ behavior: still.matches ? 'auto' : 'smooth', block: 'nearest' });
    }
  });
}
show(files[0].dataset.file);

// ---------- does it talk to… ----------
const find = document.querySelector('[data-find]');
const result = document.querySelector('[data-find-result]');
const systems = [...document.querySelectorAll('[data-connections] li')];
const more = document.querySelector('[data-more]');
more.textContent = `Show the other ${systems.filter((system) => !('first' in system.dataset)).length}`;
let all = false;
function look() {
  const query = find.value.trim().toLowerCase();
  const found = systems.filter((system) => {
    system.hidden = query ? !system.dataset.words.includes(query) : !(all || 'first' in system.dataset);
    return !system.hidden;
  });
  more.hidden = all || Boolean(query);
  result.hidden = !query;
  if (!query) return;
  const names = found.map((system) => system.querySelector('b').textContent);
  if (!names.length) {
    result.textContent = 'There is no page for it. With a Python, R or Rust package you can write a block for it, and it runs like the others.';
  } else if (names.length < 4) {
    result.textContent = `Yes: ${names.join(', ')}.`;
  } else {
    result.textContent = `${names.length} of them.`;
  }
}
find.closest('label').hidden = false;
find.addEventListener('input', look);
more.addEventListener('click', () => {
  const next = systems.find((system) => system.hidden);
  all = true;
  look();
  next.querySelector('a').focus();
});
look();

// ---------- the charts ----------
const tip = document.createElement('div');
tip.className = 'tip';
tip.hidden = true;
document.body.append(tip);
for (const dot of document.querySelectorAll('[data-tip]')) {
  const showTip = () => {
    const box = dot.getBoundingClientRect();
    tip.textContent = dot.dataset.tip;
    tip.style.left = `${Math.min(Math.max(box.x + box.width / 2, 80), innerWidth - 80)}px`;
    tip.style.top = `${box.y}px`;
    tip.hidden = false;
  };
  dot.addEventListener('pointerenter', showTip);
  dot.addEventListener('focus', showTip);
  dot.addEventListener('pointerleave', () => { tip.hidden = true; });
  dot.addEventListener('blur', () => { tip.hidden = true; });
}
addEventListener('scroll', () => { tip.hidden = true; }, { passive: true });

// ---------- the page is a pipeline ----------
const sections = [...document.querySelectorAll('.block')];
const seconds = new Map(sections.map((section) => [section.id, 0]));
const summary = document.querySelector('[data-summary]');
const finish = document.getElementById('run_summary');
let current = null;
function place() {
  const line = innerHeight * 0.55;
  current = null;
  for (const section of sections) {
    const box = section.getBoundingClientRect();
    const fill = Math.min(1, Math.max(0, (line - box.top) / box.height));
    section.style.setProperty('--fill', fill.toFixed(3));
    const active = fill > 0 && fill < 1;
    section.classList.toggle('active', active && !still.matches);
    if (active) current = section.id;
    if (fill === 1) section.classList.add('read');
    finish.classList.toggle('reached', fill === 1 && section === sections.at(-1));
  }
}
let asleep = false;
addEventListener('scroll', () => {
  if (asleep) return;
  asleep = true;
  requestAnimationFrame(() => { place(); asleep = false; });
}, { passive: true });
addEventListener('resize', place);
place();

function summarize() {
  const width = 24;
  let total = 0;
  const lines = ['Block'.padEnd(width) + 'Seconds'.padStart(9)];
  for (const [name, value] of seconds) {
    total += value;
    lines.push(name.padEnd(width) + (value < 1 ? 'skipped' : value.toFixed(1)).padStart(9));
  }
  const read = [...seconds.values()].filter((value) => value >= 1).length;
  summary.textContent = `${lines.join('\n')}\n\n${read} of ${seconds.size} blocks read in ${total.toFixed(0)} s.\n`;
  const end = document.createElement('b');
  end.textContent = read === seconds.size ? 'All of them. Thank you.' : 'The skipped ones will wait for you.';
  summary.append(end);
}
setInterval(() => {
  if (document.hidden || !current) return;
  seconds.set(current, seconds.get(current) + 0.25);
}, 250);
new IntersectionObserver((entries) => {
  if (entries[0].isIntersecting) summarize();
}, { threshold: 0.3 }).observe(summary);
