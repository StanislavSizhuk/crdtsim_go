// every node is built with textContent, never innerHTML, so nothing from
// the server is parsed as html

import { api, ApiError, NetworkError } from './api.js';
import { db } from './db.js';
import { loadBridge } from './bridge.js';
import { Sync } from './sync.js';

const main = document.getElementById('main');
const statusEl = document.getElementById('status');

// a record keeps its text in the listdoc field name, the other fields stay
// in the state unused
const TEXT = 'name';

const TEXT_MAX = 2000;

const ACCESS = { read: 'перегляд', edit: 'редагування' };

const ERRORS = {
  invalid: 'Перевірте введені дані.',
  unauthorized: 'Сесія завершилась. Увійдіть знову.',
  forbidden: 'Недостатньо прав.',
  origin: 'Сервер відхилив запит (неправильне джерело).',
  not_found: 'Не знайдено.',
  login_taken: 'Такий логін уже існує.',
  last_admin: 'Має лишитися хоча б один увімкнений адміністратор.',
  device_limit: 'Досягнуто ліміту пристроїв цього користувача. Зверніться до адміністратора.',
  too_large: 'Завеликий запит.',
  rate_limited: 'Забагато невдалих спроб входу. Спробуйте через 15 хвилин.',
  internal: 'Помилка сервера. Спробуйте пізніше.',
};

const app = {
  crdt: null,
  sync: null,
  user: null, // {id, login, admin}
  replica: 0,
  screen: null, // {kind, id?, update?()}
  flash: '',
  notice: '',
  installPrompt: null,
  hideIosHint: false,
  lastRefresh: 0,
  release: null, // of the web lock
  parked: false, // the clients are handed to the service worker
  syncReg: null, // a service worker registration with background sync
};

// the server can't tell us about a new grant, so poll: every POLL_MS, or
// POLL_IDLE_MS with no open connection, so a disabled user without an open
// page is logged out within 5 s
const POLL_MS = 30000;
const POLL_IDLE_MS = 2000;
const POLL_TICK_MS = 1000;

const LOCK = 'crdtlist';
const PUSH_TAG = 'crdtlist-push';
const YIELD_WAIT_MS = 5000;

const PARKED = 'Застосунок відновлює зʼєднання. Спробуйте ще раз за мить.';

function el(tag, props = {}, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === 'class') e.className = v;
    else if (k === 'text') e.textContent = v;
    else if (k.startsWith('on')) e.addEventListener(k.slice(2), v);
    else if (k in e && typeof e[k] !== 'function') e[k] = v;
    else e.setAttribute(k, v === true ? '' : String(v));
  }
  for (const c of children.flat()) {
    if (c !== null && c !== undefined && c !== false) e.append(c);
  }
  return e;
}

function describe(err) {
  if (err instanceof NetworkError) return 'Немає зʼєднання з сервером.';
  if (err instanceof ApiError) return ERRORS[err.code] ?? `Помилка ${err.status}.`;
  return `Помилка: ${err?.message ?? err}`;
}

async function apiCall(f) {
  try {
    return await f();
  } catch (err) {
    if (err instanceof ApiError && err.status === 401) sessionLost();
    throw err;
  }
}

function utf8Len(s) {
  return new TextEncoder().encode(s).length;
}

// the CSP forbids style attributes but not CSSOM, so the height goes
// through element.style
function fit(t) {
  t.style.height = 'auto';
  t.style.height = `${t.scrollHeight + t.offsetHeight - t.clientHeight}px`;
}

let fitWidth = window.innerWidth;

// only on width changes: a phone keyboard changes just the height
function fitAll() {
  if (window.innerWidth === fitWidth) return;
  fitWidth = window.innerWidth;
  for (const t of main.querySelectorAll('textarea')) fit(t);
}

function preview(text) {
  const line = (text ?? '').split('\n')[0].trim();
  if (!line) return 'без тексту';
  return line.length > 60 ? `${line.slice(0, 60)}…` : line;
}

function show(...nodes) {
  main.replaceChildren(...nodes.filter((n) => n !== null && n !== undefined && n !== false));
}

function takeFlash() {
  const f = app.flash;
  app.flash = '';
  return f ? el('p', { class: 'notice', text: f }) : null;
}

function message() {
  const p = el('p', { class: 'error', role: 'alert', hidden: true });
  return {
    node: p,
    set(text, ok = false) {
      p.textContent = text;
      p.className = ok ? 'done' : 'error';
      p.hidden = !text;
    },
  };
}

function nav(...links) {
  return el('nav', { class: 'nav' }, links.map(([href, text]) => el('a', { href, text })));
}

function isIos() {
  return /iPad|iPhone|iPod/.test(navigator.userAgent) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1);
}

function standalone() {
  return navigator.standalone === true || window.matchMedia('(display-mode: standalone)').matches;
}

function updateStatus() {
  if (!app.user || !app.sync) {
    statusEl.replaceChildren();
    return;
  }
  const pages = app.sync.list();
  const online = pages.filter((p) => p.state === 'online').length;
  const connecting = pages.filter((p) => p.state === 'connecting').length;
  let state;
  if (!app.sync.online || (pages.length > 0 && online === 0 && connecting === 0)) state = el('span', { class: 'st-bad', text: 'Офлайн' });
  else if (pages.length > 0 && online === 0) state = el('span', { class: 'muted', text: 'Підключення…' });
  else state = el('span', { class: 'st-ok', text: 'Онлайн' });
  const waiting = app.sync.totalPending();
  statusEl.replaceChildren(state, waiting > 0 ? ' · ' : '', waiting > 0 ? el('span', { class: 'st-bad', text: `очікують змін: ${waiting}` }) : '');
}

function pageStatus(p) {
  if (!p.synced) return ['ще не синхронізовано', 'st-bad'];
  if (p.pending > 0) return [`очікують змін: ${p.pending}`, 'st-bad'];
  if (p.state === 'online') return ['синхронізовано', 'st-ok'];
  return ['офлайн, збережено на пристрої', 'st-bad'];
}

function route() {
  return location.hash.replace(/^#\/?/, '').split('/').filter(Boolean);
}

function go(hash) {
  if (location.hash === hash) render();
  else location.hash = hash;
}

function render() {
  window.scrollTo(0, 0);
  updateStatus();
  if (!app.user) {
    renderLogin();
    return;
  }
  const [a, b, c] = route();
  if (!a) return renderPages();
  if (a === 'p' && /^[1-9][0-9]*$/.test(b ?? '')) return renderPage(Number(b));
  if (a === 'account') return renderAccount();
  if (a === 'admin' && app.user.admin) {
    if (b === 'users') return renderUsers();
    if (b === 'pages') return renderAdminPages();
    if (b === 'access' && /^[1-9][0-9]*$/.test(c ?? '')) return renderAccess(Number(c));
  }
  go('#/');
}

function changed(ps) {
  if (app.parked) return;
  updateStatus();
  const s = app.screen;
  if (!s) return;
  if (s.kind === 'pages') renderPages();
  else if (s.kind === 'page' && (ps === null || ps.id === s.id)) s.update();
}

function pageRemoved(id, reason) {
  const s = app.screen;
  if (s && s.kind === 'page' && s.id === id) {
    app.flash = reason === 'gone' ? 'Сторінку видалено.' : 'Доступ до сторінки закрито.';
    go('#/');
    return;
  }
  changed(null);
}

function notify(ps, code) {
  if (code === 'too_large') {
    app.flash = `Сторінка «${ps.title}» досягла граничного розміру: останні зміни не прийнято сервером.`;
    const s = app.screen;
    if (s && s.kind === 'page' && s.id === ps.id) renderPage(ps.id);
  }
}

async function refresh() {
  const user = app.user;
  if (!user || app.parked) return;
  app.lastRefresh = Date.now();
  try {
    if (!app.replica) await ensureDevice(user);
    const me = await api.me();
    if (me.id !== user.id) {
      sessionLost();
      return;
    }
    if (me.admin !== user.admin || me.login !== user.login) {
      app.user = me;
      await db.putUser(me);
    }
    const pages = await api.pages();
    if (app.user && app.user.id === user.id) await app.sync.setPages(pages);
  } catch (err) {
    if (err instanceof ApiError && err.status === 401) sessionLost();
    else if (!(err instanceof NetworkError)) console.warn('refresh failed', err);
    changed(null);
  }
}

async function ensureDevice(user) {
  try {
    const { replica } = await api.createDevice();
    await db.putDevice(user.id, replica);
    app.replica = replica;
    app.sync.setReplica(replica);
    app.notice = '';
  } catch (err) {
    if (err instanceof ApiError && err.code === 'device_limit') app.notice = ERRORS.device_limit;
    throw err;
  }
}

function sessionLost() {
  if (!app.user) return;
  app.sync.close();
  app.user = null;
  app.replica = 0;
  app.flash = 'Сесія завершилась. Увійдіть знову.';
  db.deleteUser().catch((err) => console.warn('deleting the user failed', err));
  go('#/');
}

async function enter(user) {
  app.user = user;
  app.replica = (await db.getDevice(user.id)) || 0;
  await app.sync.open(user, app.replica);
  render();
  app.sync.recheck();
}

function renderLogin() {
  app.screen = { kind: 'login' };
  const msg = message();
  const login = el('input', { type: 'text', name: 'username', autocomplete: 'username', autocapitalize: 'none', required: true, id: 'login' });
  const password = el('input', { type: 'password', name: 'password', autocomplete: 'current-password', required: true, id: 'password' });
  const button = el('button', { type: 'submit', text: 'Увійти' });
  const form = el('form', {
    class: 'card',
    onsubmit: async (ev) => {
      ev.preventDefault();
      button.disabled = true;
      msg.set('');
      try {
        await api.login(login.value.trim(), password.value);
        const me = await api.me();
        await db.putUser(me);
        await enter(me);
      } catch (err) {
        msg.set(err instanceof ApiError && err.status === 401 ? 'Неправильний логін або пароль.' : describe(err));
        button.disabled = false;
      }
    },
  },
  el('label', { for: 'login', text: 'Логін' }), login,
  el('label', { for: 'password', text: 'Пароль' }), password,
  el('div', { class: 'row' }, button),
  msg.node);
  show(el('h1', { text: 'Вхід' }), takeFlash(), form);
}

function renderPages() {
  app.screen = { kind: 'pages' };
  const links = [['#/account', 'Акаунт']];
  if (app.user.admin) links.push(['#/admin/users', 'Користувачі'], ['#/admin/pages', 'Керування сторінками']);
  const items = app.sync.list();
  const hints = [];
  if (app.notice) hints.push(el('p', { class: 'notice error', text: app.notice }));
  if (isIos() && !standalone() && !app.hideIosHint) {
    hints.push(el('p', { class: 'notice small' },
      'Щоб iOS не видаляв збережені сторінки, додайте застосунок на початковий екран: «Поділитися» → «На початковий екран». ',
      el('a', { href: '#/', text: 'Сховати', onclick: (ev) => { ev.preventDefault(); app.hideIosHint = true; renderPages(); } })));
  }
  const list = items.length === 0
    ? el('p', { class: 'muted', text: app.sync.online ? 'Немає доступних сторінок.' : 'Немає збережених сторінок.' })
    : el('ul', { class: 'list' }, items.map((p) => {
      const [st, cls] = pageStatus(p);
      return el('li', { class: 'card' },
        el('a', { class: 'page-link', href: `#/p/${p.id}` },
          el('div', { class: 'title', text: p.title }),
          el('div', { class: 'meta' },
            el('span', { text: ACCESS[p.access] ?? p.access }),
            el('span', { class: cls, text: st }))));
    }));
  show(nav(...links), takeFlash(), ...hints, el('h1', { text: 'Сторінки' }), list);
}

// duplicates after concurrent moves share an id, so number the occurrences
function keysOf(recs) {
  const seen = new Map();
  return recs.map((r) => {
    const n = (seen.get(r.id) ?? 0) + 1;
    seen.set(r.id, n);
    return `${r.id}#${n}`;
  });
}

function indexOfKey(ps, key) {
  return keysOf(ps.view()).indexOf(key);
}

function renderPage(id) {
  const ps = app.sync.get(id);
  if (!ps) {
    app.screen = { kind: 'page', id, update: () => { if (app.sync.get(id)) renderPage(id); } };
    show(nav(['#/', '← Сторінки']), el('p', { class: 'notice', text: app.sync.online ? 'Сторінку не знайдено або доступ до неї закрито.' : 'Цієї сторінки немає на пристрої.' }));
    return;
  }
  const msg = message();
  const title = el('h1');
  const info = el('div', { class: 'meta' });
  const unsynced = el('p', { class: 'notice small', hidden: true, text: 'Сторінка ще не синхронізована з сервером на цьому пристрої. Редагування стане доступним після першого підключення.' });
  const list = el('ul', { class: 'list' });
  const empty = el('p', { class: 'muted', text: 'Записів поки немає.', hidden: true });
  const items = new Map();

  const run = async (mutate) => {
    msg.set('');
    if (app.parked) {
      msg.set(PARKED);
      return;
    }
    try {
      await ps.edit(mutate);
      if (!ps.connected()) registerPush();
    } catch (err) {
      msg.set(err?.message?.includes('out of range') || err?.message?.includes('not applicable')
        ? 'Запис змінився або його видалено. Спробуйте ще раз.'
        : describe(err));
    }
  };

  const newText = el('input', { type: 'text', 'aria-label': 'Новий запис', placeholder: 'Новий запис', enterKeyHint: 'done', maxlength: TEXT_MAX });
  const addForm = el('form', {
    class: 'add row',
    onsubmit: (ev) => {
      ev.preventDefault();
      const text = newText.value.trim();
      if (!text) return;
      if (app.parked) {
        msg.set(PARKED);
        return;
      }
      newText.value = '';
      run((c, h) => c.addRecord(h, c.view(h).length, text));
    },
  }, newText, el('button', { type: 'submit', text: 'Додати' }));

  function makeItem(editable) {
    // fitted: the height matches the text. fill clears it on change, update
    // fits the item once it is in the document
    const it = { key: '', rec: null, index: 0, editable, fitted: false };
    const li = el('li', { class: 'record' });
    it.li = li;
    if (editable) {
      const text = el('textarea', { rows: 1, 'aria-label': 'Текст запису', maxlength: TEXT_MAX });
      text.addEventListener('input', () => {
        text.dataset.dirty = '1';
        fit(text);
      });
      text.addEventListener('change', () => {
        delete text.dataset.dirty;
        const v = text.value;
        if (it.rec && v !== it.rec[TEXT]) {
          const recID = it.rec.id;
          run((c, h) => c.editField(h, recID, TEXT, v));
        }
      });
      it.text = text;
      const move = (delta) => () => {
        const key = it.key;
        run((c, h) => {
          const i = indexOfKey(ps, key);
          if (i < 0) throw new Error('not applicable');
          return c.moveRecord(h, i, i + delta);
        });
      };
      it.up = el('button', { type: 'button', class: 'secondary', text: '↑ Вище', onclick: move(-1) });
      it.down = el('button', { type: 'button', class: 'secondary', text: '↓ Нижче', onclick: move(1) });
      const del = el('button', {
        type: 'button',
        class: 'danger',
        text: 'Видалити',
        onclick: () => {
          if (!window.confirm(`Видалити запис «${preview(it.rec?.[TEXT])}»?`)) return;
          const key = it.key;
          run((c, h) => {
            const i = indexOfKey(ps, key);
            if (i < 0) throw new Error('not applicable');
            return c.deleteRecord(h, i);
          });
        },
      });
      li.append(text, el('div', { class: 'actions' }, it.up, it.down, del));
    } else {
      it.text = el('div', { class: 'text' });
      li.append(it.text);
    }
    return it;
  }

  function fill(it, rec, i, n) {
    it.rec = rec;
    it.index = i;
    const v = rec[TEXT];
    if (it.editable) {
      const t = it.text;
      if (document.activeElement !== t && !t.dataset.dirty && t.value !== v) {
        t.value = v;
        it.fitted = false;
      }
      it.up.disabled = i === 0;
      it.down.disabled = i === n - 1;
    } else {
      it.text.textContent = v || '—';
      it.text.classList.toggle('empty', !v);
    }
  }

  function update() {
    if (app.sync.get(id) !== ps) {
      renderPage(id);
      return;
    }
    title.textContent = ps.title;
    const editable = ps.canEdit();
    const [st, cls] = pageStatus({ synced: ps.synced(), pending: ps.pending(), state: ps.state });
    info.replaceChildren(el('span', { text: ACCESS[ps.access] ?? ps.access }), el('span', { class: cls, text: st }));
    unsynced.hidden = ps.synced();
    addForm.hidden = !editable;
    let recs = [];
    try {
      recs = ps.view();
    } catch (err) {
      console.warn('view failed', err);
    }
    const keys = keysOf(recs);
    const wanted = new Set(keys);
    for (const [k, it] of items) {
      if (!wanted.has(k)) {
        it.li.remove();
        items.delete(k);
      }
    }
    recs.forEach((rec, i) => {
      const k = keys[i];
      let it = items.get(k);
      if (!it || it.editable !== editable) {
        if (it) it.li.remove();
        it = makeItem(editable);
        items.set(k, it);
      }
      it.key = k;
      fill(it, rec, i, recs.length);
      const at = list.children[i];
      if (at !== it.li) list.insertBefore(it.li, at ?? null);
    });
    // only measurable in the document
    for (const it of items.values()) {
      if (it.editable && !it.fitted) {
        fit(it.text);
        it.fitted = true;
      }
    }
    empty.hidden = recs.length > 0;
  }

  app.screen = { kind: 'page', id, update };
  show(nav(['#/', '← Сторінки']), takeFlash(), title, info, unsynced, msg.node, list, empty, addForm);
  update();
}

function renderAccount() {
  app.screen = { kind: 'account' };
  const msg = message();
  const oldPw = el('input', { type: 'password', id: 'old-pw', autocomplete: 'current-password', required: true });
  const newPw = el('input', { type: 'password', id: 'new-pw', autocomplete: 'new-password', required: true });
  const again = el('input', { type: 'password', id: 'again-pw', autocomplete: 'new-password', required: true });
  const form = el('form', {
    class: 'card',
    onsubmit: async (ev) => {
      ev.preventDefault();
      msg.set('');
      if (newPw.value !== again.value) return msg.set('Нові паролі не збігаються.');
      const n = utf8Len(newPw.value);
      if (n < 10 || n > 128) return msg.set('Новий пароль має містити від 10 до 128 байтів.');
      try {
        await apiCall(() => api.changePassword(oldPw.value, newPw.value));
        form.reset();
        msg.set('Пароль змінено. Інші сесії завершено.', true);
      } catch (err) {
        msg.set(err instanceof ApiError && err.status === 403 ? 'Поточний пароль неправильний.' : describe(err));
      }
    },
  },
  el('h2', { text: 'Зміна пароля' }),
  el('label', { for: 'old-pw', text: 'Поточний пароль' }), oldPw,
  el('label', { for: 'new-pw', text: 'Новий пароль (10–128 байтів)' }), newPw,
  el('label', { for: 'again-pw', text: 'Новий пароль ще раз' }), again,
  el('div', { class: 'row' }, el('button', { type: 'submit', text: 'Змінити пароль' })),
  msg.node);

  const out = message();
  const logout = el('button', { type: 'button', class: 'danger', text: 'Вийти', onclick: () => doLogout(out) });
  const extra = [];
  if (app.installPrompt) {
    extra.push(el('button', {
      type: 'button',
      class: 'secondary',
      text: 'Встановити застосунок',
      onclick: async () => {
        const p = app.installPrompt;
        app.installPrompt = null;
        p.prompt();
        await p.userChoice.catch(() => null);
        renderAccount();
      },
    }));
  } else if (isIos() && !standalone()) {
    extra.push(el('p', { class: 'small muted', text: 'На iPhone: «Поділитися» → «На початковий екран», щоб дані не видалялися.' }));
  }
  show(nav(['#/', '← Сторінки']), el('h1', { text: 'Акаунт' }),
    el('div', { class: 'card' },
      el('div', { class: 'user-row' }, el('span', { class: 'login', text: app.user.login }), ' ', app.user.admin ? el('span', { class: 'badge', text: 'адміністратор' }) : null),
      el('div', { class: 'row' }, ...extra, logout), out.node),
    form);
}

async function doLogout(msg) {
  const waiting = app.sync.totalPending();
  if (waiting > 0 && !window.confirm(`Змін, ще не переданих на сервер: ${waiting}. Після виходу вони зникнуть із цього пристрою. Вийти?`)) return;
  try {
    await api.logout();
  } catch (err) {
    if (err instanceof NetworkError) {
      msg.set('Для виходу потрібне зʼєднання з сервером.');
      return;
    }
    if (!(err instanceof ApiError && err.status === 401)) {
      msg.set(describe(err));
      return;
    }
  }
  const user = app.user;
  app.sync.close();
  app.user = null;
  app.replica = 0;
  // the replica stays in devices, it belongs to this browser profile
  await db.deleteUserPages(user.id).catch((err) => console.warn(err));
  await db.deleteUser().catch((err) => console.warn(err));
  go('#/');
}

function renderUsers() {
  app.screen = { kind: 'users' };
  const msg = message();
  const list = el('ul', { class: 'list' }, el('li', { class: 'muted', text: 'Завантаження…' }));

  const login = el('input', { type: 'text', id: 'u-login', autocomplete: 'off', autocapitalize: 'none', required: true });
  const password = el('input', { type: 'password', id: 'u-pw', autocomplete: 'new-password', required: true });
  const admin = el('input', { type: 'checkbox', id: 'u-admin' });
  const create = el('form', {
    class: 'card',
    onsubmit: async (ev) => {
      ev.preventDefault();
      msg.set('');
      try {
        await apiCall(() => api.createUser(login.value.trim(), password.value, admin.checked));
        msg.set(`Користувача «${login.value.trim().toLowerCase()}» створено.`, true);
        create.reset();
        load();
      } catch (err) {
        msg.set(err instanceof ApiError && err.code === 'invalid'
          ? 'Логін: 3–32 символи a-z, 0-9, «.», «_», «-». Пароль: 10–128 байтів.'
          : describe(err));
      }
    },
  },
  el('h2', { text: 'Новий користувач' }),
  el('label', { for: 'u-login', text: 'Логін' }), login,
  el('label', { for: 'u-pw', text: 'Пароль' }), password,
  el('label', { class: 'check', for: 'u-admin' }, admin, 'Адміністратор'),
  el('div', { class: 'row' }, el('button', { type: 'submit', text: 'Створити' })));

  async function patch(u, body, done) {
    msg.set('');
    try {
      await apiCall(() => api.updateUser(u.id, body));
      if (done) msg.set(done, true);
      if (u.id === app.user?.id) app.sync.recheck();
      load();
    } catch (err) {
      msg.set(describe(err));
    }
  }

  function userItem(u) {
    const pw = el('input', { type: 'password', autocomplete: 'new-password', 'aria-label': `Новий пароль для ${u.login}`, placeholder: 'Новий пароль' });
    const pwForm = el('form', {
      class: 'row',
      hidden: true,
      onsubmit: (ev) => {
        ev.preventDefault();
        const n = utf8Len(pw.value);
        if (n < 10 || n > 128) {
          msg.set('Пароль має містити від 10 до 128 байтів.');
          return;
        }
        patch(u, { password: pw.value }, `Пароль користувача «${u.login}» змінено.`);
      },
    }, pw, el('button', { type: 'submit', text: 'Зберегти' }));
    const created = new Date(u.created_at);
    return el('li', { class: 'card user-row' },
      el('div', {}, el('span', { class: 'login', text: u.login }), ' ',
        u.admin ? el('span', { class: 'badge', text: 'адміністратор' }) : null, ' ',
        u.disabled ? el('span', { class: 'badge', text: 'вимкнений' }) : null),
      el('div', { class: 'meta', text: `створено ${Number.isNaN(created.getTime()) ? u.created_at : created.toLocaleDateString('uk-UA')}` }),
      el('div', { class: 'row' },
        el('button', { type: 'button', class: 'secondary', text: 'Новий пароль', onclick: () => { pwForm.hidden = !pwForm.hidden; if (!pwForm.hidden) pw.focus(); } }),
        el('button', { type: 'button', class: 'secondary', text: u.disabled ? 'Увімкнути' : 'Вимкнути', onclick: () => patch(u, { disabled: !u.disabled }) }),
        el('button', { type: 'button', class: 'secondary', text: u.admin ? 'Зняти права адміністратора' : 'Зробити адміністратором', onclick: () => patch(u, { admin: !u.admin }) }),
        el('button', {
          type: 'button',
          class: 'danger',
          text: 'Видалити',
          onclick: async () => {
            if (!window.confirm(`Видалити користувача «${u.login}»?`)) return;
            msg.set('');
            try {
              await apiCall(() => api.deleteUser(u.id));
              load();
            } catch (err) {
              msg.set(describe(err));
            }
          },
        })),
      pwForm);
  }

  async function load() {
    try {
      const users = await apiCall(() => api.users());
      if (app.screen?.kind !== 'users') return;
      list.replaceChildren(...users.map(userItem));
    } catch (err) {
      list.replaceChildren(el('li', { class: 'error', text: describe(err) }));
    }
  }

  show(nav(['#/', '← Сторінки'], ['#/admin/pages', 'Керування сторінками']), el('h1', { text: 'Користувачі' }), msg.node, create, el('h2', { text: 'Усі користувачі' }), list);
  load();
}

function renderAdminPages() {
  app.screen = { kind: 'admin-pages' };
  const msg = message();
  const list = el('ul', { class: 'list' }, el('li', { class: 'muted', text: 'Завантаження…' }));
  const title = el('input', { type: 'text', id: 'p-title', required: true, maxlength: 100 });
  const create = el('form', {
    class: 'card',
    onsubmit: async (ev) => {
      ev.preventDefault();
      msg.set('');
      try {
        await apiCall(() => api.createPage(title.value));
        msg.set(`Сторінку «${title.value}» створено.`, true);
        create.reset();
        load();
        app.sync.recheck();
      } catch (err) {
        msg.set(err instanceof ApiError && err.code === 'invalid' ? 'Назва має містити від 1 до 100 символів.' : describe(err));
      }
    },
  },
  el('h2', { text: 'Нова сторінка' }),
  el('label', { for: 'p-title', text: 'Назва' }), title,
  el('div', { class: 'row' }, el('button', { type: 'submit', text: 'Створити' })));

  function pageItem(p) {
    const input = el('input', { type: 'text', value: p.title, maxlength: 100, 'aria-label': `Нова назва для ${p.title}` });
    const rename = el('form', {
      class: 'row',
      hidden: true,
      onsubmit: async (ev) => {
        ev.preventDefault();
        msg.set('');
        try {
          await apiCall(() => api.renamePage(p.id, input.value));
          load();
          app.sync.recheck();
        } catch (err) {
          msg.set(err instanceof ApiError && err.code === 'invalid' ? 'Назва має містити від 1 до 100 символів.' : describe(err));
        }
      },
    }, input, el('button', { type: 'submit', text: 'Зберегти' }));
    return el('li', { class: 'card' },
      el('div', { class: 'page-link' }, el('a', { class: 'title', href: `#/p/${p.id}`, text: p.title })),
      el('div', { class: 'row' },
        el('button', { type: 'button', class: 'secondary', text: 'Перейменувати', onclick: () => { rename.hidden = !rename.hidden; } }),
        el('button', { type: 'button', class: 'secondary', text: 'Доступ', onclick: () => go(`#/admin/access/${p.id}`) }),
        el('button', {
          type: 'button',
          class: 'danger',
          text: 'Видалити',
          onclick: async () => {
            if (!window.confirm(`Видалити сторінку «${p.title}» з усіма записами для всіх користувачів?`)) return;
            msg.set('');
            try {
              await apiCall(() => api.deletePage(p.id));
              load();
              app.sync.recheck();
            } catch (err) {
              msg.set(describe(err));
            }
          },
        })),
      rename);
  }

  async function load() {
    try {
      const pages = await apiCall(() => api.pages());
      if (app.screen?.kind !== 'admin-pages') return;
      list.replaceChildren(...(pages.length ? pages.map(pageItem) : [el('li', { class: 'muted', text: 'Сторінок ще немає.' })]));
    } catch (err) {
      list.replaceChildren(el('li', { class: 'error', text: describe(err) }));
    }
  }

  show(nav(['#/', '← Сторінки'], ['#/admin/users', 'Користувачі']), el('h1', { text: 'Керування сторінками' }), msg.node, create, el('h2', { text: 'Усі сторінки' }), list);
  load();
}

function renderAccess(pageId) {
  app.screen = { kind: 'access', id: pageId };
  const msg = message();
  const heading = el('h1', { text: 'Доступ' });
  const list = el('ul', { class: 'list' }, el('li', { class: 'muted', text: 'Завантаження…' }));

  function grantItem(u, access) {
    if (u.admin) {
      return el('li', { class: 'card grant-row' }, el('span', { class: 'login', text: u.login }), el('span', { class: 'small muted', text: 'адміністратор: редагування завжди' }));
    }
    const select = el('select', { 'aria-label': `Доступ для ${u.login}` },
      el('option', { value: '', text: 'немає' }),
      el('option', { value: 'read', text: ACCESS.read }),
      el('option', { value: 'edit', text: ACCESS.edit }));
    select.value = access;
    let current = access;
    select.addEventListener('change', async () => {
      const next = select.value;
      select.disabled = true;
      msg.set('');
      try {
        await apiCall(() => (next ? api.setGrant(pageId, u.id, next) : api.deleteGrant(pageId, u.id)));
        current = next;
        msg.set(`Доступ користувача «${u.login}»: ${next ? ACCESS[next] : 'немає'}.`, true);
      } catch (err) {
        select.value = current;
        msg.set(describe(err));
      } finally {
        select.disabled = false;
      }
    });
    return el('li', { class: 'card grant-row' },
      el('span', { class: 'login' }, u.login, u.disabled ? el('span', { class: 'small muted', text: ' (вимкнений)' }) : null),
      select);
  }

  async function load() {
    try {
      const [users, grants, pages] = await Promise.all([
        apiCall(() => api.users()),
        apiCall(() => api.grants(pageId)),
        apiCall(() => api.pages()),
      ]);
      if (app.screen?.kind !== 'access' || app.screen.id !== pageId) return;
      const page = pages.find((p) => p.id === pageId);
      heading.textContent = `Доступ: ${page ? page.title : `сторінка ${pageId}`}`;
      const byUser = new Map(grants.map((g) => [g.user_id, g.access]));
      list.replaceChildren(...users.map((u) => grantItem(u, byUser.get(u.id) ?? '')));
    } catch (err) {
      list.replaceChildren(el('li', { class: 'error', text: describe(err) }));
    }
  }

  show(nav(['#/admin/pages', '← Керування сторінками']), heading, msg.node, list);
  load();
}

function fatal(text) {
  app.screen = null;
  show(el('p', { class: 'notice error', text }));
}

async function start() {
  try {
    app.crdt = await loadBridge();
  } catch (err) {
    console.error(err);
    fatal('Не вдалося запустити застосунок. Оновіть сторінку.');
    return;
  }
  if (navigator.storage && navigator.storage.persist) {
    navigator.storage.persist().catch(() => false);
  }
  app.sync = new Sync(app.crdt, { changed, refresh, sessionLost, pageRemoved, notify });
  window.addEventListener('hashchange', render);
  window.addEventListener('resize', fitAll);
  window.addEventListener('online', () => app.sync.setOnline(true));
  window.addEventListener('offline', () => app.sync.setOnline(false));
  document.addEventListener('visibilitychange', () => {
    lockStep(document.visibilityState === 'visible' ? resume : handOver);
  });
  setInterval(poll, POLL_TICK_MS);

  let user;
  try {
    user = await db.getUser();
  } catch (err) {
    console.error(err);
    fatal('Сховище браузера недоступне. Вимкніть приватний режим або дозвольте зберігати дані сайту.');
    return;
  }
  try {
    const me = await api.me();
    user = me;
    await db.putUser(me);
  } catch (err) {
    if (err instanceof ApiError && err.status === 401) {
      // session ended while the app was closed: log in again, the stored
      // pages stay for the next login
      if (user) app.flash = 'Сесія завершилась. Увійдіть знову.';
      user = undefined;
      await db.deleteUser().catch(() => {});
    } else if (!(err instanceof NetworkError)) {
      console.warn('GET /api/me failed', err);
    }
    // offline: start with the stored user and pages
  }
  if (!user) {
    render();
    return;
  }
  await enter(user);
}

function poll() {
  if (!app.user || document.visibilityState !== 'visible' || !app.sync.online) return;
  const open = app.sync.list().some((p) => p.state === 'online');
  const due = open ? POLL_MS : POLL_IDLE_MS;
  if (Date.now() - app.lastRefresh >= due) app.sync.recheck();
}

function otherTab() {
  app.screen = null;
  show(el('p', { class: 'notice', text: 'Застосунок уже відкрито в іншій вкладці цього браузера. Закрийте цю вкладку та працюйте в тій.' }));
}

function registerPush() {
  app.syncReg?.sync.register(PUSH_TAG).catch(() => {});
}

// one tab per browser profile, and never a tab and the service worker at
// once: both would share the replica and issue the same dots

// resolves with the release function, or null when the lock stays taken
function requestLock(options) {
  return new Promise((resolve, reject) => {
    navigator.locks.request(LOCK, options, (lock) => {
      if (!lock) {
        resolve(null);
        return undefined;
      }
      return new Promise((release) => resolve(release));
    }).catch(reject);
  });
}

async function takeLock() {
  const release = await requestLock({ ifAvailable: true });
  if (release) return release;
  const worker = navigator.serviceWorker?.controller;
  if (!worker) return null;
  // a background push may hold it
  worker.postMessage({ type: 'yield' });
  try {
    return await requestLock({ signal: AbortSignal.timeout(YIELD_WAIT_MS) });
  } catch (err) {
    if (err?.name === 'TimeoutError' || err?.name === 'AbortError') return null;
    throw err;
  }
}

let lockQueue = Promise.resolve();

function lockStep(f) {
  lockQueue = lockQueue.then(f).catch((err) => console.warn('web lock', err));
}

// a hidden app may be frozen while it keeps the lock, so with waiting
// changes it hands the clients to the service worker
async function handOver() {
  if (document.visibilityState !== 'hidden' || app.parked || !app.release || !app.syncReg || !app.user) return;
  if (app.sync.totalPending() === 0) return;
  registerPush();
  app.parked = true;
  await app.sync.park();
  app.release();
  app.release = null;
}

async function resume() {
  if (document.visibilityState !== 'visible') return;
  if (!app.parked) {
    if (app.user) app.sync.wake();
    return;
  }
  const release = await takeLock();
  if (!release) {
    otherTab();
    return;
  }
  app.release = release;
  app.parked = false;
  // the worker may have changed the stored clients
  if (app.user) {
    await app.sync.open(app.user, app.replica);
    app.sync.recheck();
  }
  if (!app.screen) render();
}

async function boot() {
  if (!(navigator.locks && navigator.locks.request)) {
    start();
    return;
  }
  let release;
  try {
    release = await takeLock();
  } catch (err) {
    console.warn('web lock', err);
    start();
    return;
  }
  if (!release) {
    otherTab();
    return;
  }
  app.release = release;
  start();
}

window.addEventListener('beforeinstallprompt', (ev) => {
  ev.preventDefault();
  app.installPrompt = ev;
});

if ('serviceWorker' in navigator) {
  navigator.serviceWorker.register('/sw.js').catch((err) => console.warn('service worker', err));
  navigator.serviceWorker.ready.then((reg) => {
    if ('sync' in reg) app.syncReg = reg;
  });
}

boot();
