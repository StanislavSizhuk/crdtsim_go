// the server replaces __VCS_REF__ with the commit, so every release gets
// its own cache

// a classic worker can't import scripts after installation
importScripts('wasm_exec.js');

const CACHE = 'crdtlist-__VCS_REF__';

const SHELL = [
  '/index.html',
  '/app.js',
  '/api.js',
  '/bridge.js',
  '/db.js',
  '/sync.js',
  '/style.css',
  '/app.wasm',
  '/wasm_exec.js',
  '/manifest.webmanifest',
  '/icon.svg',
  '/icon-180.png',
  '/icon-192.png',
  '/icon-512.png',
];

self.addEventListener('install', (event) => {
  event.waitUntil((async () => {
    const cache = await caches.open(CACHE);
    // reload: the http cache may still hold the last release
    await cache.addAll(SHELL.map((path) => new Request(path, { cache: 'reload' })));
    await self.skipWaiting();
  })());
});

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    for (const name of await caches.keys()) {
      if (name.startsWith('crdtlist-') && name !== CACHE) await caches.delete(name);
    }
    await self.clients.claim();
  })());
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname.startsWith('/api/') || url.pathname.startsWith('/ws/') || url.pathname === '/healthz') return;
  if (req.mode === 'navigate') {
    // every path of the app is index.html, routes live in the hash
    event.respondWith(cached('/index.html', req));
    return;
  }
  if (SHELL.includes(url.pathname)) event.respondWith(cached(url.pathname, req));
  // everything else, /api/ and /ws/ included, goes to the network
});

async function cached(path, req) {
  const cache = await caches.open(CACHE);
  const hit = await cache.match(path);
  return hit ?? fetch(req);
}

// background push of waiting changes, where the browser has background sync

const PUSH_TAG = 'crdtlist-push';
const LOCK = 'crdtlist';
const DB_NAME = 'crdtlist';
const DB_VERSION = 1;
const LOCK_WAIT_MS = 10000;
const RUN_MS = 120000;
const FETCH_MS = 10000;
const CLOSE_BAD_MESSAGE = 4000;

let bridge = null;
let active = null;

self.addEventListener('sync', (event) => {
  if (event.tag === PUSH_TAG) event.waitUntil(push());
});

self.addEventListener('message', (event) => {
  if (event.data?.type === 'yield' && event.source?.type === 'window' && active) active.yield();
});

async function push() {
  const run = new Run();
  active = run;
  try {
    await run.start();
  } finally {
    if (active === run) active = null;
    run.close();
  }
}

class Run {
  constructor() {
    this.yielded = false;
    this.waiting = new AbortController();
    this.pages = [];
    this.db = null;
    this.check = null;
  }

  async start() {
    this.db = await openDB();
    const user = await getUser(this.db);
    if (!user || (await waitingPages(this.db, user.id)).length === 0) return;
    if (this.yielded || (await anyVisible())) return;
    // the app may be in the middle of handing the lock over
    const signal = AbortSignal.any([this.waiting.signal, AbortSignal.timeout(LOCK_WAIT_MS)]);
    let ok;
    try {
      ok = await navigator.locks.request(LOCK, { signal }, () => this.pushAll());
    } catch (err) {
      if (this.yielded) return;
      throw err;
    }
    if (!ok) throw new Error('some waiting changes were not pushed');
  }

  // true when the run may resolve
  async pushAll() {
    if (this.yielded) return true;
    const user = await getUser(this.db);
    if (!user) return true;
    const recs = await waitingPages(this.db, user.id);
    if (recs.length === 0) return true;
    const crdt = await loadBridge();
    if (this.yielded) return true;
    this.pages = recs.map((rec) => new PagePush(this, crdt, user.id, rec));
    const timer = setTimeout(() => this.stopAll(), RUN_MS);
    for (const p of this.pages) p.start();
    const results = await Promise.all(this.pages.map((p) => p.result));
    clearTimeout(timer);
    return this.yielded || results.includes('auth') || results.every((r) => r === 'done');
  }

  stopAll() {
    for (const p of this.pages) p.stop();
  }

  yield() {
    this.yielded = true;
    this.waiting.abort();
    this.stopAll();
  }

  // a refused upgrade hides its status, so ask the api once per run
  access(userId) {
    if (!this.check) this.check = checkAccess(userId);
    return this.check;
  }

  close() {
    this.db?.close();
    this.db = null;
  }
}

class PagePush {
  constructor(run, crdt, userId, rec) {
    this.run = run;
    this.crdt = crdt;
    this.userId = userId;
    this.id = rec.id;
    this.client = rec.client;
    this.h = 0;
    this.ws = null;
    this.opened = false;
    this.stopping = false;
    this.settled = false;
    this.queue = Promise.resolve();
    this.result = new Promise((resolve) => {
      this.finish = resolve;
    });
  }

  get key() { return `${this.userId}/${this.id}`; }

  start() {
    try {
      this.h = this.crdt.loadClient(this.client);
    } catch (err) {
      // the app replaces an unusable client, a retry can't help
      console.warn(`page ${this.id}: stored client unusable`, err);
      this.end('done');
      return;
    }
    const scheme = self.location.protocol === 'https:' ? 'wss:' : 'ws:';
    let ws;
    try {
      ws = new WebSocket(`${scheme}//${self.location.host}/ws/pages/${this.id}`);
    } catch (err) {
      console.warn(`page ${this.id}: connect`, err);
      this.end('not done');
      return;
    }
    ws.binaryType = 'arraybuffer';
    this.ws = ws;
    ws.onopen = () => {
      this.opened = true;
      this.enqueue(() => {
        if (ws.readyState !== WebSocket.OPEN) return;
        for (const m of this.crdt.connect(this.h)) ws.send(m);
      });
    };
    ws.onmessage = (ev) => {
      if (!(ev.data instanceof ArrayBuffer)) return;
      const bytes = new Uint8Array(ev.data);
      this.enqueue(() => this.receive(bytes));
    };
    ws.onclose = () => this.enqueue(() => this.closed());
  }

  enqueue(task) {
    this.queue = this.queue
      .then(() => (this.settled || this.stopping ? undefined : task()))
      .catch((err) => {
        console.warn(`page ${this.id}:`, err);
        this.end('not done');
      });
  }

  async receive(bytes) {
    let out;
    try {
      out = this.crdt.receive(this.h, bytes);
    } catch (err) {
      if (err.code) {
        await this.remoteError(err.code);
        return;
      }
      console.warn(`page ${this.id}: unusable message`, err);
      this.end('not done', CLOSE_BAD_MESSAGE);
      return;
    }
    await saveClient(this.run.db, this.key, this.crdt.save(this.h), this.crdt.pending(this.h));
    for (const m of out) this.ws?.send(m);
    if (this.crdt.pending(this.h) === 0) this.end('done');
  }

  async remoteError(code) {
    switch (code) {
      case 'forbidden':
      case 'too_large':
      case 'corrupt':
        // the client reset itself, which empties its waiting changes
        await saveClient(this.run.db, this.key, this.crdt.save(this.h), this.crdt.pending(this.h));
        this.end('done');
        break;
      case 'page_gone':
        await deletePage(this.run.db, this.key);
        this.end('done');
        break;
      case 'auth':
        this.end('auth');
        break;
      default:
        this.end('not done');
    }
  }

  async closed() {
    this.ws = null;
    if (this.opened) {
      this.end('not done');
      return;
    }
    const access = await this.run.access(this.userId);
    if (this.settled || this.stopping) return;
    if (access.auth) {
      this.end('auth');
    } else if (access.listed && !access.listed.has(this.id)) {
      await deletePage(this.run.db, this.key);
      this.end('done');
    } else {
      this.end('not done');
    }
  }

  // after the message in progress is saved
  stop() {
    if (this.settled || this.stopping) return;
    this.stopping = true;
    this.queue = this.queue.then(() => this.end('not done'));
  }

  end(outcome, code = 1000) {
    if (this.settled) return;
    this.settled = true;
    const ws = this.ws;
    this.ws = null;
    if (ws && ws.readyState <= WebSocket.OPEN) ws.close(code);
    if (this.h) {
      try {
        this.crdt.free(this.h);
      } catch {
        // already freed
      }
      this.h = 0;
    }
    this.finish(outcome);
    if (outcome === 'auth') this.run.stopAll();
  }
}

async function checkAccess(userId) {
  const get = (path) => fetch(path, {
    credentials: 'same-origin',
    referrerPolicy: 'same-origin',
    cache: 'no-store',
    signal: AbortSignal.timeout(FETCH_MS),
  });
  try {
    const me = await get('/api/me');
    if (me.status === 401) return { auth: true };
    if (!me.ok) return {};
    // the session of another user: these changes wait for their owner's login
    if ((await me.json()).id !== userId) return { auth: true };
    const pages = await get('/api/pages');
    if (pages.status === 401) return { auth: true };
    if (!pages.ok) return {};
    return { listed: new Set((await pages.json()).map((p) => p.id)) };
  } catch {
    return {};
  }
}

async function anyVisible() {
  const list = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
  return list.some((c) => c.visibilityState === 'visible');
}

// the same wrappers as bridge.js: go returns an Error instead of throwing
function loadBridge() {
  if (!bridge) {
    bridge = startBridge();
    bridge.catch(() => {
      bridge = null;
    });
  }
  return bridge;
}

async function startBridge() {
  const go = new self.Go();
  const cache = await caches.open(CACHE);
  let resp = await cache.match('/app.wasm');
  if (!resp) resp = await fetch('/app.wasm');
  if (!resp.ok) throw new Error(`app.wasm: HTTP ${resp.status}`);
  const { instance } = await WebAssembly.instantiate(await resp.arrayBuffer(), go.importObject);
  go.run(instance);
  const raw = self.crdtlistGo;
  if (!raw) throw new Error('app.wasm did not start');
  const api = {};
  for (const name of Object.keys(raw)) {
    api[name] = (...args) => {
      const r = raw[name](...args);
      if (r instanceof Error) throw r;
      return r;
    };
  }
  return api;
}

// the app owns the schema: an open that would create or upgrade is aborted
function openDB() {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(DB_NAME, DB_VERSION);
    req.onupgradeneeded = () => req.transaction.abort();
    req.onsuccess = () => {
      const db = req.result;
      db.onversionchange = () => db.close();
      resolve(db);
    };
    req.onerror = () => reject(req.error);
  });
}

function tx(db, stores, mode, fn) {
  return new Promise((resolve, reject) => {
    const t = mode === 'readwrite'
      ? db.transaction(stores, mode, { durability: 'strict' })
      : db.transaction(stores, mode);
    let result;
    t.oncomplete = () => resolve(result);
    t.onerror = () => reject(t.error);
    t.onabort = () => reject(t.error ?? new Error('IndexedDB transaction aborted'));
    fn(t, (v) => {
      result = v;
    });
  });
}

function getUser(db) {
  return tx(db, ['meta'], 'readonly', (t, set) => {
    const req = t.objectStore('meta').get('user');
    req.onsuccess = () => set(req.result);
  });
}

function waitingPages(db, userId) {
  return tx(db, ['pages'], 'readonly', (t, set) => {
    const out = [];
    set(out);
    const req = t.objectStore('pages').openCursor(IDBKeyRange.bound(`${userId}/`, `${userId}/￿`));
    req.onsuccess = () => {
      const cur = req.result;
      if (!cur) return;
      const id = Number(String(cur.key).slice(String(userId).length + 1));
      if (Number.isSafeInteger(id) && id > 0 && cur.value?.pending > 0) out.push({ id, ...cur.value });
      cur.continue();
    };
  });
}

// keeps title and access of the record
function saveClient(db, key, client, pending) {
  return tx(db, ['pages'], 'readwrite', (t) => {
    const store = t.objectStore('pages');
    const req = store.get(key);
    req.onsuccess = () => {
      if (req.result) store.put({ ...req.result, client, pending }, key);
    };
  });
}

function deletePage(db, key) {
  return tx(db, ['pages'], 'readwrite', (t) => {
    t.objectStore('pages').delete(key);
  });
}
