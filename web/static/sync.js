import { db } from './db.js';

const MIN_DELAY = 1000;
const MAX_DELAY = 30000;

// a client may close only with 1000 or 3000-4999; 4000 = a message we
// could not use, the next connection starts over
const CLOSE_BAD_MESSAGE = 4000;

export class PageSync {
  constructor(mgr, id, handle, info) {
    this.mgr = mgr;
    this.id = id;
    this.h = handle;
    this.title = info.title;
    this.access = info.access;
    this.ws = null;
    this.state = 'offline'; // offline | connecting | online
    this.attempt = 0;
    this.timer = null;
    this.stopped = false;
    this.opened = false;
    this.helloSent = false;
    this.lastError = '';
    this.queue = Promise.resolve();
  }

  get crdt() { return this.mgr.crdt; }

  view() { return this.crdt.view(this.h); }
  pending() { return this.crdt.pending(this.h); }
  synced() { return this.crdt.synced(this.h); }

  canEdit() { return this.access === 'edit' && this.synced(); }

  enqueue(task) {
    const p = this.queue.then(() => (this.stopped ? undefined : task()));
    this.queue = p.catch((err) => console.warn(`page ${this.id}:`, err));
    return p;
  }

  async save() {
    if (this.stopped) return;
    const rec = { client: this.crdt.save(this.h), title: this.title, access: this.access, pending: this.pending() };
    await db.putPage(this.mgr.user.id, this.id, rec);
  }

  edit(mutate) {
    return this.enqueue(async () => {
      const push = mutate(this.crdt, this.h);
      this.mgr.changed(this);
      await this.save();
      this.send(push);
      this.mgr.changed(this);
    });
  }

  connected() {
    const ws = this.ws;
    return !!ws && this.helloSent && ws.readyState === WebSocket.OPEN;
  }

  send(bytes) {
    if (this.connected()) this.ws.send(bytes);
  }

  setState(s) {
    if (this.state === s) return;
    this.state = s;
    this.mgr.changed(this);
  }

  connect() {
    if (this.stopped || this.ws || this.timer || !this.mgr.online) return;
    const scheme = location.protocol === 'https:' ? 'wss:' : 'ws:';
    let ws;
    try {
      ws = new WebSocket(`${scheme}//${location.host}/ws/pages/${this.id}`);
    } catch (err) {
      console.warn(`page ${this.id}: connect`, err);
      this.retry();
      return;
    }
    ws.binaryType = 'arraybuffer';
    this.ws = ws;
    this.opened = false;
    this.helloSent = false;
    this.lastError = '';
    this.setState('connecting');
    ws.onopen = () => {
      if (this.ws !== ws) return;
      this.opened = true;
      this.enqueue(() => {
        if (this.ws !== ws || ws.readyState !== WebSocket.OPEN) return;
        // hello, then every pending push: the server ignores a push it already has
        for (const m of this.crdt.connect(this.h)) ws.send(m);
        this.helloSent = true;
      });
    };
    ws.onmessage = (ev) => {
      if (!(ev.data instanceof ArrayBuffer)) return;
      const bytes = new Uint8Array(ev.data);
      this.enqueue(() => this.receive(ws, bytes));
    };
    // the close is queued behind earlier messages, so an Error is handled
    // before the close that follows it
    ws.onclose = (ev) => {
      this.enqueue(() => this.closed(ws, ev.code));
    };
  }

  async receive(ws, bytes) {
    let out;
    try {
      out = this.crdt.receive(this.h, bytes);
    } catch (err) {
      if (err.code) {
        await this.remoteError(err.code);
        return;
      }
      // no honest server sends this, a new connection starts over
      console.warn(`page ${this.id}: unusable message`, err);
      if (this.ws === ws) ws.close(CLOSE_BAD_MESSAGE, 'bad message');
      return;
    }
    if (this.ws === ws) {
      this.attempt = 0;
      this.setState('online');
    }
    await this.save();
    for (const m of out) this.send(m);
    this.mgr.changed(this);
  }

  async remoteError(code) {
    this.lastError = code;
    switch (code) {
      case 'forbidden':
      case 'too_large':
      case 'corrupt':
        // the client reset itself: save that, check the page is still ours
        // (forbidden) and reconnect for a full state
        await this.save();
        this.mgr.changed(this);
        if (code === 'too_large') this.mgr.notify(this, code);
        if (code === 'forbidden') this.mgr.recheck();
        break;
      case 'page_gone':
        await this.mgr.removePage(this.id, 'gone');
        break;
      case 'auth':
        this.mgr.sessionLost();
        break;
      default:
        // internal, protocol: the close follows, then a reconnect
        break;
    }
  }

  closed(ws, code) {
    if (this.ws !== ws) return;
    this.ws = null;
    this.helloSent = false;
    if (this.stopped) return;
    this.setState('offline');
    if (this.lastError === 'page_gone' || this.lastError === 'auth') return;
    if (!this.opened) {
      // a refused upgrade hides its status (401, 403, 404), so ask the api
      // and retry later
      this.mgr.recheck();
      this.retry();
      return;
    }
    if (code === 1000) {
      // grant change that kept the access: reconnect now and read it again
      this.mgr.recheck();
      this.attempt = 0;
      this.connect();
      return;
    }
    this.retry();
  }

  retry() {
    if (this.stopped || this.timer) return;
    const base = Math.min(MAX_DELAY, MIN_DELAY * 2 ** this.attempt);
    this.attempt = Math.min(this.attempt + 1, 6);
    const delay = base * (0.8 + 0.4 * Math.random());
    this.timer = setTimeout(() => {
      this.timer = null;
      this.connect();
    }, delay);
  }

  now() {
    clearTimeout(this.timer);
    this.timer = null;
    this.attempt = 0;
    this.connect();
  }

  disconnect() {
    clearTimeout(this.timer);
    this.timer = null;
    const ws = this.ws;
    this.ws = null;
    this.helloSent = false;
    if (ws) ws.close(1000);
    this.setState('offline');
  }

  stop() {
    this.disconnect();
    this.stopped = true;
    try {
      this.crdt.free(this.h);
    } catch {
      // already freed
    }
  }

  // like stop, but frees the client only after the message in progress is
  // saved, so the next holder of the lock reads it
  async halt() {
    this.disconnect();
    this.stopped = true;
    await this.queue;
    try {
      this.crdt.free(this.h);
    } catch {
      // already freed
    }
  }
}

export class Sync {
  // hooks: changed(ps | null), refresh(), sessionLost(), pageRemoved(id, reason), notify(ps, code)
  constructor(crdt, hooks) {
    this.crdt = crdt;
    this.hooks = hooks;
    this.user = null;
    this.replica = 0;
    this.pages = new Map();
    this.online = navigator.onLine !== false;
    this.checking = null;
    this.again = false;
  }

  async open(user, replica) {
    this.close();
    this.user = user;
    this.replica = replica || 0;
    const stored = await db.listPages(user.id);
    if (this.user !== user) return;
    for (const rec of stored) {
      let h;
      try {
        h = this.crdt.loadClient(rec.client);
      } catch (err) {
        // lost local record: a new client stays read-only until its first full update
        console.warn(`page ${rec.id}: stored client unusable`, err);
        if (!this.replica) continue;
        h = this.crdt.newClient(this.replica);
      }
      const ps = new PageSync(this, rec.id, h, rec);
      this.pages.set(rec.id, ps);
      ps.connect();
    }
    this.hooks.changed(null);
  }

  close() {
    for (const ps of this.pages.values()) ps.stop();
    this.pages.clear();
    this.user = null;
  }

  // gives the clients up for the worker; open loads them again
  async park() {
    const pages = [...this.pages.values()];
    this.pages.clear();
    this.user = null;
    await Promise.all(pages.map((ps) => ps.halt()));
  }

  setReplica(replica) {
    this.replica = replica;
  }

  get(id) {
    return this.pages.get(id);
  }

  list() {
    return [...this.pages.values()]
      .sort((a, b) => a.id - b.id)
      .map((ps) => ({ id: ps.id, title: ps.title, access: ps.access, state: ps.state, pending: safe(() => ps.pending(), 0), synced: safe(() => ps.synced(), false) }));
  }

  totalPending() {
    let n = 0;
    for (const ps of this.pages.values()) n += safe(() => ps.pending(), 0);
    return n;
  }

  async setPages(list) {
    const user = this.user;
    if (!user) return;
    const listed = new Set();
    for (const p of list) {
      listed.add(p.id);
      const ps = this.pages.get(p.id);
      if (ps) {
        if (ps.title !== p.title || ps.access !== p.access) {
          ps.title = p.title;
          ps.access = p.access;
          ps.enqueue(() => ps.save());
          this.changed(ps);
        }
        continue;
      }
      if (!this.replica) continue;
      const fresh = new PageSync(this, p.id, this.crdt.newClient(this.replica), p);
      this.pages.set(p.id, fresh);
      fresh.enqueue(() => fresh.save());
      fresh.connect();
    }
    for (const id of [...this.pages.keys()]) {
      if (!listed.has(id) && this.user === user) await this.removePage(id, 'revoked');
    }
    this.hooks.changed(null);
  }

  async removePage(id, reason) {
    const ps = this.pages.get(id);
    if (!ps || !this.user) return;
    const userId = this.user.id;
    this.pages.delete(id);
    ps.stop();
    await db.deletePage(userId, id);
    this.hooks.pageRemoved(id, reason);
  }

  // many pages fail together, so calls during a check share it and run
  // one more check after it, which sees every change made meanwhile
  recheck() {
    if (this.checking) {
      this.again = true;
      return this.checking;
    }
    this.checking = (async () => {
      do {
        this.again = false;
        await this.hooks.refresh();
      } while (this.again);
    })().finally(() => {
      this.checking = null;
    });
    return this.checking;
  }

  setOnline(on) {
    this.online = on;
    for (const ps of this.pages.values()) {
      if (on) ps.now();
      else ps.disconnect();
    }
    if (on) this.recheck();
    this.hooks.changed(null);
  }

  wake() {
    if (navigator.onLine === false) return;
    this.online = true;
    for (const ps of this.pages.values()) {
      if (!ps.ws) ps.now();
    }
    this.recheck();
  }

  sessionLost() { this.hooks.sessionLost(); }
  notify(ps, code) { this.hooks.notify(ps, code); }
  changed(ps) { this.hooks.changed(ps); }
}

function safe(f, fallback) {
  try {
    return f();
  } catch {
    return fallback;
  }
}
