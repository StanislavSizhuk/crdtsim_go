// sync.js keeps the pages of the logged-in user in sync (tech.md §22.9,
// §22.10): one hub client and one WebSocket per listed page. The messages
// of a page are handled one at a time, and the client is saved to
// IndexedDB before anything is sent, so a push the server acknowledges is
// always stored.

import { db } from './db.js';

// Reconnect backoff of §22.10: from 1 s, doubling up to 30 s, ±20% jitter.
const MIN_DELAY = 1000;
const MAX_DELAY = 30000;

// A client may close only with 1000 or 3000–4999; 4000 says "a message I
// could not use", after which the next connection starts over.
const CLOSE_BAD_MESSAGE = 4000;

/** PageSync is one page: its client handle, connection and queue. */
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
    this.opened = false; // the current socket has opened
    this.helloSent = false;
    this.lastError = ''; // code of the last server Error on this socket
    this.queue = Promise.resolve();
  }

  get crdt() { return this.mgr.crdt; }

  view() { return this.crdt.view(this.h); }
  pending() { return this.crdt.pending(this.h); }
  synced() { return this.crdt.synced(this.h); }

  /** canEdit: edit access and a first full Update since the client began (§22.10 v30). */
  canEdit() { return this.access === 'edit' && this.synced(); }

  // enqueue runs task after every earlier task of the page; the returned
  // promise carries its result or error, and the queue goes on either way.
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

  /**
   * edit runs a local edit: mutate(crdt, handle) returns the encoded push,
   * which is saved, then sent if connected; otherwise it waits in Pending
   * for the next connection. Errors of mutate reach the caller.
   */
  edit(mutate) {
    return this.enqueue(async () => {
      const push = mutate(this.crdt, this.h);
      this.mgr.changed(this);
      await this.save();
      this.send(push);
      this.mgr.changed(this);
    });
  }

  send(bytes) {
    const ws = this.ws;
    if (ws && this.helloSent && ws.readyState === WebSocket.OPEN) ws.send(bytes);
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
        // Hello, then every pending push (§22.9): the server ignores a
        // push it already has.
        for (const m of this.crdt.connect(this.h)) ws.send(m);
        this.helloSent = true;
      });
    };
    ws.onmessage = (ev) => {
      if (!(ev.data instanceof ArrayBuffer)) return; // the server sends binary frames only
      const bytes = new Uint8Array(ev.data);
      this.enqueue(() => this.receive(ws, bytes));
    };
    // The close is queued behind the messages that came before it, so an
    // Error message is handled before the close that follows it.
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
      // No honest server sends this; a new connection starts over.
      console.warn(`page ${this.id}: unusable message`, err);
      if (this.ws === ws) ws.close(CLOSE_BAD_MESSAGE, 'bad message');
      return;
    }
    if (this.ws === ws) {
      this.attempt = 0; // the connection works
      this.setState('online');
    }
    await this.save();
    for (const m of out) this.send(m);
    this.mgr.changed(this);
  }

  // remoteError handles the Error message that precedes a close (§22.9).
  async remoteError(code) {
    this.lastError = code;
    switch (code) {
      case 'forbidden':
      case 'too_large':
      case 'corrupt':
        // The client has reset itself: store that, then learn whether the
        // page is still ours (forbidden) and reconnect for a full state.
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
        // internal, protocol: the close follows, then a reconnect.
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
      // A refused upgrade hides its status (401, 403, 404): ask the API
      // (§22.10 v30), then try again later.
      this.mgr.recheck();
      this.retry();
      return;
    }
    if (code === 1000) {
      // A grant change that kept the access: reconnect now, read it again.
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

  /** now cancels a waiting retry and connects at once. */
  now() {
    clearTimeout(this.timer);
    this.timer = null;
    this.attempt = 0;
    this.connect();
  }

  /** disconnect closes the socket but keeps the page; connect reopens it. */
  disconnect() {
    clearTimeout(this.timer);
    this.timer = null;
    const ws = this.ws;
    this.ws = null;
    this.helloSent = false;
    if (ws) ws.close(1000);
    this.setState('offline');
  }

  /** stop ends the page for good and frees its client. */
  stop() {
    this.disconnect();
    this.stopped = true;
    try {
      this.crdt.free(this.h);
    } catch {
      // already freed
    }
  }
}

/** Sync holds the PageSync of every page the user may see. */
export class Sync {
  /**
   * hooks: changed(ps | null), refresh(), sessionLost(), pageRemoved(id,
   * reason), notify(ps, code).
   */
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

  /** open loads the stored pages of user and connects them. */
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
        // A lost local record: a new client stays read-only until its
        // first full Update (§22.10 v30).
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

  /** close stops every page and keeps the stored data. */
  close() {
    for (const ps of this.pages.values()) ps.stop();
    this.pages.clear();
    this.user = null;
  }

  setReplica(replica) {
    this.replica = replica;
  }

  get(id) {
    return this.pages.get(id);
  }

  /** list describes the pages for the screens, by ascending id. */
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

  /**
   * setPages applies a GET /api/pages list: new pages get a client and a
   * connection, changed titles and access are stored, pages no longer
   * listed are deleted locally (§22.10 v30).
   */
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

  /** removePage forgets a page and deletes its local data. */
  async removePage(id, reason) {
    const ps = this.pages.get(id);
    if (!ps || !this.user) return;
    const userId = this.user.id;
    this.pages.delete(id);
    ps.stop();
    await db.deletePage(userId, id);
    this.hooks.pageRemoved(id, reason);
  }

  /**
   * recheck asks the API about the session and the pages. Many pages fail
   * together, so calls during a check share it and run one more check after
   * it, which sees every change made meanwhile.
   */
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

  /** wake reconnects at once after the app returns to the foreground. */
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
