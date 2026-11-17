// db.js is the IndexedDB database crdtlist of tech.md §22.10:
//   devices: user id → replica (kept at logout: the replica belongs to the
//            browser profile);
//   pages:   "<user id>/<page id>" → {client, title, access, pending};
//   meta:    "user" → {id, login, admin} of the logged-in user, for an
//            offline start.

const NAME = 'crdtlist';
const VERSION = 1;

let opened = null;

function open() {
  if (!opened) {
    opened = new Promise((resolve, reject) => {
      const req = indexedDB.open(NAME, VERSION);
      req.onupgradeneeded = () => {
        const db = req.result;
        for (const store of ['devices', 'pages', 'meta']) {
          if (!db.objectStoreNames.contains(store)) db.createObjectStore(store);
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
      req.onblocked = () => reject(new Error('IndexedDB upgrade blocked by another tab'));
    });
    opened.catch(() => {
      opened = null;
    });
  }
  return opened;
}

// run executes fn on the stores in one transaction and resolves with its
// result when the transaction has committed. Writes ask for strict
// durability: an acknowledged push must survive a crash (§22.10).
async function run(stores, mode, fn) {
  const db = await open();
  return new Promise((resolve, reject) => {
    const tx = mode === 'readwrite'
      ? db.transaction(stores, mode, { durability: 'strict' })
      : db.transaction(stores, mode);
    let result;
    tx.oncomplete = () => resolve(result);
    tx.onerror = () => reject(tx.error);
    tx.onabort = () => reject(tx.error ?? new Error('IndexedDB transaction aborted'));
    const req = fn(tx);
    if (req) req.onsuccess = () => { result = req.result; };
  });
}

const pageKey = (userId, pageId) => `${userId}/${pageId}`;

// userRange holds every key "<userId>/<page id>"; page ids are decimal.
const userRange = (userId) => IDBKeyRange.bound(`${userId}/`, `${userId}/￿`);

export const db = {
  getDevice: (userId) => run(['devices'], 'readonly', (tx) => tx.objectStore('devices').get(userId)),
  putDevice: (userId, replica) => run(['devices'], 'readwrite', (tx) => tx.objectStore('devices').put(replica, userId)),

  getUser: () => run(['meta'], 'readonly', (tx) => tx.objectStore('meta').get('user')),
  putUser: (user) => run(['meta'], 'readwrite', (tx) => tx.objectStore('meta').put(user, 'user')),
  deleteUser: () => run(['meta'], 'readwrite', (tx) => tx.objectStore('meta').delete('user')),

  putPage: (userId, pageId, rec) => run(['pages'], 'readwrite', (tx) => tx.objectStore('pages').put(rec, pageKey(userId, pageId))),
  deletePage: (userId, pageId) => run(['pages'], 'readwrite', (tx) => tx.objectStore('pages').delete(pageKey(userId, pageId))),
  deleteUserPages: (userId) => run(['pages'], 'readwrite', (tx) => tx.objectStore('pages').delete(userRange(userId))),

  /** listPages returns [{id, client, title, access, pending}] of a user. */
  async listPages(userId) {
    const out = [];
    await run(['pages'], 'readonly', (tx) => {
      const req = tx.objectStore('pages').openCursor(userRange(userId));
      req.onsuccess = () => {
        const cur = req.result;
        if (!cur) return;
        const id = Number(String(cur.key).slice(String(userId).length + 1));
        if (Number.isSafeInteger(id) && id > 0) out.push({ id, ...cur.value });
        cur.continue();
      };
      return null;
    });
    out.sort((a, b) => a.id - b.id);
    return out;
  },
};
