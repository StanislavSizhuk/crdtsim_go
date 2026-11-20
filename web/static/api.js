export class ApiError extends Error {
  constructor(status, code) {
    super(`HTTP ${status} ${code}`);
    this.status = status;
    this.code = code;
  }
}

export class NetworkError extends Error {
  constructor(cause) {
    super('network error');
    this.cause = cause;
  }
}

async function request(method, path, body) {
  const init = {
    method,
    // caddy sends Referrer-Policy: no-referrer, and a browser that applied it
    // here would send Origin: null, which the server refuses
    credentials: 'same-origin',
    referrerPolicy: 'same-origin',
    cache: 'no-store',
    headers: {},
  };
  if (method !== 'GET') {
    init.headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(body ?? {});
  }
  let resp;
  try {
    resp = await fetch(path, init);
  } catch (err) {
    throw new NetworkError(err);
  }
  if (resp.ok) {
    if (resp.status === 204) return null;
    try {
      return await resp.json();
    } catch (err) {
      throw new NetworkError(err);
    }
  }
  let code = '';
  try {
    code = (await resp.json()).error ?? '';
  } catch {
    // a proxy error page is not json, the status is enough
  }
  if (resp.status >= 502 && resp.status <= 504) throw new NetworkError(new ApiError(resp.status, code));
  throw new ApiError(resp.status, code);
}

const enc = encodeURIComponent;

export const api = {
  login: (login, password) => request('POST', '/api/login', { login, password }),
  logout: () => request('POST', '/api/logout'),
  me: () => request('GET', '/api/me'),
  changePassword: (oldPw, newPw) => request('POST', '/api/me/password', { old: oldPw, new: newPw }),
  createDevice: () => request('POST', '/api/devices'),
  pages: () => request('GET', '/api/pages'),
  createPage: (title) => request('POST', '/api/pages', { title }),
  renamePage: (id, title) => request('PATCH', `/api/pages/${enc(id)}`, { title }),
  deletePage: (id) => request('DELETE', `/api/pages/${enc(id)}`),
  grants: (id) => request('GET', `/api/pages/${enc(id)}/grants`),
  setGrant: (id, userId, access) => request('PUT', `/api/pages/${enc(id)}/grants/${enc(userId)}`, { access }),
  deleteGrant: (id, userId) => request('DELETE', `/api/pages/${enc(id)}/grants/${enc(userId)}`),
  users: () => request('GET', '/api/users'),
  createUser: (login, password, admin) => request('POST', '/api/users', { login, password, admin }),
  updateUser: (id, patch) => request('PATCH', `/api/users/${enc(id)}`, patch),
  deleteUser: (id) => request('DELETE', `/api/users/${enc(id)}`),
};
