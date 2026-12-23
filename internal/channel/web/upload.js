// C3's upload engine, for the upload page (upload.html) and the board shell (board.js): sends files in pieces, carries on
// after a lost connection or a sign-out, and remembers what a page that is gone left unfinished.
// A file is the page's own object: {source: a File, path}. The engine adds id, state, reason, offset (what C3 has) and
// inFlight, and says so through onState (a new state) and onProgress (more bytes out).
window.c3Uploader = ({ onState, onProgress, onSignIn }) => {
  const MIB = 1 << 20;
  const AT_ONCE = 2;
  const STALL_MS = 15000; // without progress: ask what C3 has and go on from there
  const SPEED_WINDOW_MS = 6000;
  const REASONS = {
    expired: 'this link has expired. Ask the session for a new one.',
    not_found: 'C3 no longer has the start of it. Choose the file again.',
    no_space: 'the computer C3 runs on is out of space.',
    store_full: 'C3 holds as much as it may. Ask the session to fetch what is waiting there.',
    too_big_in_all: 'this is more than C3 takes at once. Choose fewer files.',
    too_many_files: 'that is too many files at once. Choose fewer, or zip them first.',
    unreadable: 'this device can’t read the file. Choose it again.',
  };
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const newId = () => [...crypto.getRandomValues(new Uint8Array(16))].map((byte) => byte.toString(16).padStart(2, '0')).join('');

  const queue = []; // registered files no worker has yet
  let workers = 0;
  let pieceLimit = 4 * MIB; // halved for good when a proxy says 413
  let pieceSize = MIB; // a few seconds' worth: a proxy that buffers loses all of a cut piece, and a silent one shows sooner
  let maxFileBytes = 0;

  // A refusal is C3's own word that trying again won't help; anything else is a connection to try again.
  class Refusal extends Error { constructor(code) { super(code); this.code = code; } }
  class SignedOut extends Error {}

  function checkAnswer(status, code, isRedirect) {
    if (isRedirect || status === 401 || status === 403) throw new SignedOut();
    if (code && ![408, 500, 503].includes(status)) throw new Refusal(code);
    throw new Error(`status ${status}`);
  }

  // Redirects are the front's sign-in, so they are seen, not followed.
  // headers are a board act's, whose refusal is in its body alone.
  async function ask(method, url, body, failures = 0, headers = null) {
    const abort = new AbortController();
    const timer = setTimeout(() => abort.abort(), (body || headers ? 15000 : 4000) * Math.min(4, Math.max(1, failures)));
    try {
      const response = await fetch(url, { method, redirect: 'manual', cache: 'no-store', signal: abort.signal,
        ...(headers && { headers }), ...(body && { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }) });
      const code = response.headers.get('Upload-Error') || (response.status === 413 && 'too_many_files') // a proxy's limit on the list
        || (headers && !response.ok && (await response.json().catch(() => ({}))).error);
      if (!response.ok) checkAnswer(response.status, code, response.type === 'opaqueredirect');
      return body || headers ? await response.json() : response;
    } finally { clearTimeout(timer); }
  }

  // Everything that waits to try again, and every piece under way: a network that comes back wakes them at once.
  const waiting = new Set();
  const pieces = new Set();
  function wake(isNetworkNew) {
    for (const resume of [...waiting]) resume();
    for (const piece of [...pieces]) if (isNetworkNew || Date.now() - piece.progressAt > 3000) piece.abort();
  }
  addEventListener('online', () => wake(true));
  let networkType = navigator.connection?.type;
  navigator.connection?.addEventListener?.('change', () => { // also fires when only the estimated speed moves
    const isNetworkNew = navigator.connection.type !== networkType;
    networkType = navigator.connection.type;
    wake(isNetworkNew);
  });
  document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible') { wake(false); holdScreen(); } });

  function untilWoken(ms) {
    return new Promise((resolve) => {
      const timer = setTimeout(done, ms);
      function done() { clearTimeout(timer); waiting.delete(done); resolve(); }
      waiting.add(done);
    });
  }

  // Runs work until it succeeds or C3 refuses, starting 1 to 15 s apart: after a change of network the browser may
  // first try connections that are dead already.
  async function persist(work, onLost = () => {}) {
    for (let failures = 0; ; failures++) {
      const startedAt = Date.now();
      try {
        const result = await work(failures);
        onSignIn(false);
        return result;
      } catch (error) {
        if (error instanceof Refusal) throw error;
        const isSignedOut = error instanceof SignedOut;
        if (isSignedOut) onSignIn(true);
        onLost(isSignedOut);
        const apart = isSignedOut ? 15000 : Math.min(15000, 1000 * 2 ** failures);
        await untilWoken(Math.max(250, apart - (Date.now() - startedAt)));
      }
    }
  }

  // ---- one file ----

  const stops = (file) => ['received', 'failed', 'removed'].includes(file.state);

  function setState(file, state, reason = '') {
    if (file.state === 'removed') return;
    Object.assign(file, { state, reason });
    if (stops(file)) file.inFlight = 0;
    onState(file);
  }

  const askOffset = async (file, failures) => Number((await ask('HEAD', file.url, null, failures)).headers.get('Upload-Offset'));

  const smaller = () => Math.min(pieceLimit, Math.max(MIB / 4, pieceSize / 2));

  // Sends one piece and resolves with C3's new offset. XMLHttpRequest, because fetch can't tell how much is out.
  async function sendPiece(file) {
    let piece;
    try { piece = await file.source.slice(file.offset, file.offset + pieceSize).arrayBuffer(); } catch { throw new Refusal('unreadable'); }
    if (stops(file)) throw new Error('stopped');
    const request = new XMLHttpRequest();
    let timer;
    const underWay = { progressAt: Date.now(), abort: () => request.abort() };
    const watch = () => { clearTimeout(timer); underWay.progressAt = Date.now(); timer = setTimeout(() => request.abort(), STALL_MS); };
    const startedAt = Date.now();
    pieces.add(underWay);
    file.abort = underWay.abort;
    try {
      return await new Promise((resolve, reject) => {
        request.open('PATCH', file.url);
        request.setRequestHeader('Upload-Offset', file.offset);
        request.setRequestHeader('Content-Type', 'application/offset+octet-stream');
        request.upload.onprogress = (event) => {
          watch();
          file.inFlight = event.loaded;
          if (file.state !== 'sending') setState(file, 'sending'); else onProgress(file);
        };
        request.onload = () => {
          const offset = request.getResponseHeader('Upload-Offset');
          if (offset !== null && (request.status === 204 || request.status === 409)) {
            const took = Date.now() - startedAt;
            pieceSize = took > 5000 ? smaller() : took < 2500 ? Math.min(pieceLimit, pieceSize * 2) : pieceSize;
            return resolve(Number(offset));
          }
          if (request.status === 413) pieceLimit = pieceSize = Math.max(MIB / 16, piece.byteLength / 2);
          try { checkAnswer(request.status, request.status !== 413 && request.getResponseHeader('Upload-Error')); } catch (error) { reject(error); }
        };
        request.onerror = request.onabort = () => reject(new Error('cut'));
        watch();
        request.send(piece);
      });
    } finally {
      clearTimeout(timer);
      pieces.delete(underWay);
      file.inFlight = 0;
    }
  }

  async function sendFile(file) {
    let isOffsetKnown = true; // from registering
    try {
      while (!stops(file)) {
        await persist(async (failures) => {
          if (stops(file)) return;
          if (!isOffsetKnown) {
            const before = file.offset;
            file.offset = await askOffset(file, failures);
            isOffsetKnown = true;
            pieceSize = smaller();
            if (file.offset > before) return; // it moves: no waiting longer each time
          }
          if (file.offset < file.source.size) {
            isOffsetKnown = false;
            file.offset = await sendPiece(file);
            isOffsetKnown = true;
          }
        }, (isSignedOut) => { if (!stops(file)) setState(file, isSignedOut ? 'paused' : 'lost'); });
        if (!stops(file)) setState(file, file.offset < file.source.size ? 'sending' : 'received');
      }
    } catch (error) {
      setState(file, 'failed', error.code);
    }
  }

  function startWorkers() {
    while (workers < AT_ONCE && queue.length) {
      workers++;
      (async () => {
        for (let file; (file = queue.shift());) if (!stops(file)) await sendFile(file);
        workers--;
        startWorkers();
      })();
    }
    holdScreen();
  }

  // Takes a file out of the upload; its letGo settles once C3 has dropped what it had of it. isKept: C3 keeps that, for the
  // same file sent again has the same id. Forgets first, so what the new state ends can wait for letGo.
  function remove(file, isKept = file.state === 'failed') {
    if (file.id && !isKept) forget(file);
    setState(file, 'removed');
    file.abort?.();
  }
  function forget(file) { file.letGo = persist(() => ask('DELETE', file.url)).catch(() => {}); }

  // The same file picked again after a reload is known by its path, size and this hash of its ends. Not by its time:
  // phones give a new one with every pick. Without a secure page there is no hash, and so no resuming after a reload.
  async function fingerprint(source) {
    if (!crypto.subtle) return newId() + newId();
    const end = 64 * 1024;
    const ends = await new Blob([source.slice(0, end), source.slice(Math.max(end, source.size - end))]).arrayBuffer();
    return [...new Uint8Array(await crypto.subtle.digest('SHA-256', ends))].map((byte) => byte.toString(16).padStart(2, '0')).join('');
  }

  // Registers fingerprinted files under one selection of the link and sends what C3 doesn't have of them. renew gives the
  // selection another id when C3 has closed it. Resolves once every file is registered or refused.
  async function register(link, selection, files, renew) {
    let answer;
    try {
      answer = await persist(async (failures) => {
        try {
          return await ask('POST', `${link}/files`, { selection: selection.id,
            files: files.map(({ path, source, fingerprint }) => ({ path, size: source.size, fingerprint })) }, failures);
        } catch (error) {
          if (error.code !== 'closed' || !renew) throw error;
          await renew(selection);
          throw new Error('again');
        }
      }, (isSignedOut) => files.forEach((file) => setState(file, isSignedOut ? 'paused' : 'lost')));
    } catch (error) {
      files.forEach((file) => setState(file, 'failed', error.code));
      return;
    }
    maxFileBytes = answer.max_file_bytes;
    files.forEach((file, index) => {
      const ticket = answer.files[index];
      Object.assign(file, { id: ticket.id, offset: ticket.offset, url: `${link}/files/${ticket.id}` });
      if (file.state === 'removed') { if (file.id) forget(file); return; }
      if (ticket.error) { setState(file, 'failed', ticket.error); return; }
      setState(file, 'waiting');
      queue.push(file);
    });
    startWorkers();
  }

  let screenLock;
  async function holdScreen() {
    if (!workers || screenLock || document.visibilityState !== 'visible' || !navigator.wakeLock) return;
    screenLock = true;
    try {
      const lock = await navigator.wakeLock.request('screen');
      lock.addEventListener('release', () => { screenLock = null; });
      while (workers && !lock.released) await sleep(1000);
      await lock.release();
    } catch {}
    screenLock = null;
  }

  // ---- what a page that is gone left unfinished ----

  // A page notes each selection under a key of its own and holds that key's lock while it lives: only it touches the note,
  // and a note whose page is gone goes to the next page that looks. Without locks (plain HTTP) notes stay in their tab.
  const KEPT_MS = 24 * 3600 * 1000; // as long as C3 keeps an unfinished file
  let store = null; // may be off
  try { store = navigator.locks ? localStorage : sessionStorage; } catch {}

  function own(key, signal) {
    return new Promise((resolve, reject) => {
      const hold = () => { resolve(); return new Promise(() => {}); };
      if (navigator.locks) navigator.locks.request(key, { signal }, hold).catch(reject); else hold();
    });
  }

  function note(key, content) {
    try { if (content) store.setItem(key, JSON.stringify({ ...content, at: Date.now() })); else store.removeItem(key); } catch {}
  }

  // Calls adopt(key, note) for each note under prefix that no live page has, which is this page's from then on.
  async function leftBehind(prefix, adopt) {
    let keys = [];
    try {
      keys = Object.keys(store).filter((key) => key.startsWith('c3-upload:'));
      const isOld = (key) => !(Date.now() - JSON.parse(store.getItem(key)).at < KEPT_MS);
      keys.filter(isOld).forEach((key) => store.removeItem(key));
    } catch {}
    await Promise.all(keys.filter((key) => key.startsWith(prefix) && store.getItem(key)).map(async (key) => {
      let left;
      try {
        await own(key, AbortSignal.timeout(2000)); // after a reload the page before may let go a moment later
        left = JSON.parse(store.getItem(key));
      } catch { return; }
      if (left) adopt(key, left); // or its page finished it just now
    }));
  }

  // ---- in words ----

  const sentOf = (file) => (file.state === 'received' ? file.source.size : Math.min(file.source.size, file.offset + file.inFlight));

  function size(bytes) {
    const units = ['B', 'KB', 'MB', 'GB'];
    let unit = 0;
    for (; bytes >= 1000 && unit < 3; unit++) bytes /= 1000;
    return `${bytes.toFixed(unit < 2 || bytes >= 100 ? 0 : unit === 3 && bytes < 10 ? 2 : 1)} ${units[unit]}`;
  }

  function duration(seconds) {
    if (seconds < 60) return `${Math.max(5, Math.ceil(seconds / 5) * 5)} s left`;
    if (seconds < 3600) return `${Math.ceil(seconds / 60)} min left`;
    return `${Math.floor(seconds / 3600)} h ${Math.round(seconds % 3600 / 60)} min left`;
  }

  function reasonText(code) {
    if (code === 'file_too_big') return `it is over the limit of ${size(maxFileBytes)} a file.`;
    return REASONS[code] || 'C3 refused it.';
  }

  // Bytes a second over the last few seconds, told of each new count; null while it is too soon to say.
  function speedometer() {
    const samples = []; // [time, bytes out]
    return (sent) => {
      const now = Date.now();
      if (samples.length && (sent === null || sent < samples.at(-1)[1])) samples.length = 0; // stopped, a cut piece, or a file removed
      if (sent === null) return null;
      samples.push([now, sent]);
      while (now - samples[0][0] > SPEED_WINDOW_MS) samples.shift();
      const [then, before] = samples[0];
      return now - then < 700 ? null : 1000 * (sent - before) / (now - then);
    };
  }

  return { newId, ask, persist, stops, setState, remove, fingerprint, register, own, note, leftBehind, sentOf, size, duration, reasonText, speedometer };
};
