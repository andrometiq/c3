// C3's board SDK. C3 inlines this file as the first script of every board page. The page reaches C3 only
// through window.c3; the shell (the parent window) carries every call and event, and the page's frame has
// no network of its own.
(() => {
  "use strict";

  // In-memory Web Storage shim for opaque sandboxed iframes (no allow-same-origin) so
  // HTML apps using localStorage/sessionStorage work smoothly without throwing SecurityError.
  const makeMemoryStorage = () => {
    const store = new Map();
    const api = {
      get length() { return store.size; },
      key(index) { return [...store.keys()][Number(index)] ?? null; },
      getItem(key) { const k = String(key); return store.has(k) ? store.get(k) : null; },
      setItem(key, value) { store.set(String(key), String(value)); },
      removeItem(key) { store.delete(String(key)); },
      clear() { store.clear(); },
    };
    return new Proxy(api, {
      get(target, prop) {
        if (prop in target) return typeof target[prop] === "function" ? target[prop].bind(target) : target[prop];
        return typeof prop === "string" && store.has(prop) ? store.get(prop) : undefined;
      },
      set(target, prop, value) {
        if (typeof prop === "string" && !(prop in target)) { store.set(prop, String(value)); return true; }
        return false;
      },
      deleteProperty(target, prop) {
        if (typeof prop === "string" && !(prop in target)) { store.delete(prop); return true; }
        return false;
      },
      has(target, prop) { return prop in target || (typeof prop === "string" && store.has(prop)); },
      ownKeys() { return [...store.keys()]; },
      getOwnPropertyDescriptor(target, prop) {
        if (typeof prop === "string" && store.has(prop)) {
          return { enumerable: true, configurable: true, value: store.get(prop) };
        }
        return undefined;
      },
    });
  };
  for (const storageName of ["localStorage", "sessionStorage"]) {
    try {
      if (!window[storageName]) throw new Error("missing");
    } catch {
      try {
        Object.defineProperty(window, storageName, { value: makeMemoryStorage(), configurable: true });
      } catch { /* host prevented redefining */ }
    }
  }

  const SDK_SCRIPT = document.currentScript; // C3's own script, which a live page update never touches
  const KINDS = ["message", "edit", "reaction", "action", "update", "status", "voice", "speech", "chat", "reveal"];
  const CONTROLS = "a[href], button, input, select, textarea, label, summary, [contenteditable]";
  const QUOTE_RUNES = 2000;
  const VIEWS = {
    message: ({ id, reply_to, part, text, at }) => ({ id, reply_to, part, text, ts: at }),
    edit: ({ id, text, status }) => ({ id, text, status }),
    reaction: ({ ref, text, from }) => ({ ref, emoji: text, from }),
    action: ({ id, op, part, text, ref, from, segment, has_more, status, selection }) => ({ id, op, part, text, ref, from, segment, has_more, status, selection }),
  };
  const listeners = Object.fromEntries(KINDS.map((kind) => [kind, new Set()]));
  const calls = new Map();
  let nextCall = 1;
  let board = null; // ready's fields, kept current from the shell's events
  let markReady;
  const ready = new Promise((resolve) => { markReady = resolve; });

  const toShell = (message) => parent.postMessage(message, "*");
  function request(op, fields) {
    return new Promise((resolve, reject) => {
      const call = nextCall++;
      calls.set(call, { resolve, reject });
      toShell({ op, call, ...fields });
    });
  }
  const act = (fields) => request("act", {
    body: Object.fromEntries(Object.entries(fields).filter(([, value]) => value !== undefined)),
  });
  const comment = (part, text, { quote } = {}) => act({ op: "comment", part, text, quote });
  const approve = (ref, { part, note } = {}) => act({ op: "approve", ref, part, note });
  // c3.speak(id): C3's shell reads your message id aloud (the frame has no network), in place of whatever it was reading;
  // c3.speak(null) stops. c3.on("speech") follows it: {id, state: "loading" | "playing" | "ended" | "failed", error}.
  const speak = (id) => request("speak", { value: id ?? null });

  // c3.chat(part, {title, ask, choices, quote}): C3's shell opens its chat sheet on part (or refreshes it, when that
  // part's chat is open): the thread, the composer and C3's mic are C3's. title names the part; ask is one line for the
  // top (your question, or what is decided); choices are up to 3 quick answers the owner taps (each a tap act); quote is
  // page text the page chooses (c3.threads gives what the owner selected in the part), sent with the owner's next comment
  // there and marked to the session as the page's. All are shown as text, and every button in the sheet takes a tap only
  // once the sheet has sat still for half a second after it opened or changed. c3.chat(null) shuts it. c3.on("chat")
  // follows it: {part}, or {part: null} once shut. C3 refuses "general" (invalid): the board-level chat is the owner's to open.
  // The owner's tap anywhere in the page that doesn't itself ask for a chat shuts it, as Escape does (a click the page
  // makes itself never does).
  let chatPart = null; // the part the sheet shows, from the shell's "chat" events
  let isChatAsked = false; // c3.chat was called while the current click was dispatched
  const chat = (part, { title, ask, choices, quote } = {}) => {
    isChatAsked = true;
    return request("chat", { value: part ?? null, title, ask, choices, quote });
  };
  const shutChat = () => { if (chatPart !== null) chat(null).catch(() => {}); }; // refused while the mic records: it stays
  addEventListener("click", () => { isChatAsked = false; }, true);
  addEventListener("click", (event) => { if (event.isTrusted && !isChatAsked) shutChat(); });
  addEventListener("keydown", (event) => { if (event.key === "Escape") shutChat(); });

  // c3.focus(part, {dock, hasText}): the part the owner is on, where the page's Send sits (an element C3 follows, or
  // {x, y, width, height} in frame CSS pixels) and whether its composer has text. While it is empty, C3 draws its mic
  // there; the page hides its Send (keeping its box) and shows it again once there is text. c3.focus(null) lets go.
  let composer = { part: null, dock: null, hasText: false };
  let toldComposer = ""; // the composer the shell has, so an unchanged one isn't sent again
  let isDockQueued = false;

  function focus(part, { dock = null, hasText = false } = {}) {
    composer = { part: part ?? null, dock: part == null ? null : dock, hasText: Boolean(hasText) };
    dockWatcher?.disconnect();
    if (composer.dock instanceof Element) dockWatcher?.observe(composer.dock);
    return tellComposer();
  }

  function tellComposer() {
    const { part, dock, hasText } = composer;
    const box = dock instanceof Element ? dock.getBoundingClientRect() : dock;
    const message = { value: part, dock: box && { x: box.x, y: box.y, width: box.width, height: box.height }, hasText };
    const key = JSON.stringify(message);
    if (key === toldComposer) return Promise.resolve();
    toldComposer = key;
    return request("focus", message).catch((error) => { toldComposer = ""; throw error; });
  }

  /** The followed Send moved or resized (layout, scroll, keyboard): the shell hears its new box once per frame. */
  function followDock() {
    if (isDockQueued || !(composer.dock instanceof Element)) return;
    isDockQueued = true;
    requestAnimationFrame(() => {
      isDockQueued = false;
      tellComposer().catch(reportError);
    });
  }
  const dockWatcher = typeof ResizeObserver === "function" ? new ResizeObserver(followDock) : null;
  addEventListener("resize", followDock);
  addEventListener("scroll", followDock, { capture: true, passive: true });

  function on(kind, handler) {
    if (!Object.hasOwn(listeners, kind)) throw new TypeError(`c3.on: unknown event "${kind}" (one of ${KINDS.join(", ")})`);
    listeners[kind].add(handler);
    return () => listeners[kind].delete(handler);
  }

  function emit(kind, event) {
    for (const handler of listeners[kind]) {
      try { handler(event); } catch (error) { reportError(error); }
    }
  }

  addEventListener("message", (event) => {
    const message = event.data;
    if (event.source !== parent || parent === window || !message || typeof message.c3 !== "string") return;
    if (message.c3 === "ready") {
      if (!board) start(message.ready);
    } else if (!board) {
      return;
    } else if (message.c3 === "result") {
      finish(message);
    } else if (message.c3 === "status") {
      Object.assign(board, message.status);
      draw();
      emit("status", { ...message.status });
    } else if (message.c3 === "entry" && Object.hasOwn(VIEWS, message.kind)) {
      board.log.push(message.entry);
      draw();
      emit(message.kind, VIEWS[message.kind](message.entry));
    } else if (message.c3 === "page") {
      applyPage(message);
    } else if (message.c3 === "voice") {
      emit("voice", { ...message.voice });
    } else if (message.c3 === "speech") {
      emit("speech", { ...message.speech });
    } else if (message.c3 === "chat") {
      chatPart = message.chat.part;
      emit("chat", { part: chatPart });
    } else if (message.c3 === "reveal") {
      reveal(message.reveal.part);
    } else if (message.c3 === "pencil") {
      const hits = pencilHits(message.pencil);
      toShell({ op: "pencil", key: message.pencil.key, value: hits });
      if (hits) setTimeout(() => { captureCrop(message.pencil); }, 0);
    } else if (message.c3 === "scroll") {
      const { x, y } = message.scroll;
      if (Number.isFinite(x) && Number.isFinite(y)) scrollBy({ left: x, top: y, behavior: "instant" });
    }
  });

  // The shell hears where the page is scrolled to (once a frame), so a shape the owner drew over the page moves with it.
  let isScrollQueued = false;
  addEventListener("scroll", () => {
    if (isScrollQueued || !board) return;
    isScrollQueued = true;
    requestAnimationFrame(() => {
      isScrollQueued = false;
      toShell({ op: "scroll", value: { x: scrollX, y: scrollY } });
    });
  }, { passive: true });

  function start(state) {
    board = { ...state, log: [...state.log], typing: false };
    markReady({ ...state, log: [...state.log], kept: state.kept === undefined ? undefined : JSON.parse(state.kept) });
    draw();
  }

  function finish({ call, error, value }) {
    const waiter = calls.get(call);
    if (!waiter) return;
    calls.delete(call);
    if (error) waiter.reject(new Error(error));
    else waiter.resolve(value);
  }

  // A new stored revision: the shell hands over the previous and the new text. Parts that changed are
  // swapped in place; a change outside parts is patched into the live page (morph); anything else asks the shell
  // to reload the frame, which is always right.
  function applyPage({ entry, previous, next }) {
    board.log.push(entry);
    board.rev = entry.rev;
    draw();
    if (previous === null) return toShell({ op: "reload" });
    let before, after, changes;
    try {
      const parser = new DOMParser();
      before = parser.parseFromString(previous, "text/html");
      after = parser.parseFromString(next, "text/html");
      changes = diff(before, after);
    } catch (error) {
      reportError(error);
      return toShell({ op: "reload" });
    }
    const isShown = changes ? updateParts(entry.rev, changes) : morphPage(before, after);
    if (!isShown) toShell({ op: "reload" });
  }

  function updateParts(rev, changes) {
    for (const { part, tag, html, data } of changes) {
      let isHandled = false;
      for (const handler of listeners.update) {
        try {
          isHandled = handler({ rev, part, html, data }) === true || isHandled;
        } catch (error) {
          reportError(error);
          return false;
        }
      }
      // A JSON part (any script part) is data the page's script draws: swapped as text it would leave the page stale,
      // so unless an update handler drew it, the frame reloads and the script draws it afresh.
      if (!isHandled && (tag === "script" || !swap(tag, part, html))) return false;
    }
    return true;
  }

  /** The element's markup with every part inside it emptied: what a change outside those parts shows in. */
  function skeleton(element, isInnerOnly) {
    const copy = element.cloneNode(true);
    for (const part of copy.querySelectorAll("[data-c3-part]")) part.replaceChildren();
    return isInnerOnly ? copy.innerHTML : copy.outerHTML;
  }

  /** The outermost changed parts between two parsed texts, or null when anything outside parts changed. */
  function diff(before, after) {
    if (skeleton(before.documentElement) !== skeleton(after.documentElement)) return null;
    return changedParts(before, after);
  }

  /** The outermost parts whose own content changed between two parsed texts, or null when an address is reused. */
  function changedParts(before, after) {
    const [oldParts, newParts] = [before, after].map((parsed) => [...parsed.querySelectorAll("[data-c3-part]")]);
    const address = (part) => part.getAttribute("data-c3-part");
    const twins = new Map(oldParts.map((part) => [address(part), part]));
    if (twins.size !== oldParts.length || new Set(newParts.map(address)).size !== newParts.length) return null; // a reused address
    // A part with no twin was added inside a part whose skeleton changed with it, so only that outer part is kept.
    const changed = newParts.filter((part) => !twins.has(address(part)) || skeleton(part, true) !== skeleton(twins.get(address(part)), true));
    return changed.filter((part) => !changed.some((other) => other !== part && other.contains(part))).map((part) => ({
      part: part.getAttribute("data-c3-part"), tag: part.localName, html: part.innerHTML,
      data: part.matches('script[type="application/json"]') ? JSON.parse(part.textContent) : null,
    }));
  }

  function swap(tag, part, html) {
    const live = document.querySelector(`${CSS.escape(tag)}[data-c3-part="${CSS.escape(part)}"]`);
    if (!live) return false;
    live.innerHTML = html;
    flash(live);
    return true;
  }

  // ---------- live update: a change outside parts patched into the live page ----------

  /** Thrown when a change can't be patched in place: a script changed, moved or came in new (it must run). */
  class NeedsReload extends Error {}
  const MORPH_FLASHES = 4;
  const isDataScript = (node) => node.localName === "script" && /^application\/(?:ld\+)?json$/i.test(node.getAttribute("type") ?? "");
  const isScript = (node) => node.nodeType === Node.ELEMENT_NODE && node.localName === "script" && !isDataScript(node);
  /** A node's children the morph works on: never C3's own script or style, nor blank text in head (where C3's inlined
   *  script makes the parser keep some that the stored text alone doesn't have). */
  const childrenOf = (node) => [...node.childNodes].filter((child) => child !== SDK_SCRIPT && child !== foldStyle
    && !(node.localName === "head" && child.nodeType === Node.TEXT_NODE && !child.nodeValue.trim()));
  const isSameKind = (a, b) => a.nodeType === b.nodeType && (a.nodeType !== Node.ELEMENT_NODE || a.localName === b.localName);

  /** Patches the live document from the previous stored text to the next, three ways: only what the agent changed
   *  between the two texts moves, so what the page's own scripts drew elsewhere stays, and so do the scroll, the open
   *  chat and the page's state. The changed elements flash. False when it can't (the shell then reloads the frame). */
  function morphPage(before, after) {
    const changed = new Set();
    try {
      // A part's change is the page's to draw (c3.on("update")) or a JSON part's script draws it at load: patching the
      // markup alone would leave such a page stale, so a mixed change touching one reloads. So does a changed
      // <template> (its content isn't in the node tree the patch walks).
      const parts = changedParts(before, after);
      if (!parts || parts.some((part) => part.data !== null) || parts.length && listeners.update.size) throw new NeedsReload();
      const templates = (parsed) => [...parsed.querySelectorAll("template")].map((template) => template.outerHTML).join("\n");
      if (templates(before) !== templates(after)) throw new NeedsReload();
      morphAttributes(document.documentElement, before.documentElement, after.documentElement, changed);
      for (const section of ["head", "body"]) {
        if (!document[section] || !before[section] || !after[section]) throw new NeedsReload();
        morphAttributes(document[section], before[section], after[section], changed);
        morphChildren(document[section], before[section], after[section], changed);
      }
    } catch (error) {
      if (!(error instanceof NeedsReload)) reportError(error);
      return false;
    }
    const outermost = [...changed].filter((element) => element.isConnected && element !== document.body && element !== document.documentElement
      && document.body.contains(element) && ![...changed].some((other) => other !== element && other.contains?.(element)));
    for (const element of outermost.slice(0, MORPH_FLASHES)) flash(element);
    return true;
  }

  function morphAttributes(live, before, after, changed) {
    const names = new Set([...before.getAttributeNames(), ...after.getAttributeNames()]);
    for (const name of names) {
      const value = after.getAttribute(name);
      if (before.getAttribute(name) === value) continue;
      if (value === null) live.removeAttribute(name);
      else live.setAttribute(name, value);
      changed.add(live);
    }
  }

  /** Walks the previous and the next children side by side, the live ones with the previous: one inserted or removed
   *  node is found as such, a node of the same kind is patched, and anything else replaced. Live children that no longer
   *  match the previous text (the page's script redrew them) take the next text's whole. */
  function morphChildren(live, before, after, changed) {
    const [liveKids, oldKids, newKids] = [childrenOf(live), childrenOf(before), childrenOf(after)];
    if (oldKids.length === newKids.length && oldKids.every((kid, index) => kid.isEqualNode(newKids[index]))) return;
    if (liveKids.length !== oldKids.length || liveKids.some((kid, index) => !isSameKind(kid, oldKids[index]))) {
      for (const kid of [...liveKids, ...oldKids, ...newKids]) if (isScript(kid)) throw new NeedsReload();
      liveKids.forEach((kid) => kid.remove());
      live.append(...newKids.map(imported));
      changed.add(live);
      return;
    }
    const tail = liveKids.at(-1)?.nextSibling ?? null; // appended nodes go before it, in order
    let [oldAt, newAt] = [0, 0];
    while (oldAt < oldKids.length || newAt < newKids.length) {
      const [old, fresh, current] = [oldKids[oldAt], newKids[newAt], liveKids[oldAt]];
      if (old && fresh && old.isEqualNode(fresh)) {
        oldAt++; newAt++;
      } else if (fresh && (!old || newKids[newAt + 1]?.isEqualNode(old))) { // fresh was inserted
        const node = imported(fresh);
        live.insertBefore(node, current ?? tail);
        markChanged(node, changed);
        newAt++;
      } else if (old && (!fresh || oldKids[oldAt + 1]?.isEqualNode(fresh))) { // old was removed
        if (isScript(current)) throw new NeedsReload();
        markChanged(current.parentNode, changed);
        current.remove();
        oldAt++;
      } else if (isSameKind(old, fresh)) {
        morphNode(current, old, fresh, changed);
        oldAt++; newAt++;
      } else {
        if (isScript(current)) throw new NeedsReload();
        const node = imported(fresh);
        current.replaceWith(node);
        markChanged(node, changed);
        oldAt++; newAt++;
      }
    }
  }

  function morphNode(live, before, after, changed) {
    if (live.nodeType !== Node.ELEMENT_NODE) {
      if (live.nodeValue !== after.nodeValue) {
        live.nodeValue = after.nodeValue;
        markChanged(live.parentNode, changed);
      }
      return;
    }
    if (isScript(after)) throw new NeedsReload(); // scripts differ: only a reload runs the new one
    morphAttributes(live, before, after, changed);
    if (isDataScript(after)) {
      if (live.textContent !== after.textContent) {
        live.textContent = after.textContent;
        changed.add(live);
      }
      return;
    }
    morphChildren(live, before, after, changed);
  }

  /** A node from a parsed text, made the live document's; one holding a script refuses (it must run: reload). */
  function imported(node) {
    if (isScript(node) || node.querySelector?.("script:not([type='application/json']):not([type='application/ld+json'])")) throw new NeedsReload();
    return document.importNode(node, true);
  }

  const markChanged = (node, changed) => {
    const element = node?.nodeType === Node.ELEMENT_NODE ? node : node?.parentElement;
    if (element) changed.add(element);
  };

  // ---------- the Magic Pencil: what lies under the owner's selection ----------

  // The shell draws the shape over the frame and asks what is under it; only this script can read the page. The
  // answer names the visible elements mostly inside the shape (the outermost of them, in page order), the innermost
  // element holding the whole shape, the words inside the shape, the viewport, scroll and document size, and the
  // location hash. All boxes are the frame's viewport CSS pixels, as the shape's points are. Nothing in the page
  // changes: the found elements only flash.
  const PENCIL = {
    elements: 12, textRunes: 160, wordsRunes: 500, headingRunes: 120, attrRunes: 120, maxAttrs: 6,
    selectorBytes: 300, coverage: 0.55, shapeOverlap: 0.25,
    gridMin: 4, gridMax: 10, gridStepPx: 24, selectorDepth: 12,
    strokeBufferPx: 12, cropPadPx: 24, cropMaxDim: 960, cropMaxBytes: 2 << 20,
    skip: new Set(["script", "style", "head", "meta", "link", "title", "template", "noscript", "br", "wbr"]),
    leafTags: new Set(["h1", "h2", "h3", "h4", "h5", "h6", "p", "a", "button", "img", "svg", "canvas",
      "input", "textarea", "select", "li", "td", "th", "label", "span", "code", "pre", "figure"]),
    allowAttrs: ["id", "role", "aria-label", "data-testid", "name", "type", "href", "src", "alt"],
  };
  const utf8Encoder = new TextEncoder();

  function clipRunes(raw, maxRunes) {
    const runes = [...String(raw ?? "").replace(/\s+/g, " ").trim()];
    return runes.length > maxRunes ? `${runes.slice(0, maxRunes - 1).join("")}…` : runes.join("");
  }

  /** Parent element across Shadow DOM boundaries. */
  function parentAcrossShadow(node) {
    if (!node) return null;
    if (node.parentElement) return node.parentElement;
    const root = node.getRootNode?.();
    return root && root.host instanceof Element ? root.host : null;
  }

  /** True when ancestor contains descendant, crossing shadow boundaries. */
  function containsAcrossShadow(ancestor, descendant) {
    for (let node = descendant; node; node = parentAcrossShadow(node)) {
      if (node === ancestor) return true;
    }
    return false;
  }

  /** All elements at (x, y) topmost-first, descending recursively into open Shadow DOMs. */
  function deepElementsFromPoint(x, y, root = document, visited = new Set()) {
    if (x < 0 || y < 0 || x >= innerWidth || y >= innerHeight || !root?.elementsFromPoint || visited.has(root)) return [];
    visited.add(root);
    const list = root.elementsFromPoint(x, y);
    const out = [];
    for (const el of list) {
      if (root !== document && el.getRootNode?.() !== root) continue;
      if (el.shadowRoot?.elementsFromPoint && !visited.has(el.shadowRoot)) {
        out.push(...deepElementsFromPoint(x, y, el.shadowRoot, visited));
      }
      out.push(el);
    }
    return out;
  }

  /** The topmost non-skipped element at (x, y) and its DOM ancestor chain (excluding occluded lower layers). */
  function visibleStackAt(x, y) {
    const stack = deepElementsFromPoint(x, y);
    const top = stack.find((el) => !PENCIL.skip.has(el.localName) && el !== document.documentElement && el !== document.body);
    if (!top) return [];
    const chain = [];
    for (let node = top; node && node !== document.body && node !== document.documentElement; node = parentAcrossShadow(node)) {
      if (!PENCIL.skip.has(node.localName)) chain.push(node);
    }
    return chain;
  }

  /** Element's bounding rect clipped to viewport and any ancestor overflow-clipping containers; null if fully clipped. */
  function visibleRectOf(element, caches) {
    if (caches.rects.has(element)) return caches.rects.get(element);
    const box = element.getBoundingClientRect();
    let left = Math.max(box.left, 0);
    let top = Math.max(box.top, 0);
    let right = Math.min(box.right, innerWidth);
    let bottom = Math.min(box.bottom, innerHeight);
    if (right - left < 1 || bottom - top < 1) {
      caches.rects.set(element, null);
      return null;
    }
    for (let anc = parentAcrossShadow(element); anc && anc !== document.documentElement; anc = parentAcrossShadow(anc)) {
      let clip = caches.clips.get(anc);
      if (clip === undefined) {
        const style = getComputedStyle(anc);
        const clipsX = style.overflowX === "hidden" || style.overflowX === "clip" || style.overflowX === "scroll" || style.overflowX === "auto";
        const clipsY = style.overflowY === "hidden" || style.overflowY === "clip" || style.overflowY === "scroll" || style.overflowY === "auto";
        if (clipsX || clipsY) {
          const ab = anc.getBoundingClientRect();
          clip = {
            left: clipsX ? ab.left : -Infinity, right: clipsX ? ab.right : Infinity,
            top: clipsY ? ab.top : -Infinity, bottom: clipsY ? ab.bottom : Infinity,
          };
        } else {
          clip = false;
        }
        caches.clips.set(anc, clip);
      }
      if (clip) {
        left = Math.max(left, clip.left);
        top = Math.max(top, clip.top);
        right = Math.min(right, clip.right);
        bottom = Math.min(bottom, clip.bottom);
        if (right - left < 1 || bottom - top < 1) {
          caches.rects.set(element, null);
          return null;
        }
      }
    }
    const fullArea = box.width * box.height;
    const visArea = (right - left) * (bottom - top);
    const result = {
      x: left, y: top, left, top, right, bottom, width: right - left, height: bottom - top,
      visFrac: fullArea > 0 ? Math.min(1, visArea / fullArea) : 1,
    };
    caches.rects.set(element, result);
    return result;
  }

  /** Ramer-Douglas-Peucker simplification for freeform polygons. */
  function simplifyPolygon(points, tolerance = 2, maxPoints = 60) {
    if (points.length <= 4) return points;
    const rdp = (pts, eps) => {
      if (pts.length <= 2) return pts;
      const [ax, ay] = pts[0], [bx, by] = pts[pts.length - 1];
      const dx = bx - ax, dy = by - ay, lenSq = dx * dx + dy * dy;
      let maxD = 0, idx = 0;
      for (let i = 1; i < pts.length - 1; i++) {
        const [px, py] = pts[i];
        const t = lenSq > 0 ? Math.max(0, Math.min(1, ((px - ax) * dx + (py - ay) * dy) / lenSq)) : 0;
        const d = Math.hypot(px - (ax + t * dx), py - (ay + t * dy));
        if (d > maxD) { maxD = d; idx = i; }
      }
      if (maxD > eps) {
        const left = rdp(pts.slice(0, idx + 1), eps);
        const right = rdp(pts.slice(idx), eps);
        return [...left.slice(0, -1), ...right];
      }
      return [pts[0], pts[pts.length - 1]];
    };
    let tol = tolerance;
    let out = rdp(points, tol);
    while (out.length > maxPoints && tol < 64) {
      tol *= 1.5;
      out = rdp(points, tol);
    }
    if (out.length > maxPoints) {
      const step = Math.ceil(out.length / maxPoints);
      out = out.filter((_, i) => i % step === 0);
    }
    return out.length >= 3 ? out : points.slice(0, 3);
  }

  /** True when a freeform stroke is thin (underline/slash) or open rather than a closed loop. */
  function isOpenStroke(kind, points, bounds) {
    if (kind !== "freeform") return false;
    if (Math.min(bounds.width, bounds.height) < 22) return true;
    let perimeter = 0;
    for (let i = 1; i < points.length; i++) {
      perimeter += Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]);
    }
    const gap = Math.hypot(points[points.length - 1][0] - points[0][0], points[points.length - 1][1] - points[0][1]);
    return perimeter > 0 && gap / perimeter > 0.45;
  }

  /** Shortest distance from (x, y) to the open polyline. */
  function distToPolyline(x, y, points) {
    let minSq = Infinity;
    for (let i = 1; i < points.length; i++) {
      const [ax, ay] = points[i - 1], [bx, by] = points[i];
      const dx = bx - ax, dy = by - ay, lenSq = dx * dx + dy * dy;
      const t = lenSq > 0 ? Math.max(0, Math.min(1, ((x - ax) * dx + (y - ay) * dy) / lenSq)) : 0;
      const dSq = (x - (ax + t * dx)) ** 2 + (y - (ay + t * dy)) ** 2;
      if (dSq < minSq) minSq = dSq;
    }
    return Math.sqrt(minSq);
  }

  /** Generates sample probe points inside the shape (grid for closed shapes, path points for open strokes). */
  function probePointsFor(kind, points, bounds, isInside, isStroke) {
    const probes = [];
    if (isStroke) {
      let acc = 0;
      probes.push(points[0]);
      for (let i = 1; i < points.length; i++) {
        acc += Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]);
        if (acc >= 12) {
          probes.push(points[i]);
          acc = 0;
        }
      }
      if (probes.at(-1) !== points.at(-1)) probes.push(points.at(-1));
      return probes.slice(0, 48);
    }
    const left = Math.max(bounds.x, 0), top = Math.max(bounds.y, 0);
    const right = Math.min(bounds.right, innerWidth), bottom = Math.min(bounds.bottom, innerHeight);
    if (right <= left || bottom <= top) return probes;
    const cols = 5, rows = 5;
    for (let r = 0; r < rows; r++) {
      for (let c = 0; c < cols; c++) {
        const px = left + (c + 0.5) * (right - left) / cols;
        const py = top + (r + 0.5) * (bottom - top) / rows;
        if (isInside(px, py)) probes.push([px, py]);
      }
    }
    if (!probes.length) {
      const cx = (left + right) / 2, cy = (top + bottom) / 2;
      probes.push([cx, cy]);
    }
    return probes;
  }

  function pencilHits({ kind, points }) {
    if (!Array.isArray(points) || points.length < 3) return null;
    const rawBounds = boxOf(points);
    const isStroke = isOpenStroke(kind, points, rawBounds);
    const pad = isStroke ? PENCIL.strokeBufferPx : 0;
    const bounds = {
      x: rawBounds.x - pad, y: rawBounds.y - pad,
      right: rawBounds.right + pad, bottom: rawBounds.bottom + pad,
      width: rawBounds.width + pad * 2, height: rawBounds.height + pad * 2,
    };
    const polygon = kind === "freeform" && !isStroke ? simplifyPolygon(points) : points;
    const isInside = kind === "rectangle"
      ? (x, y) => x >= bounds.x && x <= bounds.right && y >= bounds.y && y <= bounds.bottom
      : isStroke
        ? (x, y) => distToPolyline(x, y, points) <= PENCIL.strokeBufferPx
        : (x, y) => isInPolygon(x, y, polygon);

    const clipCache = { rects: new WeakMap(), clips: new WeakMap() };
    const probes = probePointsFor(kind, points, bounds, isInside, isStroke);
    const probeHits = new Map(); // element -> number of probe points whose topmost visible chain includes it
    const directHits = new Map(); // element -> number of probe points where it is the topmost element
    const probedCandidates = new Set();

    for (const [px, py] of probes) {
      const chain = visibleStackAt(px, py);
      if (!chain.length) continue;
      directHits.set(chain[0], (directHits.get(chain[0]) ?? 0) + 1);
      for (const el of chain) {
        probedCandidates.add(el);
        probeHits.set(el, (probeHits.get(el) ?? 0) + 1);
      }
    }

    const totalProbes = Math.max(probes.length, 1);
    const covered = new Map(); // element -> score (coverage or shapeOverlap)
    const byCoverage = new Set(); // elements accepted via elemCoverage >= PENCIL.coverage

    const checkOcclusion = (el, vRect) => {
      if (probeHits.has(el)) return false;
      // Verify at up to 3 points inside vRect that el is not occluded behind a modal/overlay.
      const cx = (vRect.left + vRect.right) / 2, cy = (vRect.top + vRect.bottom) / 2;
      const pts = [[cx, cy], [vRect.left + vRect.width * 0.25, cy], [vRect.left + vRect.width * 0.75, cy]];
      for (const [tx, ty] of pts) {
        if (!isInside(tx, ty)) continue;
        const chain = visibleStackAt(tx, ty);
        if (chain.includes(el)) return false;
      }
      // Also check center unconditionally if small element.
      return !visibleStackAt(cx, cy).includes(el);
    };

    const consider = (el) => {
      if (PENCIL.skip.has(el.localName) || el === document.body || el === document.documentElement) return;
      if (el.checkVisibility?.({ opacityProperty: true, visibilityProperty: true }) === false) return;
      const vRect = visibleRectOf(el, clipCache);
      if (!vRect || vRect.right < bounds.x || vRect.x > bounds.right || vRect.bottom < bounds.y || vRect.y > bounds.bottom) return;
      const cov = coverageOf(vRect, isInside) * vRect.visFrac;
      if (cov >= PENCIL.coverage) {
        if (!checkOcclusion(el, vRect)) {
          covered.set(el, cov);
          byCoverage.add(el);
        }
        return;
      }
      // Dual-metric: accept content/interactive/media leaf elements with >= 25% shape overlap (or stroke hits).
      const overlap = (probeHits.get(el) ?? 0) / totalProbes;
      if (overlap >= PENCIL.shapeOverlap && (PENCIL.leafTags.has(el.localName) || (isStroke && (directHits.get(el) ?? 0) > 0))) {
        covered.set(el, Math.max(cov, overlap));
      }
    };

    for (const el of probedCandidates) consider(el);
    for (const el of document.body?.querySelectorAll("*") ?? []) {
      if (!probedCandidates.has(el)) consider(el);
    }

    // Drop shapeOverlap-only wrappers that already have a stronger covered descendant (e.g. a large <p> around a tightly circled <button>).
    for (const el of [...covered.keys()]) {
      if (byCoverage.has(el)) continue;
      for (const other of covered.keys()) {
        if (other !== el && containsAcrossShadow(el, other)) {
          covered.delete(el);
          break;
        }
      }
    }

    let elements = [...covered.keys()]
      .filter((element) => !covered.has(parentAcrossShadow(element)))
      .map((element) => innermost(element, covered));
    // Sort in visual/document order (top-to-bottom, left-to-right for shadow DOM consistency).
    elements.sort((a, b) => {
      if (a.getRootNode() === b.getRootNode()) {
        const pos = a.compareDocumentPosition(b);
        if (pos & Node.DOCUMENT_POSITION_FOLLOWING) return -1;
        if (pos & Node.DOCUMENT_POSITION_PRECEDING) return 1;
      }
      const ba = a.getBoundingClientRect(), bb = b.getBoundingClientRect();
      return (ba.top - bb.top) || (ba.left - bb.left);
    });
    const container = containerOf(bounds, elements, probes);
    if (!elements.length && container && container !== document.body && container !== document.documentElement) elements = [container];
    for (const element of elements.slice(0, MORPH_FLASHES)) flash(element);
    const view = (element) => element && { ...describe(element), ...(covered.has(element) && { coverage: Math.round(covered.get(element) * 100) / 100 }) };
    const parts = new Set(elements.map((element) => partOf(element)?.getAttribute("data-c3-part") ?? null));
    return {
      part: parts.size === 1 && !parts.has(null) ? [...parts][0] : partOf(container)?.getAttribute("data-c3-part") ?? null,
      viewport: { width: innerWidth, height: innerHeight }, scroll: { x: scrollX, y: scrollY },
      document: { width: document.documentElement.scrollWidth, height: document.documentElement.scrollHeight },
      hash: location.hash.slice(0, 200),
      text: wordsIn(bounds, isInside, kind === "rectangle", clipCache),
      container: container && container !== document.body && container !== document.documentElement ? view(container) : null,
      elements: elements.slice(0, PENCIL.elements).map(view),
    };
  }

  /** The words the owner sees inside the shape, in page order: skips invisible, clipped, or occluded text nodes. */
  function wordsIn(bounds, isInside, isRect, clipCache) {
    const words = [];
    let runes = 0;
    const isOutside = (box) => box.right < bounds.x || box.x > bounds.right || box.bottom < bounds.y || box.y > bounds.bottom;
    const parentCache = new Map();
    const occCache = new Map();
    const isVisibleAt = (parent, x, y) => {
      const k = `${Math.round(x / 16)},${Math.round(y / 16)}`;
      let chain = occCache.get(k);
      if (!chain) {
        chain = visibleStackAt(x, y);
        occCache.set(k, chain);
      }
      if (chain.includes(parent)) return true;
      return visibleStackAt(x, y).includes(parent);
    };
    const walker = document.createTreeWalker(document.body ?? document.documentElement, NodeFilter.SHOW_TEXT, {
      acceptNode: (node) => (node.nodeValue.trim() && !PENCIL.skip.has(node.parentElement?.localName) ? NodeFilter.FILTER_ACCEPT : NodeFilter.FILTER_REJECT),
    });
    const range = document.createRange();
    for (let node = walker.nextNode(); node && runes < PENCIL.wordsRunes; node = walker.nextNode()) {
      const parent = node.parentElement;
      if (!parent) continue;
      let vRect = parentCache.get(parent);
      if (vRect === undefined) {
        if (parent.checkVisibility?.({ opacityProperty: true, visibilityProperty: true }) === false) {
          vRect = null;
        } else {
          const r = visibleRectOf(parent, clipCache);
          vRect = r && !isOutside(r) ? r : null;
        }
        parentCache.set(parent, vRect);
      }
      if (!vRect) continue;
      range.selectNodeContents(node);
      const nb = range.getBoundingClientRect();
      if (!nb.width || !nb.height || isOutside(nb)) continue;
      const clLeft = Math.max(nb.left, vRect.left), clTop = Math.max(nb.top, vRect.top);
      const clRight = Math.min(nb.right, vRect.right), clBottom = Math.min(nb.bottom, vRect.bottom);
      if (clRight <= clLeft || clBottom <= clTop) continue;
      // Fast-path: whole text node fully inside a rectangle selection.
      if (isRect && clLeft >= bounds.x && clRight <= bounds.right && clTop >= bounds.y && clBottom <= bounds.bottom) {
        if (!isVisibleAt(parent, (clLeft + clRight) / 2, (clTop + clBottom) / 2)) continue;
        for (const match of node.nodeValue.matchAll(/\S+/gu)) {
          words.push(match[0]);
          runes += [...match[0]].length + 1;
          if (runes >= PENCIL.wordsRunes) break;
        }
        continue;
      }
      for (const match of node.nodeValue.matchAll(/\S+/gu)) {
        range.setStart(node, match.index);
        range.setEnd(node, match.index + match[0].length);
        const box = range.getBoundingClientRect();
        if (!box.width || !box.height) continue;
        const cx = box.x + box.width / 2, cy = box.y + box.height / 2;
        if (cx < vRect.left || cx > vRect.right || cy < vRect.top || cy > vRect.bottom) continue;
        if (!isInside(cx, cy) || !isVisibleAt(parent, cx, cy)) continue;
        words.push(match[0]);
        runes += [...match[0]].length + 1;
        if (runes >= PENCIL.wordsRunes) break;
      }
    }
    const text = words.join(" ");
    return [...text].length > PENCIL.wordsRunes ? `${[...text].slice(0, PENCIL.wordsRunes - 1).join("")}…` : text;
  }

  /** A covered wrapper whose only covered child holds all its content stands for that child: a header around a title
   *  names the title. */
  function innermost(element, covered) {
    for (;;) {
      const childEls = element.children.length || !element.shadowRoot ? element.children : element.shadowRoot.children;
      const kids = [...childEls].filter((kid) => covered.has(kid));
      const hasOwnText = [...element.childNodes].some((node) => node.nodeType === Node.TEXT_NODE && node.nodeValue.trim());
      if (kids.length !== 1 || hasOwnText) return element;
      element = kids[0];
    }
  }

  function boxOf(points) {
    const xs = points.map(([x]) => x), ys = points.map(([, y]) => y);
    const [x, y, right, bottom] = [Math.min(...xs), Math.min(...ys), Math.max(...xs), Math.max(...ys)];
    return { x, y, right, bottom, width: right - x, height: bottom - y };
  }

  /** Non-zero winding number: whether (x, y) lies inside the polygon (resilient to small tail self-crossings). */
  function isInPolygon(x, y, polygon) {
    let winding = 0;
    for (let i = 0, n = polygon.length; i < n; i++) {
      const [x1, y1] = polygon[i], [x2, y2] = polygon[(i + 1) % n];
      if (y1 <= y) {
        if (y2 > y && (x2 - x1) * (y - y1) - (x - x1) * (y2 - y1) > 0) winding++;
      } else if (y2 <= y && (x2 - x1) * (y - y1) - (x - x1) * (y2 - y1) < 0) {
        winding--;
      }
    }
    return winding !== 0;
  }

  /** The share of an element's visible box inside the shape, from a grid of sample points that is finer on a larger box. */
  function coverageOf(box, isInside) {
    const [left, top] = [Math.max(box.x, 0), Math.max(box.y, 0)];
    const [right, bottom] = [Math.min(box.right, innerWidth), Math.min(box.bottom, innerHeight)];
    if (right <= left || bottom <= top) return 0;
    const grid = Math.min(Math.max(Math.ceil(Math.max(right - left, bottom - top) / PENCIL.gridStepPx), PENCIL.gridMin), PENCIL.gridMax);
    let inside = 0;
    for (let row = 0; row < grid; row++) {
      for (let column = 0; column < grid; column++) {
        const x = left + (column + 0.5) * (right - left) / grid, y = top + (row + 0.5) * (bottom - top) / grid;
        if (isInside(x, y)) inside++;
      }
    }
    return inside / grid ** 2;
  }

  /** Tightest common visible ancestor of elements (or multi-point probes inside bounds). */
  function commonAncestor(nodes) {
    if (!nodes.length) return null;
    const chains = nodes.map((node) => {
      const chain = [];
      for (let cur = node; cur && cur !== document.documentElement; cur = parentAcrossShadow(cur)) chain.push(cur);
      return chain;
    });
    const first = chains[0];
    for (const candidate of first) {
      if (chains.every((c) => c.includes(candidate))) return candidate;
    }
    return document.body;
  }

  function containerOf(bounds, elements, probes) {
    if (elements.length > 0) {
      let lca = elements.length === 1 ? parentAcrossShadow(elements[0]) : commonAncestor(elements);
      let enclosing = lca;
      while (enclosing && enclosing !== document.body && enclosing !== document.documentElement) {
        const box = enclosing.getBoundingClientRect();
        if (box.x <= bounds.x && box.y <= bounds.y && box.right >= bounds.right && box.bottom >= bounds.bottom) return enclosing;
        enclosing = parentAcrossShadow(enclosing);
      }
      return lca && lca !== document.body && lca !== document.documentElement ? lca : null;
    }
    const sampled = [];
    const pts = probes.length ? probes : [
      [bounds.x + bounds.width / 2, bounds.y + bounds.height / 2],
      [bounds.x + bounds.width * 0.25, bounds.y + bounds.height * 0.25],
      [bounds.x + bounds.width * 0.75, bounds.y + bounds.height * 0.75],
    ];
    for (const [px, py] of pts.slice(0, 9)) {
      const chain = visibleStackAt(px, py);
      if (chain.length) sampled.push(chain[0]);
    }
    if (!sampled.length) return null;
    let anc = commonAncestor(sampled);
    let enclosing = anc;
    while (enclosing && enclosing !== document.body && enclosing !== document.documentElement) {
      const box = enclosing.getBoundingClientRect();
      if (box.x <= bounds.x && box.y <= bounds.y && box.right >= bounds.right && box.bottom >= bounds.bottom) return enclosing;
      enclosing = parentAcrossShadow(enclosing);
    }
    return anc && anc !== document.body && anc !== document.documentElement ? anc : null;
  }

  /** Nearest preceding heading or landmark heading/aria-label for semantic context. */
  function headingOf(element) {
    const ownText = textOf(element);
    const headingSel = "h1, h2, h3, h4, h5, h6, [role='heading']";
    const landmarkSel = "section, article, main, aside, nav, dialog, form, fieldset, figure, [data-c3-part], [role]";
    for (let anc = element; anc && anc !== document.body && anc !== document.documentElement; anc = parentAcrossShadow(anc)) {
      // Check preceding sibling headings inside the same container.
      for (let sib = anc.previousElementSibling; sib; sib = sib.previousElementSibling) {
        const h = sib.matches(headingSel) ? sib : sib.querySelector?.(headingSel);
        const t = h && clipRunes(h.innerText || h.textContent, PENCIL.headingRunes);
        if (t && t !== ownText) return t;
      }
      if (anc !== element && anc.matches?.(landmarkSel)) {
        const h = anc.querySelector?.("legend, figcaption, h1, h2, h3, h4, h5, h6, [role='heading']");
        const t = h && !containsAcrossShadow(element, h) && clipRunes(h.innerText || h.textContent, PENCIL.headingRunes);
        if (t && t !== ownText) return t;
        const label = anc.getAttribute("aria-label");
        if (label) {
          const lt = clipRunes(label, PENCIL.headingRunes);
          if (lt && lt !== ownText) return lt;
        }
      }
    }
    return "";
  }

  /** Clean allowlisted attributes (up to 6) for semantic disambiguation. */
  function attrsOf(element) {
    const out = {};
    let count = 0;
    for (const key of PENCIL.allowAttrs) {
      if (count >= PENCIL.maxAttrs) break;
      let val = element.getAttribute(key);
      if (val === null) continue;
      val = val.trim();
      if (!val) continue;
      if (key === "href" || key === "src") {
        if (val.startsWith("data:")) {
          const semi = val.indexOf(";");
          const comma = val.indexOf(",");
          const end = semi > 0 && (comma < 0 || semi < comma) ? semi : comma;
          val = end > 0 ? val.slice(0, end) : "data:";
        } else {
          val = val.split("?")[0];
          if (val.length > PENCIL.attrRunes) {
            const parts = val.split("/").filter(Boolean);
            val = parts.length ? `…/${parts.slice(-2).join("/")}` : val;
          }
        }
      }
      const clean = clipRunes(val, PENCIL.attrRunes);
      if (!clean) continue;
      out[key] = clean;
      count++;
    }
    return count ? out : null;
  }

  function describe(element) {
    const box = element.getBoundingClientRect();
    const part = partOf(element)?.getAttribute("data-c3-part");
    const heading = headingOf(element);
    const attrs = attrsOf(element);
    return {
      selector: selectorOf(element), tag: element.localName, text: textOf(element),
      ...(part && { part }), ...(heading && { heading }), ...(attrs && { attrs }),
      box: { x: box.x, y: box.y, width: box.width, height: box.height },
    };
  }

  /** A valid CSS selector <=300 UTF-8 bytes that always matches element: prefers unique semantic anchors early,
   *  never prepends a broken "body >" when truncated at depth limit, and never slices mid-token. */
  function selectorOf(element) {
    const root = element.getRootNode?.() ?? document;
    const fits = (sel) => utf8Encoder.encode(sel).length <= PENCIL.selectorBytes;
    const query = (sel) => { try { return root.querySelectorAll(sel); } catch { return []; } };
    const isUnique = (sel, target) => {
      if (!sel || !fits(sel)) return false;
      const found = query(sel);
      return found.length === 1 && found[0] === target;
    };
    const matchesTarget = (sel, target) => {
      if (!sel || !fits(sel)) return false;
      for (const n of query(sel)) if (n === target) return true;
      return false;
    };
    const anchorOf = (node) => {
      if (node.id) {
        const s = `#${CSS.escape(node.id)}`;
        if (isUnique(s, node)) return s;
      }
      const part = node.getAttribute?.("data-c3-part");
      if (part) {
        const s = `[data-c3-part="${CSS.escape(part)}"]`;
        if (isUnique(s, node)) return s;
      }
      const testid = node.getAttribute?.("data-testid");
      if (testid) {
        const s = `[data-testid="${CSS.escape(testid)}"]`;
        if (isUnique(s, node)) return s;
      }
      const nm = node.getAttribute?.("name");
      if (nm) {
        const s = `${CSS.escape(node.localName)}[name="${CSS.escape(nm)}"]`;
        if (isUnique(s, node)) return s;
      }
      return "";
    };
    const stepOf = (node, withClasses) => {
      const tag = CSS.escape(node.localName);
      const classes = withClasses ? [...node.classList].filter((c) => c.length <= 40).slice(0, 2).map((c) => `.${CSS.escape(c)}`).join("") : "";
      const parent = node.parentElement;
      const twins = parent ? [...parent.children].filter((s) => s.localName === node.localName) : [node];
      return `${tag}${classes}${twins.length > 1 ? `:nth-of-type(${twins.indexOf(node) + 1})` : ""}`;
    };

    const rich = [], slim = [];
    let anchored = false;
    let reachedBody = false;
    for (let node = element; node && node !== document.body && node !== document.documentElement; node = node.parentElement) {
      const anchor = anchorOf(node);
      if (anchor) {
        rich.unshift(anchor);
        slim.unshift(anchor);
        anchored = true;
        break;
      }
      rich.unshift(stepOf(node, true));
      slim.unshift(stepOf(node, false));
      const candidate = rich.join(" > ");
      if (isUnique(candidate, element)) return candidate;
      if (node.parentElement === document.body) { reachedBody = true; break; }
      if (rich.length >= PENCIL.selectorDepth) break;
    }
    if (!anchored && reachedBody) {
      const withBody = `body > ${rich.join(" > ")}`;
      if (fits(withBody) && matchesTarget(withBody, element)) return withBody;
    }
    const richSel = rich.join(" > ");
    if (fits(richSel) && matchesTarget(richSel, element)) return richSel;
    const slimSel = slim.join(" > ");
    if (fits(slimSel) && matchesTarget(slimSel, element)) return slimSel;
    // Drop leading ancestor steps cleanly until within 300 UTF-8 bytes (never slicing mid-token).
    for (let i = 1; i < slim.length; i++) {
      const tail = slim.slice(i).join(" > ");
      if (fits(tail) && matchesTarget(tail, element)) return tail;
    }
    return CSS.escape(element.localName);
  }

  /** An element's first words as the owner sees them (alt, svg title, aria-label, value/placeholder, title). */
  function textOf(element) {
    let raw = element.innerText || element.getAttribute("alt") || "";
    if (!raw && element.localName === "svg") raw = element.querySelector("title")?.textContent || "";
    if (!raw) raw = element.getAttribute("aria-label") || "";
    if (!raw && element.localName === "select") raw = element.selectedOptions?.[0]?.textContent || "";
    if (!raw && element.type !== "password" && typeof element.value === "string") raw = element.value;
    if (!raw) raw = element.getAttribute("placeholder") || element.getAttribute("title") || element.textContent || "";
    return clipRunes(raw, PENCIL.textRunes);
  }

  /** Captures a cropped screenshot of the marked region inside the sandboxed iframe (respecting CSP img-src data:)
   *  with the user's Magic Pencil contour drawn on top, and transfers it zero-copy to the shell. */
  async function captureCrop({ key, kind, points }) {
    const noCrop = () => parent.postMessage({ op: "pencil_crop", c3: "pencil_crop", key }, "*"); // nothing waits for a crop that won't come
    try {
      if (!Array.isArray(points) || points.length < 3 || !document.documentElement) return noCrop();
      const rawBounds = boxOf(points);
      const pad = PENCIL.cropPadPx;
      const x = Math.max(0, Math.floor(rawBounds.x - pad));
      const y = Math.max(0, Math.floor(rawBounds.y - pad));
      const right = Math.min(innerWidth, Math.ceil(rawBounds.right + pad));
      const bottom = Math.min(innerHeight, Math.ceil(rawBounds.bottom + pad));
      const w = Math.max(1, right - x), h = Math.max(1, bottom - y);
      const dpr = Math.min(window.devicePixelRatio || 1, 2);
      const scale = Math.min(dpr, PENCIL.cropMaxDim / Math.max(w, h));
      const outW = Math.max(1, Math.round(w * scale)), outH = Math.max(1, Math.round(h * scale));

      const bodyBg = document.body ? getComputedStyle(document.body).backgroundColor : "";
      const htmlBg = getComputedStyle(document.documentElement).backgroundColor;
      const isTransparent = (c) => !c || c === "transparent" || c === "rgba(0, 0, 0, 0)";
      const fallbackBg = matchMedia?.("(prefers-color-scheme: dark)").matches ? "#151b23" : "#ffffff";
      const bg = !isTransparent(bodyBg) ? bodyBg : !isTransparent(htmlBg) ? htmlBg : fallbackBg;

      const clone = document.documentElement.cloneNode(true);
      // Freeze settled animation states and preserve inner scroll offsets while live/clone elements align 1:1.
      const liveEls = document.documentElement.querySelectorAll("*");
      const cloneEls = clone.querySelectorAll("*");
      const elCount = Math.min(liveEls.length, cloneEls.length);
      const animatedTargets = new Set();
      for (const anim of document.getAnimations?.() ?? []) {
        if (anim.effect?.target instanceof Element) animatedTargets.add(anim.effect.target);
      }
      for (let i = 0; i < elCount; i++) {
        const live = liveEls[i], copy = cloneEls[i];
        if (animatedTargets.has(live)) {
          const cs = getComputedStyle(live);
          copy.style.opacity = cs.opacity;
          if (cs.transform && cs.transform !== "none") copy.style.transform = cs.transform;
        }
        if (live !== document.body && (live.scrollTop > 0 || live.scrollLeft > 0)) {
          const cs = getComputedStyle(live);
          if (cs.overflowY !== "visible" || cs.overflowX !== "visible") {
            copy.style.overflow = "hidden";
            for (const child of copy.children) {
              const prev = child.style.transform;
              const shift = `translate(${-live.scrollLeft}px, ${-live.scrollTop}px)`;
              child.style.transform = prev ? `${shift} ${prev}` : shift;
            }
          }
        }
      }

      // Inject an override stylesheet so SVG foreignObject renders settled visual states instead of keyframe t = 0
      // (which otherwise hides elements with entrance animations like `from { opacity: 0 }`).
      const freezeStyle = document.createElement("style");
      freezeStyle.setAttribute("data-c3-crop-freeze", "1");
      freezeStyle.textContent = "*, *::before, *::after { animation: none !important; transition: none !important; }";
      const cloneHead = clone.querySelector("head");
      if (cloneHead) cloneHead.appendChild(freezeStyle);
      else clone.prepend(freezeStyle);

      // Remove scripts/embeds and sanitize non-data img src so SVG foreignObject never taints the offscreen canvas.
      for (const s of clone.querySelectorAll("script, iframe, object, embed")) s.remove();
      for (const im of clone.querySelectorAll("img[src]")) {
        const s = im.getAttribute("src") || "";
        if (s && !s.startsWith("data:")) im.removeAttribute("src");
      }

      // Sync live form controls into cloned DOM.
      const liveInputs = document.querySelectorAll("input, textarea, select");
      const cloneInputs = clone.querySelectorAll("input, textarea, select");
      const inputCount = Math.min(liveInputs.length, cloneInputs.length);
      for (let i = 0; i < inputCount; i++) {
        const live = liveInputs[i], copy = cloneInputs[i];
        if (live.localName === "textarea") {
          copy.textContent = live.value;
        } else if (live.localName === "select") {
          const liveOpts = live.options, copyOpts = copy.options;
          for (let j = 0; j < Math.min(liveOpts.length, copyOpts.length); j++) {
            if (liveOpts[j].selected) copyOpts[j].setAttribute("selected", "");
            else copyOpts[j].removeAttribute("selected");
          }
        } else if (live.type === "checkbox" || live.type === "radio") {
          if (live.checked) copy.setAttribute("checked", "");
          else copy.removeAttribute("checked");
        } else if (live.type !== "password") {
          copy.setAttribute("value", live.value);
        }
      }

      // Snapshot visible <canvas> elements intersecting crop rect as data: PNG images.
      const liveCanvases = document.querySelectorAll("canvas");
      const cloneCanvases = clone.querySelectorAll("canvas");
      const canvasCount = Math.min(liveCanvases.length, cloneCanvases.length);
      for (let i = 0; i < canvasCount; i++) {
        const live = liveCanvases[i], copy = cloneCanvases[i];
        const r = live.getBoundingClientRect();
        if (r.right < x || r.left > right || r.bottom < y || r.top > bottom || r.width < 1 || r.height < 1) continue;
        try {
          const img = document.createElement("img");
          img.src = live.toDataURL("image/png");
          img.width = Math.round(r.width);
          img.height = Math.round(r.height);
          img.style.cssText = copy.style.cssText;
          img.className = copy.className;
          copy.replaceWith(img);
        } catch { /* tainted canvas: keep blank */ }
      }

      const vw = Math.max(1, innerWidth), vh = Math.max(1, innerHeight);
      const docH = Math.max(vh, document.documentElement.scrollHeight);
      clone.setAttribute("xmlns", "http://www.w3.org/1999/xhtml");
      clone.style.width = `${vw}px`;
      clone.style.minHeight = `${docH}px`;
      clone.style.overflow = "visible";
      if (scrollX || scrollY) {
        clone.style.transform = `translate(${-scrollX}px, ${-scrollY}px)`;
        clone.style.transformOrigin = "0 0";
      }

      const serialized = new XMLSerializer().serializeToString(clone).replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/g, "");
      const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${vw}" height="${vh}" viewBox="0 0 ${vw} ${vh}">` +
        `<rect width="100%" height="100%" fill="${bg}"/>` +
        `<foreignObject x="0" y="0" width="${vw}" height="${vh}">${serialized}</foreignObject></svg>`;
      const dataUrl = `data:image/svg+xml;charset=utf-8,${encodeURIComponent(svg)}`;

      const img = await new Promise((resolve, reject) => {
        const image = new Image();
        const timer = setTimeout(() => reject(new Error("crop timeout")), 2000);
        image.onload = () => { clearTimeout(timer); resolve(image); };
        image.onerror = () => { clearTimeout(timer); reject(new Error("crop decode failed")); };
        image.src = dataUrl;
      });

      const canvas = document.createElement("canvas");
      canvas.width = outW;
      canvas.height = outH;
      const ctx = canvas.getContext("2d");
      if (!ctx) return noCrop();
      ctx.fillStyle = bg;
      ctx.fillRect(0, 0, outW, outH);
      ctx.drawImage(img, x, y, w, h, 0, 0, outW, outH);

      // Draw the user's Magic Pencil contour/rectangle overlay onto the crop so both user & agent see the exact mark.
      const isStroke = isOpenStroke(kind, points, rawBounds);
      ctx.save();
      ctx.scale(scale, scale);
      ctx.translate(-x, -y);
      ctx.beginPath();
      points.forEach(([px, py], i) => (i ? ctx.lineTo(px, py) : ctx.moveTo(px, py)));
      if (!isStroke) {
        ctx.closePath();
        ctx.fillStyle = "rgba(130, 80, 223, 0.10)";
        ctx.fill();
      }
      ctx.setLineDash([7, 5]);
      ctx.lineWidth = 2.5;
      ctx.lineJoin = "round";
      ctx.lineCap = "round";
      ctx.strokeStyle = "#8250df";
      ctx.stroke();
      ctx.restore();

      const toBlob = (mime, quality) => new Promise((resolve) => canvas.toBlob(resolve, mime, quality));
      let blob = await toBlob("image/png");
      if (!blob || blob.size > PENCIL.cropMaxBytes) blob = await toBlob("image/webp", 0.85);
      if (!blob || blob.size > PENCIL.cropMaxBytes) blob = await toBlob("image/webp", 0.6);
      if (!blob || blob.size > PENCIL.cropMaxBytes) return noCrop();
      const mime = blob.type === "image/webp" ? "image/webp" : "image/png";
      const bytes = await blob.arrayBuffer();
      parent.postMessage({ op: "pencil_crop", c3: "pencil_crop", key, mime, width: outW, height: outH, bytes }, "*", [bytes]);
    } catch { noCrop(); /* exotic page feature: never break selection */ }
  }

  /** A short outline on a part C3 just changed or brought into view. */
  const flash = (element) => element.animate([{ outline: "3px solid #d4a72c", outlineOffset: "2px" }, { outline: "3px solid transparent", outlineOffset: "2px" }],
    { duration: 700, easing: "ease-out" });

  /** The shell asks for part to be shown (the owner picked its unread reply in the panel; its chat opens there). A
   *  c3.on("reveal") handler that returns true has shown it; else the part's element scrolls to the top and flashes. */
  function reveal(part) {
    let isHandled = false;
    for (const handler of listeners.reveal) {
      try { isHandled = handler({ part }) === true || isHandled; } catch (error) { reportError(error); }
    }
    const element = isHandled ? null : livePart(part);
    element?.scrollIntoView({ block: "start", behavior: "smooth" });
    if (element) flash(element);
  }

  // c3.threads(): a tap on a part opens its chat in C3's sheet, titled by the part's first heading; words the owner
  // selected in the part come along as a quote. Parts whose last approve a new page answered get a "settled" line.
  let isThreaded = false;
  let foldStyle = null;
  let pressedQuote = "";

  const partOf = (node) => {
    for (let cur = node instanceof Element ? node : null; cur; cur = parentAcrossShadow(cur)) {
      const hit = cur.closest("[data-c3-part]");
      if (hit) return hit;
    }
    return null;
  };
  const livePart = (part) => document.querySelector(`[data-c3-part="${CSS.escape(part)}"]`);

  /** The text selected inside element, clipped to the quote limit C3 takes. */
  function selectionIn(element) {
    const selection = getSelection();
    if (!element || !selection || selection.isCollapsed || !selection.rangeCount) return "";
    if (!element.contains(selection.getRangeAt(0).commonAncestorContainer)) return "";
    const runes = [...selection.toString().trim()];
    return runes.length > QUOTE_RUNES ? `${runes.slice(0, QUOTE_RUNES - 1).join("")}…` : runes.join("");
  }

  function threads() {
    if (isThreaded) return;
    isThreaded = true;
    document.addEventListener("pointerdown", (event) => { pressedQuote = selectionIn(partOf(event.target)); }, true);
    document.addEventListener("click", (event) => {
      const element = partOf(event.target);
      if (!element || event.defaultPrevented || event.target.closest(CONTROLS)) return;
      const title = element.querySelector("h1, h2, h3, h4, h5, h6")?.textContent.trim();
      chat(element.getAttribute("data-c3-part"), { title, quote: selectionIn(element) || pressedQuote }).catch(reportError);
    });
    draw();
  }

  /** Parts whose last approve was answered by a new page, and not talked about since. From the log alone. */
  function settledParts() {
    const approves = new Map(), isSettled = new Map();
    for (const entry of board.log) {
      if (entry.dir === "in" && entry.op === "approve") approves.set(entry.id, entry.part);
      if (entry.dir === "in" && (entry.op === "comment" || entry.op === "voice")) isSettled.set(entry.part, false);
      if (entry.dir === "out" && entry.op === "page" && approves.has(entry.reply_to)) isSettled.set(approves.get(entry.reply_to), true);
    }
    return [...isSettled].filter(([part, settled]) => settled && part).map(([part]) => part);
  }

  function draw() {
    if (!board || !isThreaded) return;
    const selectors = settledParts().map((part) => `[data-c3-part="${CSS.escape(part)}"]::before`).join(",");
    foldStyle ??= (document.head ?? document.documentElement).appendChild(document.createElement("style"));
    foldStyle.textContent = `[data-c3-part]{cursor:pointer}` + (selectors && `${selectors}{${FOLD_CSS}}` +
      `@media (prefers-color-scheme:dark){${selectors}{color:#3fb950;background:#3fb95026}}`);
  }

  const FOLD_CSS = "content:'✓ Settled · tap for its thread';display:block;width:fit-content;margin:0 0 .5em;padding:.2em .6em;" +
    "border-radius:6px;font:600 13px/1.4 system-ui,-apple-system,sans-serif;color:#1a7f37;background:#1a7f3718";

  window.c3 = Object.freeze({
    ready, comment, approve, on, threads, chat, focus, speak,
    tap: (part, value, { ref } = {}) => act({ op: "tap", part, value, ref }),
    react: (ref, emoji) => act({ op: "react", ref, emoji }),
    keep: (value) => request("keep", { value: JSON.stringify(value) }),
  });
  if (parent !== window) toShell({ op: "hello" });
})();
