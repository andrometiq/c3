(() => {
  const LINK = location.pathname;
  const MAX_FILES = 2000;
  const byId = (id) => document.getElementById(id);
  const isInChat = parent !== window; // framed by the web chat, in a sheet with its own title
  const uploader = window.c3Uploader({ onState: fileChanged, onProgress: draw, onSignIn: (isNeeded) => { byId('sign-in').hidden = !isNeeded; } });
  const { newId, stops, setState, size, sentOf, reasonText } = uploader;

  const files = []; // what the total counts: everything picked since nothing was under way
  const selections = [];
  let interrupted = []; // the selections a page that is gone left to this one, with files to be picked again

  // ---- one file ----

  function fileChanged(file) {
    draw(file);
    if (file.state === 'failed') byId('files').prepend(file.row);
    drawTotal();
    if (stops(file)) finishSelection(file.selection);
  }

  function removeFile(file) {
    file.row.remove();
    if (files.includes(file)) files.splice(files.indexOf(file), 1);
    uploader.remove(file, file.state === 'failed' && isUnderWay(file)); // the same file sent again has the same id
  }

  // ---- one selection ----

  // isInterrupted: C3 may have files of it that this page doesn't know. names: its unfinished files that weren't picked again.
  const newSelection = (id = newId(), isInterrupted = false) => ({ id, isInterrupted, names: [], files: [], state: 'preparing' });

  // Whether another selection still sends this same file: C3 has one copy of it, which only one of the two may write.
  const isUnderWay = (file) => files.some((other) => other.selection !== file.selection && other.selection.state !== 'done'
    && !['failed', 'removed'].includes(other.state) && other.path === file.path && other.source.size === file.source.size
    && other.fingerprint === file.fingerprint);

  const isBusy = () => selections.some((selection) => selection.state !== 'done');

  // picked is [{source: File, path}].
  async function sendSelection(picked) {
    if (!picked.length) return;
    byId('unfinished').hidden = true;
    if (picked.length > MAX_FILES) {
      showNote(`Couldn’t send: ${reasonText('too_many_files')}`);
      return;
    }
    if (!isBusy()) files.length = 0;
    const selection = newSelection();
    selections.push(selection);
    selection.files = picked.map(({ source, path }) => ({ source, path, selection, state: 'preparing', offset: 0, inFlight: 0 }));
    files.push(...selection.files);
    byId('files').prepend(...selection.files.map(newRow)); // the newest on top, where they are seen
    drawTotal();
    await adopted;
    const ended = goOnWith(selection, picked);
    if (!selection.isOwned) await own(selection).catch(() => {});
    drawTotal();
    for (const file of selection.files) {
      if (stops(file)) continue;
      try { file.fingerprint = await uploader.fingerprint(file.source); } catch { setState(file, 'failed', 'unreadable'); continue; }
      if (!stops(file) && isUnderWay(file)) {
        removeFile(file);
        showNote(`Already being sent: ${file.path}.`);
      }
    }
    const ready = selection.files.filter((file) => !stops(file));
    if (ready.length) await uploader.register(LINK, selection, ready, renew);
    for (const each of [selection, ...ended]) { // the ended ones only now: this one has taken over what goes on from them
      each.state = 'sending';
      finishSelection(each);
    }
  }

  // A pick goes on with the first interrupted selection it has a file of. Returns the others it leaves nothing to wait for.
  function goOnWith(selection, picked) {
    const paths = new Set(picked.map(({ path }) => path));
    const ended = [];
    interrupted = interrupted.filter((each) => {
      const names = each.names.filter((name) => !paths.has(name));
      if (names.length === each.names.length) return true;
      each.names = names;
      if (!selection.isInterrupted) {
        Object.assign(selection, { id: each.id, isInterrupted: true, isOwned: true, names });
        return false;
      }
      if (!names.length) ended.push(each);
      return names.length > 0;
    });
    selections.push(...ended);
    if (interrupted.length) showInterrupted();
    return ended;
  }

  // Tells C3 the selection is complete, once: that is what delivers it.
  async function finishSelection(selection) {
    if (selection.state !== 'sending' || !selection.files.every(stops)) return;
    selection.state = 'finishing';
    drawTotal();
    const received = selection.files.filter((file) => file.state === 'received');
    received.forEach((file) => { file.row.querySelector('.remove').hidden = true; });
    try {
      await Promise.all(selection.files.map((file) => file.letGo));
      if (received.length || selection.isInterrupted) {
        await uploader.persist((failures) => uploader.ask('POST', `${LINK}/done`, { selection: selection.id, files: received.map((file) => file.id) }, failures));
      }
    } catch (error) {
      received.forEach((file) => { Object.assign(file, { state: 'failed', reason: error.code }); draw(file); });
    }
    selection.state = 'done';
    drawTotal();
  }

  // ---- what the owner sees ----

  function showNote(text) {
    byId('unfinished').textContent = text;
    byId('unfinished').hidden = false;
  }

  function showInterrupted() {
    const names = interrupted.flatMap((selection) => selection.names);
    const more = names.length > 3 ? [`${names.length - 3} more`] : [];
    showNote(`Not finished yet: ${[...names.slice(0, 3), ...more].join(', ')}. Choose the same again and it carries on from where it stopped.`);
  }

  const STATES = {
    preparing: ['', () => 'Getting ready'],
    waiting: ['', (file) => (file.offset ? `Waiting, ${size(file.offset)} already there` : 'Waiting')],
    sending: ['', (file) => `Sending, ${Math.min(99, Math.floor(100 * sentOf(file) / file.source.size))}%`],
    lost: ['warn', () => 'Connection lost, trying again'],
    paused: ['warn', () => 'Waiting for you to sign in'],
    received: ['good', () => 'Received'],
    failed: ['danger', (file) => `Couldn’t send: ${reasonText(file.reason)}`],
  };

  function newRow(file) {
    const row = byId('file-row').content.firstElementChild.cloneNode(true);
    row.querySelector('.name').textContent = file.path;
    row.querySelector('.name').title = file.path;
    const remove = row.querySelector('.remove');
    remove.setAttribute('aria-label', `Remove ${file.path}`);
    remove.addEventListener('click', () => removeFile(file));
    file.row = row;
    draw(file);
    return row;
  }

  function draw(file) {
    const [tone, text] = STATES[file.state] ?? ['', () => ''];
    file.row.dataset.tone = tone;
    file.row.dataset.state = file.state;
    file.row.querySelector('.state').textContent = `${size(file.source.size)} · ${text(file)}`;
    file.row.querySelector('.bar > div').style.transform = `scaleX(${file.source.size ? sentOf(file) / file.source.size : 0})`;
  }

  const speedNow = uploader.speedometer();

  function drawTotal() {
    const active = files.filter((file) => !stops(file));
    const received = files.filter((file) => file.state === 'received');
    const failed = files.filter((file) => file.state === 'failed');
    const counted = files.filter((file) => file.state !== 'failed');
    const total = counted.reduce((sum, file) => sum + file.source.size, 0);
    const sent = counted.reduce((sum, file) => sum + sentOf(file), 0);
    const isPaused = active.some((file) => file.state === 'paused');
    const isLost = isPaused || active.some((file) => file.state === 'lost') && !active.some((file) => file.state === 'sending');
    const isPreparing = active.length > 0 && active.every((file) => file.state === 'preparing');
    const isSending = isBusy();
    const count = (n) => `${n} file${n === 1 ? '' : 's'}`;

    byId('total').hidden = !files.length;
    let [tone, headline] = ['', `Sending ${count(counted.length)}`];
    if (isLost) [tone, headline] = ['warn', isPaused ? 'Sign in to carry on' : 'Connection lost, trying again'];
    else if (isPreparing) headline = 'Getting ready';
    else if (!active.length && isSending) headline = 'Finishing';
    else if (!isSending && received.length && failed.length) [tone, headline] = ['warn', `${count(received.length)} received, ${failed.length} not sent`];
    else if (!isSending && received.length) [tone, headline] = ['good', `Received.${isInChat ? '' : ' You can close this page.'}`];
    else if (!isSending) [tone, headline] = ['danger', 'Nothing was sent'];
    byId('total-card').dataset.tone = tone;
    if (byId('headline').textContent !== headline) byId('headline').textContent = headline;

    const speed = active.length && !isLost && !isPreparing ? speedNow(sent) : speedNow(null);
    byId('figures').hidden = !active.length || isPreparing;
    byId('speed').textContent = isLost ? `${size(0)}/s` : speed === null ? '…' : `${size(speed)}/s`;
    byId('left').textContent = speed > 0 ? uploader.duration((total - sent) / speed) : speed === 0 ? 'Waiting for the network' : '';
    const fraction = total ? sent / total : received.length ? 1 : 0;
    const bar = document.querySelector('#total .bar');
    bar.hidden = !counted.length;
    bar.setAttribute('aria-valuenow', Math.round(100 * fraction));
    bar.firstChild.style.transform = `scaleX(${fraction})`;
    byId('detail').textContent = active.length
      ? `${size(sent)} of ${size(total)}${counted.length > 1 ? ` · ${received.length} of ${counted.length} files received` : ''}${isLost ? '. Nothing sent so far is lost.' : ''}`
      : received.length ? `${count(received.length)}, ${size(total)}` : '';
    [...selections, ...interrupted].forEach(remember);
    if (isInChat) parent.postMessage({ percent: isSending && files.length ? Math.floor(100 * fraction) : null,
      tone: files.length ? tone : interrupted.length ? 'warn' : '', headline }, location.origin);
  }
  setInterval(() => { if (isBusy()) drawTotal(); }, 500);

  // A reload loses the picked files, not what C3 has of them: each selection has an entry with the names to ask for, none
  // when only the last word is missing. Every tab of the chat has the same link, so the page that has a selection holds
  // its lock while it lives, and only that page touches the entry. One whose page is gone goes to the next page that
  // opens. Without locks (plain HTTP) the entries stay in their tab. The chat looks for them too (web.js).
  const KEY = `c3-upload:${LINK}:`;

  const own = (selection) => uploader.own(KEY + selection.id).then(() => { selection.isOwned = true; });

  function remember(selection) {
    if (!selection.isOwned) return;
    const names = [...selection.names, ...selection.files.filter((file) => !stops(file)).map((file) => file.path)];
    const entry = selection.state === 'done' ? '' : JSON.stringify(names);
    if (entry === selection.entry) return;
    selection.entry = entry;
    uploader.note(KEY + selection.id, entry ? { names } : null);
  }

  // C3 closed the selection meanwhile: the same files under a new id.
  async function renew(selection) {
    uploader.note(KEY + selection.id, null);
    Object.assign(selection, { id: newId(), isOwned: false, entry: '' });
    await own(selection).catch(() => {});
    remember(selection);
  }

  function adopt(key, { names }) {
    const selection = newSelection(key.slice(KEY.length), true);
    Object.assign(selection, { names, isOwned: true, entry: JSON.stringify(names) }); // as it is stored: taking it over doesn't restart its 24 hours
    if (selection.names.length) {
      interrupted.push(selection);
      showInterrupted();
    } else { // all received, only the last word was cut off
      selections.push(selection);
      selection.state = 'sending';
      finishSelection(selection);
    }
    drawTotal();
  }

  const adopted = uploader.leftBehind(KEY, adopt);

  addEventListener('beforeunload', (event) => { if (files.some((file) => !stops(file))) event.preventDefault(); });

  // ---- picking ----

  const filesInput = byId('files-input');
  const folderInput = byId('folder-input');
  byId('choose-folder').hidden = !('webkitdirectory' in folderInput);
  byId('choose-files').addEventListener('click', () => filesInput.click());
  byId('choose-folder').addEventListener('click', () => folderInput.click());
  for (const input of [filesInput, folderInput]) {
    input.addEventListener('change', () => {
      sendSelection([...input.files].map((source) => ({ source, path: source.webkitRelativePath || source.name })));
      input.value = ''; // so the same file can be picked again
    });
  }

  async function filesUnder(entry) {
    if (entry.isFile) return [{ source: await new Promise((resolve, reject) => entry.file(resolve, reject)), path: entry.fullPath.slice(1) }];
    const reader = entry.createReader();
    const found = [];
    for (let entries; (entries = await new Promise((resolve, reject) => reader.readEntries(resolve, reject))).length;) {
      for (const child of entries) found.push(...await filesUnder(child));
    }
    return found;
  }
  addEventListener('dragover', (event) => { event.preventDefault(); document.body.classList.add('is-dropping'); });
  addEventListener('dragleave', (event) => { if (!event.relatedTarget) document.body.classList.remove('is-dropping'); });
  addEventListener('drop', async (event) => {
    event.preventDefault();
    document.body.classList.remove('is-dropping');
    if (byId('pick').hidden) return;
    const entries = [...event.dataTransfer.items].map((item) => item.webkitGetAsEntry?.()).filter(Boolean); // gone after this turn
    try { sendSelection((await Promise.all(entries.map(filesUnder))).flat()); } catch { showNote(`Couldn’t send: ${reasonText('unreadable')}`); }
  });

  if (isInChat) {
    document.querySelector('h1').hidden = true;
    byId('intro').textContent = 'You can close this and keep chatting; sending goes on while the chat is open.';
  }
  byId('sign-in').querySelector('a').href = LINK;
  if (document.body.hasAttribute('data-expired')) {
    byId('expired').hidden = false;
    for (const id of ['pick', 'intro', 'unfinished']) byId(id).hidden = true;
  }
})();
