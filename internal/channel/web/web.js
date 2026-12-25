(() => {
  // Earcons use a deliberately low gain.
  const EARCON_GAIN = 0.15;
  // The armed earcon is an 880 Hz tone.
  const EARCON_ARM_HZ = 880;
  // The armed earcon lasts 80 ms.
  const EARCON_ARM_MS = 80;
  // The captured earcon begins at 660 Hz.
  const EARCON_SEND_LOW_HZ = 660;
  // The captured earcon rises to 880 Hz.
  const EARCON_SEND_HIGH_HZ = 880;
  // Each captured-earcon tone lasts 60 ms.
  const EARCON_SEND_TONE_MS = 60;
  // The error earcon uses a low 220 Hz tone.
  const EARCON_ERROR_HZ = 220;
  // The error earcon lasts 150 ms.
  const EARCON_ERROR_MS = 150;
  // An accepted utterance waits at most 90 seconds for its own reply.
  const REPLY_TIMEOUT_MS = 90000;
  // A delivered reply waits ten seconds for synthesized audio.
  const REPLY_AUDIO_WAIT_MS = 10000;
  // Periodic recorder data keeps most captured audio available before stop fires.
  const MEDIA_RECORDER_TIMESLICE_MS = 1000;
  // A long recording goes out as a numbered part every five minutes and records on.
  const VOICE_PART_MS = 5 * 60 * 1000;
  // Earcons ramp up over five milliseconds to avoid an audible click.
  const EARCON_ATTACK_MS = 5;
  // A view swipe must begin within 24 px of a physical screen edge.
  const VIEW_EDGE_START_PX = 24;
  // A deliberate view swipe travels at least 80 px horizontally.
  const VIEW_SWIPE_DISTANCE_PX = 80;
  // Thirty pixels of vertical drift cancels a view swipe.
  const GESTURE_VERTICAL_CANCEL_PX = 30;
  // Movement below 30 px remains a hold dead zone.
  const DRIVE_HOLD_CANCEL_PX = 30;
  // An upward 60 px slide locks a push-to-talk recording.
  const DRIVE_LOCK_DISTANCE_PX = 60;
  // A down-dominant 96 px slide arms cancellation until release.
  const DRIVE_CANCEL_ARM_PX = 96;
  // A cancellation keeps recordings of at least five seconds as a draft.
  const DRIVE_CANCEL_CONFIRM_MS = 5000;
  // Holding the explicit locked-cancel target for 700 ms commits cancellation.
  const DRIVE_LOCKED_CANCEL_MS = 700;
  // A synthetic circle click is ignored for 400 ms after release.
  const DRIVE_CLICK_GUARD_MS = 400;
  // View changes and lamp colours settle in 150 ms unless motion is reduced.
  const VIEW_TRANSITION_MS = 150;
  // Fresh history and each Load earlier page contain twenty reconciled rows.
  const HISTORY_PAGE_SIZE = 20;
  // New live rows auto-scroll only within 80 px of the conversation bottom.
  const NEW_MESSAGE_BOTTOM_PX = 80;
  // Replay events settle briefly before the initially hidden Chat view is revealed.
  const HISTORY_REPLAY_SETTLE_MS = 60;
  // Voice transcripts longer than roughly 240 characters fold their middle.
  const TRANSCRIPT_FOLD_THRESHOLD = 240;
  // Approximate one rendered transcript line when no useful newlines are present.
  const TRANSCRIPT_FOLD_LINE_CHARS = 72;
  const VIEW_STORAGE_KEY = 'c3-web-view';
  const DRIVE_MUTE_STORAGE_KEY = 'c3-drive-muted';
  const HAPTICS_STORAGE_KEY = 'c3-haptics';
  const DRIVE_DRAFT_DATABASE_NAME = 'c3-drive-draft';
  const DRIVE_DRAFT_STORE_NAME = 'drafts';
  const BOARD_VOICE_DATABASE_NAME = 'c3-board-voice'; // board.js keeps recordings there until they are sent
  const DRIVE_DRAFT_SLOT = 'latest';

  // This table is the only definition of local sound, vibration, and speech cues.
  const feedbackNotices = {
    'no-session': {earcon: 'leaving', vibe: [50, 80, 50], speak: 'No session', safety: true},
    'session-returned': {earcon: 'entering', vibe: [20, 40, 20], speak: 'Session', safety: true},
    'permission-held': {earcon: 'leaving', vibe: [50, 80, 50], speak: 'Permission held', safety: true},
    'permission-returned': {earcon: 'entering', vibe: [20, 40, 20], speak: 'Permission returned', safety: true},
    connected: {earcon: 'reconnect', vibe: [15, 40, 15], speak: 'Connected', safety: false},
    disconnected: {earcon: 'leaving', vibe: [50, 80, 50], speak: '', safety: false},
    reconnected: {earcon: 'reconnect', vibe: [15, 40, 15], speak: '', safety: false},
    muted: {earcon: 'endspeak', vibe: 30, speak: 'Muted', safety: true},
    unmuted: {earcon: 'entering', vibe: 30, speak: 'Unmuted', safety: true},
    'hold-start': {earcon: '', vibe: 15, speak: '', safety: false},
    locked: {earcon: 'entering', vibe: [20, 40, 20], speak: '', safety: false},
    sending: {earcon: 'sending', vibe: 30, speak: '', safety: false},
    sent: {earcon: 'accepted', vibe: [20, 30, 20], speak: '', safety: false},
    'reply-ready': {earcon: 'reply', vibe: [30, 60, 30], speak: '', safety: false},
    'speaking-start': {earcon: '', vibe: 20, speak: '', safety: false},
    'speaking-end': {earcon: 'endspeak', vibe: 15, speak: '', safety: false},
    'barge-in': {earcon: 'armed', vibe: [30, 30], speak: '', safety: false},
    'reply-timeout': {earcon: 'endspeak', vibe: [50, 80, 50], speak: 'No reply', safety: true},
    document: {earcon: 'document', vibe: [10, 30, 10, 30, 10], speak: 'Document received', safety: false},
    'cancel-armed': {earcon: '', vibe: 20, speak: '', safety: false},
    'recording-cancelled': {earcon: 'error', vibe: [60, 40, 60], speak: 'Cancelled', safety: true},
    'draft-saved': {earcon: 'accepted', vibe: [20, 30, 20], speak: 'Saved as draft', safety: true},
    'draft-found': {earcon: 'accepted', vibe: [20, 30, 20], speak: 'Unsent recording found', safety: true},
    'send-refused': {earcon: 'error', vibe: [40, 60, 40, 60, 40], speak: 'Send refused', safety: true},
    error: {earcon: 'error', vibe: [40, 60, 40, 60, 40], speak: '', safety: false}
  };

  function feedbackFor(kind) {
    return feedbackNotices[kind] || null;
  }

  function feedbackKinds() {
    return Object.keys(feedbackNotices);
  }

  function noticeShouldSpeak(notice, spokenReplies, muted) {
    return Boolean(notice && notice.speak && (notice.safety || (spokenReplies && !muted)));
  }

  function pointInsideRect(x, y, rect) {
    return Boolean(rect && x >= rect.left && x <= rect.right && y >= rect.top && y <= rect.bottom);
  }

  function cancelDecision({upward, downward, horizontal, armed, released, insideZone}) {
    const insideCancelZone = downward >= DRIVE_CANCEL_ARM_PX && downward >= horizontal;
    if (released) return armed && insideCancelZone && insideZone ? 'cancel' : 'none';
    if (!armed && upward >= DRIVE_LOCK_DISTANCE_PX && upward >= horizontal) return 'lock';
    if (insideCancelZone) return armed ? 'none' : 'arm';
    if (armed) return 'disarm';
    return 'none';
  }

  function unsentWork({recording, recordingStarting, pendingCount, undurableDraft, draftWriteInFlight}) {
    return Boolean(recording || recordingStarting || pendingCount > 0 || undurableDraft || draftWriteInFlight);
  }

  function draftDecision(milliseconds) {
    return milliseconds >= DRIVE_CANCEL_CONFIRM_MS ? 'draft' : 'discard';
  }

  if (globalThis.C3FeedbackTestShim) {
    globalThis.c3FeedbackTest = {feedbackFor, feedbackKinds, noticeShouldSpeak, cancelDecision, unsentWork, draftDecision};
  }

  const messages = document.getElementById('messages');
  const messageList = document.getElementById('message-list');
  const loadEarlierButton = document.getElementById('load-earlier');
  const newMessagesButton = document.getElementById('new-messages');
  const composer = document.getElementById('composer');
  const input = document.getElementById('text');
  const connection = document.getElementById('connection');
  const typing = document.getElementById('typing');
  const counter = document.getElementById('counter');
  const voiceStatus = document.getElementById('voice-status');
  const micButton = document.getElementById('mic');
  const logoutButton = document.getElementById('logout');
  const voiceButton = document.getElementById('voice-toggle');
  const stopAudioButton = document.getElementById('stop-audio');
  const replayAudioButton = document.getElementById('replay-audio');
  const viewShell = document.getElementById('view-shell');
  const driveView = document.getElementById('view-drive');
  const chatView = document.getElementById('view-chat');
  const driveCircle = document.getElementById('drive-circle');
  const driveLockHint = document.getElementById('drive-lock-hint');
  const driveCancelButton = document.getElementById('drive-cancel');
  const driveCancelZone = document.getElementById('drive-cancel-zone');
  const driveWord = document.getElementById('drive-word');
  const driveHint = document.getElementById('drive-hint');
  const driveChip = document.getElementById('drive-chip');
  const driveMuteButton = document.getElementById('drive-mute');
  const driveChatButton = document.getElementById('drive-chat');
  const chatDriveButton = document.getElementById('chat-drive');
  const driveReplayButton = document.getElementById('drive-replay');
  const driveReplyPlayButton = document.getElementById('drive-reply-play');
  const driveLastReply = document.getElementById('drive-last-reply');
  const driveTranscript = document.getElementById('drive-transcript');
  const driveDraftOffer = document.getElementById('drive-draft-offer');
  const driveDraftResend = document.getElementById('drive-draft-resend');
  const driveDraftDiscard = document.getElementById('drive-draft-discard');
  const chatDraftOffer = document.getElementById('chat-draft-offer');
  const chatDraftResend = document.getElementById('chat-draft-resend');
  const chatDraftDiscard = document.getElementById('chat-draft-discard');
  const presenceSheetBackdrop = document.getElementById('presence-sheet-backdrop');
  const presenceSheet = document.getElementById('presence-sheet');
  const presenceSheetClose = document.getElementById('presence-sheet-close');
  const presenceEmpty = document.getElementById('presence-empty');
  const presenceDetails = document.getElementById('presence-details');
  const presenceCLI = document.getElementById('presence-cli');
  const presenceCWD = document.getElementById('presence-cwd');
  const presencePID = document.getElementById('presence-pid');
  const presenceSessionID = document.getElementById('presence-session-id');
  const presenceSince = document.getElementById('presence-since');
  const hapticsToggle = document.getElementById('haptics-toggle');
  const hapticsStatus = document.getElementById('haptics-status');
  const attachButton = document.getElementById('attach');
  const uploadSheet = document.getElementById('upload-sheet');
  const uploadStatus = document.getElementById('upload-status');
  const uploadFrame = document.getElementById('upload-frame');
  const documentViewer = document.getElementById('doc-viewer');
  const documentViewerTitle = document.getElementById('doc-viewer-title');
  const documentViewerClose = document.getElementById('doc-viewer-close');
  const documentViewerFrame = document.getElementById('doc-viewer-frame');
  const rows = new Map();
  const pendingRows = new Map();
  // Every voice upload not yet settled: the mic shows "uploading…" until the last one is.
  const voiceUploads = new Set();
  let typingTimer;
  let voiceStatusTimer;
  let detached = false;
  let permissionHeld = false;
  let connectionText = 'reconnecting…';
  let connectionClass = '';
  let presenceKnown = false;
  let presence = {attached: false, cli: '', cwd: '', pid: 0, sessionID: '', since: ''};
  let lastPresenceSignature = '';
  let state = 'idle';
  let currentView = storedView();
  let driveMuted = storedDriveMuted();
  let hapticsEnabled = storedHaptics();
  let driveAudioPending = false;
  let driveAudioActivationPromise;
  let lastReplyText = '';
  let lastReplyMessageID = 0;
  let lastReplyAttachment = null;
  let lastReplyHasSpeech = false;
  let newestAgentReplyID = 0;
  let lastAudioPlayedMessageID = 0;
  let lastTranscriptText = '';
  let lastTranscriptMessageID = 0;
  let driveTranscriptTimer;
  let drivePendingRecordingAction = '';
  let preserveRecordingWhenStarted = '';
  let driveLocked = false;
  let driveDraft = null;
  let driveDraftDurable = false;
  let driveDraftWriteInFlight = 0;
  let draftFoundAnnounced = false;
  const replayHistoryEntries = [];
  const replayHistoryByKey = new Map();
  let replayHistoryVisibleStart = 0;
  let loadingEarlier = false;
  let freshHistoryPending = true;
  let freshReplayTimer;
  const freshReplayEvents = [];
  const messageAudioButtons = new Map();
  const pendingSpeakReplyIDs = new Set();
  const speakRequests = new Map();
  const catchUpRequestedReplyIDs = new Set();
  let streamOpenedOnce = false;
  let reconnectCatchUpPending = false;
  let reconnectCatchUpTimer;
  let documentViewerReturnFocus = null;
  const announcedDocumentMessageIDs = new Set();

  const driveStates = new Set(['idle', 'recording', 'sending', 'thinking', 'speaking']);

  function storedView() {
    try {
      return localStorage.getItem(VIEW_STORAGE_KEY) === 'chat' ? 'chat' : 'drive';
    } catch (_) {
      return 'drive';
    }
  }

  function storedDriveMuted() {
    try {
      return localStorage.getItem(DRIVE_MUTE_STORAGE_KEY) === 'true';
    } catch (_) {
      return false;
    }
  }

  function storedHaptics() {
    try {
      return localStorage.getItem(HAPTICS_STORAGE_KEY) !== 'off';
    } catch (_) {
      return true;
    }
  }

  function storeValue(key, value) {
    try { localStorage.setItem(key, value); } catch (_) {}
  }

  function setDriveMuted(muted) {
    driveMuted = Boolean(muted);
    storeValue(DRIVE_MUTE_STORAGE_KEY, String(driveMuted));
    renderDrive();
  }

  function setHapticsEnabled(enabled) {
    hapticsEnabled = Boolean(enabled);
    storeValue(HAPTICS_STORAGE_KEY, hapticsEnabled ? 'on' : 'off');
    renderPresenceSheet();
  }

  function driveIsHeld() {
    return detached || permissionHeld;
  }

  function tableSpeechLine(line) {
    if (!line.includes('|')) return null;
    const cells = line.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map(cell => cell.trim());
    if (cells.length < 2) return null;
    if (cells.every(cell => /^:?-{3,}:?$/.test(cell.replace(/\s/g, '')))) return '';
    return cells.filter(Boolean).join(', ') + '.';
  }

  // This mirrors the bundled TTS plugin's Markdown-to-speech preprocessing.
  function toSpeakableText(text) {
    if (!text) return '';
    let value = String(text).replace(/\r\n?/g, '\n');
    value = value.replace(/(^|\n)[ \t]*(```|~~~)[\s\S]*?\n?[ \t]*\2(?=\n|$)/g, (_, prefix) => prefix + 'code omitted.\n');
    value = value.replace(/!?\[([^\]]+)\]\([^)]*\)/g, '$1');
    value = value.replace(/(?:https?:\/\/|www\.)[^\s<>]+/gi, 'a link');
    value = value.replace(/(`+)([\s\S]*?)\1/g, '$2');
    const lines = [];
    value.split('\n').forEach(raw => {
      let line = raw.replace(/^[ \t]*#{1,6}[ \t]+/, '').replace(/^[ \t]*(?:>[ \t]*)+/, '');
      const bullet = line.match(/^[ \t]*(?:[-+*]|\d+[.)])[ \t]+(.*)$/);
      if (bullet) {
        line = bullet[1].trim();
        if (line && !/[.!?।]$/.test(line)) line += '.';
      }
      const table = tableSpeechLine(line);
      if (table !== null) line = table;
      if (line) lines.push(line);
    });
    value = lines.join('\n').replace(/\*\*|__|~~/g, '').replace(/[\*_]/g, '');
    value = value.replace(/📨|⏸|⚠️/g, '');
    value = value.replace(/[\u{1F000}-\u{1FAFF}\u2600-\u27BF\uFE0F\u200D]/gu, '');
    value = value.replace(/\s+/g, ' ').trim();
    return /[\p{L}\p{N}]/u.test(value) ? value : '';
  }

  function updateDriveReply(text, messageID, attachmentValue) {
    const nextMessageID = Number(messageID || 0);
    if (nextMessageID && newestAgentReplyID && nextMessageID < newestAgentReplyID) return;
    lastReplyText = String(text || '');
    lastReplyMessageID = nextMessageID;
    lastReplyAttachment = normaliseDocumentAttachment(attachmentValue);
    lastReplyHasSpeech = Boolean(toSpeakableText(lastReplyText));
    newestAgentReplyID = Math.max(newestAgentReplyID, lastReplyMessageID);
    driveLastReply.textContent = lastReplyAttachment ? '1 document · ' + lastReplyAttachment.name : toSpeakableText(lastReplyText);
    driveReplyPlayButton.hidden = !lastReplyMessageID || !lastReplyHasSpeech;
    updateMessageAudioButtons();
  }

  function setDriveTranscript(text) {
    window.clearTimeout(driveTranscriptTimer);
    lastTranscriptText = String(text || '');
    driveTranscript.textContent = lastTranscriptText;
  }

  function showDriveTranscriptNotice(text, milliseconds) {
    window.clearTimeout(driveTranscriptTimer);
    driveTranscript.textContent = text;
    driveTranscriptTimer = window.setTimeout(() => {
      driveTranscript.textContent = lastTranscriptText;
    }, milliseconds);
  }

  function vibrate(pattern) {
    if (!hapticsEnabled) return;
    try {
      if (navigator.vibrate) navigator.vibrate(pattern);
    } catch (_) {}
  }

  function speakLocalNotice(text) {
    try {
      if (!window.speechSynthesis || !window.SpeechSynthesisUtterance) return;
      window.speechSynthesis.speak(new SpeechSynthesisUtterance(text));
    } catch (_) {}
  }

  function localNotice(kind) {
    const notice = feedbackFor(kind);
    if (!notice) return;
    try { createAudioContext(); } catch (_) {}
    if (notice.earcon) playEarcon(notice.earcon);
    vibrate(notice.vibe);
    if (noticeShouldSpeak(notice, voiceEnabled, driveMuted)) speakLocalNotice(notice.speak);
  }

  function shortenHome(path) {
    const value = String(path || '');
    return value
      .replace(/^\/home\/[^/]+(?=\/|$)/, '~')
      .replace(/^\/Users\/[^/]+(?=\/|$)/, '~')
      .replace(/^[A-Za-z]:\\Users\\[^\\]+(?=\\|$)/, '~');
  }

  function middleEllipsis(value, limit) {
    const text = String(value || '');
    if (text.length <= limit) return text;
    const left = Math.ceil((limit - 1) / 2);
    const right = Math.floor((limit - 1) / 2);
    return text.slice(0, left) + '…' + text.slice(text.length - right);
  }

  function presenceShortText() {
    if (!presenceKnown) return connectionText;
    if (!presence.attached) return '○ no session';
    const parts = [];
    if (presence.cli) parts.push(presence.cli);
    if (presence.cwd) parts.push(middleEllipsis(shortenHome(presence.cwd), 28));
    return parts.length ? '● ' + parts.join(' · ') : '● connected';
  }

  function presenceSignature(data) {
    return [Boolean(data.attached), data.cli || '', data.cwd || '', Number(data.pid || 0), data.session_id || '', data.since || ''].join('\u0000');
  }

  function announcePresenceChange(kind) {
    localNotice(kind);
  }

  function renderPresenceSheet() {
    presenceEmpty.hidden = presence.attached;
    presenceDetails.hidden = !presence.attached;
    presenceCLI.textContent = presence.cli || 'unknown';
    presenceCWD.textContent = presence.cwd || 'unknown';
    presencePID.textContent = presence.pid ? String(presence.pid) : 'unknown';
    presenceSessionID.textContent = presence.sessionID || 'unknown';
    let since = presence.since || 'unknown';
    if (presence.since) {
      const parsed = new Date(presence.since);
      if (!Number.isNaN(parsed.getTime())) since = parsed.toLocaleString();
    }
    presenceSince.textContent = since;
    hapticsToggle.hidden = !('vibrate' in navigator);
    hapticsToggle.setAttribute('aria-pressed', String(hapticsEnabled));
    hapticsStatus.textContent = hapticsEnabled ? 'On' : 'Off';
  }

  function openPresenceSheet() {
    renderPresenceSheet();
    presenceSheetBackdrop.hidden = false;
    presenceSheet.focus();
  }

  function closePresenceSheet() {
    if (presenceSheetBackdrop.hidden) return;
    presenceSheetBackdrop.hidden = true;
    driveChip.focus();
  }

  // The upload page in a sheet. Closing the sheet only hides it, so sending goes on, and 📎 shows how far it is.
  let uploadPath = '';
  let uploadPercent = null; // null while nothing is being sent
  let isLoggedOut = false;

  function openUploadSheet() {
    uploadSheet.showModal();
    if (uploadPercent !== null) return;
    showUploadStatus('Opening…');
    loadUploadPage();
  }

  // A page that is gone left something unfinished: the upload page, still hidden, finishes it or says so on 📎.
  function resumeUploads() {
    if (!uploadFrame.hidden) return;
    try {
      const store = navigator.locks ? localStorage : sessionStorage; // as upload-page.js has it
      if (Object.keys(store).some(key => key.startsWith('c3-upload:/upload/'))) loadUploadPage();
    } catch (_) {}
  }

  async function loadUploadPage() {
    try {
      const response = await fetch('/upload', {method: 'POST', redirect: 'manual', signal: AbortSignal.timeout(15000)});
      if (!response.ok) {
        showUploadStatus(response.status >= 500 ? 'C3 takes no files right now.' : 'You are signed out. Reload the chat to sign in.');
        return;
      }
      const path = (await response.json()).path;
      if (uploadPercent !== null || path === uploadPath && !uploadFrame.hidden) return;
      uploadPath = path;
      uploadFrame.contentWindow.location.replace(path);
    } catch (_) {
      showUploadStatus('C3 can’t be reached. Close this and tap 📎 again.');
    }
  }

  // Only in place of the page, which says such things itself.
  function showUploadStatus(text) {
    uploadStatus.textContent = uploadFrame.hidden ? text : '';
  }

  uploadFrame.addEventListener('load', () => {
    if (!uploadPath) return; // the empty frame itself
    const page = uploadFrame.contentDocument; // none for a browser's error page
    uploadFrame.hidden = !(page && page.getElementById('pick'));
    showUploadStatus('C3 can’t be reached. Close this and tap 📎 again.');
  });

  window.addEventListener('message', event => {
    if (event.origin !== location.origin || !event.source || event.source !== uploadFrame.contentWindow) return;
    showUploadState(event.data.percent, event.data.tone, event.data.headline);
  });

  function showUploadState(percent, tone, headline) {
    const isUnsent = percent === null && (tone === 'warn' || tone === 'danger');
    uploadPercent = percent;
    attachButton.dataset.tone = tone;
    attachButton.textContent = isUnsent ? '⚠️' : percent === null ? '📎' : percent + '%';
    attachButton.setAttribute('aria-label', isUnsent ? 'Some files were not sent' : percent === null ? 'Send files' : headline + ', ' + percent + '%');
  }

  function renderDriveConnection() {
    driveChip.className = driveIsHeld() ? 'held' : '';
    driveChip.textContent = presenceShortText();
    driveChip.setAttribute('aria-label', 'Session presence: ' + presenceShortText());
  }

  function renderDrive() {
    let lamp = 'idle';
    let word = 'TALK';
    let hint = 'hold to talk';
    if (driveIsHeld()) {
      lamp = 'detached';
      word = 'NO SESSION';
      hint = '';
    } else if (state === 'recording') {
      lamp = 'recording';
      word = 'REC';
      hint = driveLocked ? '🔒 LOCKED' : '';
    } else if (state === 'sending' || state === 'thinking') {
      lamp = 'wait';
      word = 'WAIT';
      hint = '';
    } else if (state === 'speaking') {
      lamp = 'speaking';
      word = 'SPEAKING';
      hint = '';
    }
    driveView.className = 'view-panel lamp-' + lamp;
    driveWord.textContent = word;
    driveHint.textContent = hint;
    driveCircle.setAttribute('aria-label', driveLocked ? 'Send locked recording' : word === 'TALK' ? 'Hold to talk' : word.toLowerCase());
    driveCancelButton.hidden = !driveLocked;
    driveMuteButton.setAttribute('aria-pressed', String(driveMuted));
    driveMuteButton.setAttribute('aria-label', driveMuted ? 'Unmute spoken replies' : 'Mute spoken replies');
    driveMuteButton.firstElementChild.textContent = driveMuted ? '🔇' : '🔊';
    renderDriveConnection();
  }

  function setDriveLocked(locked) {
    driveLocked = Boolean(locked);
    if (driveLocked) {
      driveLockHint.className = 'locked';
      driveLockHint.textContent = '🔒 locked';
      localNotice('locked');
    } else {
      driveLockHint.className = '';
      driveLockHint.textContent = '▲ lock';
    }
    renderDrive();
  }

  function showDriveLockHint(approaching) {
    if (driveLocked) return;
    driveLockHint.className = approaching ? 'visible approaching' : 'visible';
    driveLockHint.textContent = '▲ lock';
  }

  function hideDriveLockHint() {
    if (driveLocked) return;
    driveLockHint.className = '';
  }

  function showDriveCancelZone(armed) {
    driveCancelZone.className = armed ? 'armed' : '';
    driveCancelZone.setAttribute('aria-hidden', String(!armed));
    driveCircle.classList.toggle('cancel-armed', armed);
  }

  function openDriveDraftDatabase() {
    return new Promise((resolve, reject) => {
      if (!window.indexedDB) {
        reject(new Error('draft storage unavailable'));
        return;
      }
      const request = window.indexedDB.open(DRIVE_DRAFT_DATABASE_NAME, 1);
      request.addEventListener('upgradeneeded', () => {
        const database = request.result;
        if (!database.objectStoreNames.contains(DRIVE_DRAFT_STORE_NAME)) {
          database.createObjectStore(DRIVE_DRAFT_STORE_NAME, {keyPath: 'slot'});
        }
      });
      request.addEventListener('success', () => {
        const database = request.result;
        database.addEventListener('versionchange', () => database.close());
        resolve(database);
      });
      request.addEventListener('error', () => reject(request.error || new Error('draft storage failed')));
      request.addEventListener('blocked', () => reject(new Error('draft storage blocked')));
    });
  }

  async function readStoredDriveDraft() {
    const database = await openDriveDraftDatabase();
    try {
      return await new Promise((resolve, reject) => {
        const transaction = database.transaction(DRIVE_DRAFT_STORE_NAME, 'readonly');
        const request = transaction.objectStore(DRIVE_DRAFT_STORE_NAME).get(DRIVE_DRAFT_SLOT);
        request.addEventListener('success', () => resolve(request.result || null));
        request.addEventListener('error', () => reject(request.error || new Error('draft read failed')));
      });
    } finally {
      database.close();
    }
  }

  async function writeStoredDriveDraft(draft) {
    const database = await openDriveDraftDatabase();
    try {
      await new Promise((resolve, reject) => {
        const transaction = database.transaction(DRIVE_DRAFT_STORE_NAME, 'readwrite');
        transaction.objectStore(DRIVE_DRAFT_STORE_NAME).put({
          slot: DRIVE_DRAFT_SLOT,
          blob: draft.blob,
          mimeType: draft.mimeType,
          duration: draft.duration,
          clientID: draft.clientID,
          source: draft.source
        });
        transaction.addEventListener('complete', resolve);
        transaction.addEventListener('abort', () => reject(transaction.error || new Error('draft write aborted')));
        transaction.addEventListener('error', () => reject(transaction.error || new Error('draft write failed')));
      });
    } finally {
      database.close();
    }
  }

  async function deleteStoredDriveDraft() {
    const database = await openDriveDraftDatabase();
    try {
      await new Promise((resolve, reject) => {
        const transaction = database.transaction(DRIVE_DRAFT_STORE_NAME, 'readwrite');
        transaction.objectStore(DRIVE_DRAFT_STORE_NAME).delete(DRIVE_DRAFT_SLOT);
        transaction.addEventListener('complete', resolve);
        transaction.addEventListener('abort', () => reject(transaction.error || new Error('draft delete aborted')));
        transaction.addEventListener('error', () => reject(transaction.error || new Error('draft delete failed')));
      });
    } finally {
      database.close();
    }
  }

  function announceDraftFound() {
    if (!driveDraft || currentView !== 'drive' || draftFoundAnnounced) return;
    draftFoundAnnounced = true;
    localNotice('draft-found');
  }

  function renderDriveDraftOffer() {
    const hidden = !driveDraft;
    driveDraftOffer.hidden = hidden;
    chatDraftOffer.hidden = hidden;
    if (hidden) return;
    const seconds = Math.max(1, Math.round(Number(driveDraft.duration || 0)));
    driveDraftResend.textContent = '⤴ Resend draft (' + seconds + 's)';
    chatDraftResend.textContent = '⤴ Resend draft (' + seconds + 's)';
    announceDraftFound();
  }

  async function keepDriveDraft(draft, announce) {
    driveDraft = draft;
    driveDraftDurable = false;
    draftFoundAnnounced = true;
    renderDriveDraftOffer();
    driveDraftWriteInFlight += 1;
    try {
      await writeStoredDriveDraft(draft);
      if (driveDraft === draft) driveDraftDurable = true;
      if (announce) localNotice('draft-saved');
    } catch (error) {
      showDriveTranscriptNotice('could not save draft', 4000);
      localNotice('error');
      console.error('web: drive draft save failed', error);
    } finally {
      driveDraftWriteInFlight -= 1;
    }
  }

  async function loadDriveDraft() {
    try {
      const draft = await readStoredDriveDraft();
      if (!draft || !(draft.blob instanceof Blob) || !draft.blob.size) return;
      driveDraft = {
        blob: draft.blob,
        mimeType: String(draft.mimeType || draft.blob.type || 'audio/webm'),
        duration: Math.max(0, Number(draft.duration || 0)),
        clientID: String(draft.clientID || clientID()),
        source: draft.source === 'chat' ? 'chat' : 'drive'
      };
      driveDraftDurable = true;
      draftFoundAnnounced = false;
      renderDriveDraftOffer();
    } catch (error) {
      console.error('web: drive draft load failed', error);
    }
  }

  function discardDriveDraft() {
    if (!driveDraft) return;
    driveDraft = null;
    driveDraftDurable = false;
    renderDriveDraftOffer();
    deleteStoredDriveDraft().catch(() => {});
    localNotice('recording-cancelled');
  }

  function resendDriveDraft() {
    if (!driveDraft) return;
    const draft = driveDraft;
    driveDraft = null;
    driveDraftDurable = false;
    renderDriveDraftOffer();
    const row = addMessage('mine', {
      voice: true,
      duration_seconds: draft.duration,
      timestamp: new Date().toISOString(),
      isSending: true
    }, 'sending', {forceScroll: true});
    pendingRows.set(draft.clientID, row);
    const drive = draft.source === 'drive';
    if (drive) {
      resetReplyTracking();
      awaitingClientID = draft.clientID;
      setState('sending');
      localNotice('sending');
    }
    deliverVoice({
      blob: draft.blob,
      mimeType: draft.mimeType,
      clientID: draft.clientID,
      row,
      attempt: 0,
      drive,
      fromDraft: draft
    });
  }

  function activateDriveAudio() {
    if (driveAudioActivationPromise) return driveAudioActivationPromise;
    if (currentView !== 'drive' || driveMuted || (voiceEnabled && audioUnlocked)) return Promise.resolve();
    driveAudioPending = false;
    driveAudioActivationPromise = (async () => {
      try {
        createAudioContext();
        if (voiceEnabled) {
          if (await unlockAudio()) playNext();
        } else {
          await changeVoicePreference(true);
        }
      } catch (_) {
      } finally {
        driveAudioActivationPromise = null;
      }
    })();
    return driveAudioActivationPromise;
  }

  function switchView(next, remember) {
    if (next !== 'drive' && next !== 'chat') return;
    currentView = next;
    viewShell.classList.toggle('show-chat', next === 'chat');
    driveView.setAttribute('aria-hidden', String(next !== 'drive'));
    chatView.setAttribute('aria-hidden', String(next !== 'chat'));
    if (remember !== false) storeValue(VIEW_STORAGE_KEY, next);
    if (next === 'drive') {
      input.blur();
      if (currentAudio && !player.paused) enterDriveSpeaking();
      if (!driveMuted) {
        if (audioUnlocked) activateDriveAudio();
        else driveAudioPending = true;
      }
      announceDraftFound();
    } else {
      input.focus({preventScroll: true});
    }
    renderDrive();
    updateWakeLock();
  }

  function renderConnection() {
    connection.textContent = presenceShortText();
    connection.className = connectionClass;
    renderDriveConnection();
  }

  function setState(next) {
    if (!driveStates.has(next)) return;
    state = next;
    renderConnection();
    renderDrive();
  }

  function setConnection(text, className) {
    connectionText = text;
    connectionClass = className || '';
    renderConnection();
    renderDrive();
  }

  function setVoiceStatus(text, quietTime) {
    window.clearTimeout(voiceStatusTimer);
    voiceStatus.textContent = text || '';
    if (text && quietTime) {
      voiceStatusTimer = window.setTimeout(() => { voiceStatus.textContent = ''; }, quietTime);
    }
  }

  function scrollBottom() {
    requestAnimationFrame(() => {
      messages.scrollTop = messages.scrollHeight;
      newMessagesButton.hidden = true;
    });
  }

  function isNearMessageBottom() {
    return messages.scrollHeight - messages.scrollTop - messages.clientHeight <= NEW_MESSAGE_BOTTOM_PX;
  }

  function finishAppendedMessage(wasAtBottom, forceScroll) {
    if (wasAtBottom || forceScroll) scrollBottom();
    else newMessagesButton.hidden = false;
  }

  function renderText(node, text) {
    function renderLiteral(node, text) {
      node.textContent = String(text);
      node.classList.add('literal');
    }

    try {
      node.textContent = '';
      node.classList.remove('literal');
      const lines = String(text).split('\n');
      let index = 0;

    function appendLink(parent, label, href) {
      const separator = href.indexOf(':');
      const scheme = separator < 0 ? '' : href.slice(0, separator + 1).toLowerCase();
      const allowedSchemes = ['http:', 'https:', 'mailto:', 'tel:'];
      if (!allowedSchemes.includes(scheme)) return false;
      const link = document.createElement('a');
      link.setAttribute('href', href);
      link.setAttribute('rel', 'noopener noreferrer');
      link.setAttribute('target', '_blank');
      link.textContent = label;
      parent.append(link);
      return true;
    }

    function appendInline(parent, source) {
      const pattern = /(`[^`\n]+`|\[[^\]\n]+\]\([^\s)]+\)|https?:\/\/[^\s<]+|\|\|[^|\n]+\|\||\*\*[^*\n]+\*\*|(?<![A-Za-z0-9])__[^_\n]+__(?![A-Za-z0-9])|~~[^~\n]+~~|\*[^*\n]+\*|(?<![A-Za-z0-9])_[^_\n]+_(?![A-Za-z0-9]))/gi;
      let offset = 0;
      for (const match of source.matchAll(pattern)) {
        if (match.index > offset) parent.append(document.createTextNode(source.slice(offset, match.index)));
        const token = match[0];
        const markdownLink = token.match(/^\[([^\]\n]+)\]\(([^\s)]+)\)$/);
        if (token.startsWith('`')) {
          const code = document.createElement('code');
          code.textContent = token.slice(1, -1);
          parent.append(code);
        } else if (markdownLink) {
          if (!appendLink(parent, markdownLink[1], markdownLink[2])) parent.append(document.createTextNode(token));
        } else if (/^https?:\/\//i.test(token)) {
          let href = token;
          let suffix = '';
          while (/[.,!?;:)]$/.test(href)) {
            suffix = href.slice(-1) + suffix;
            href = href.slice(0, -1);
          }
          appendLink(parent, href, href);
          if (suffix) parent.append(document.createTextNode(suffix));
        } else if (token.startsWith('||')) {
          const spoiler = document.createElement('span');
          spoiler.className = 'spoiler';
          spoiler.setAttribute('tabindex', '0');
          spoiler.setAttribute('role', 'button');
          spoiler.setAttribute('aria-label', 'spoiler');
          spoiler.textContent = token.slice(2, -2);
          const reveal = () => { spoiler.classList.add('revealed'); };
          spoiler.addEventListener('click', reveal);
          spoiler.addEventListener('keydown', event => {
            if (event.key !== 'Enter' && event.key !== ' ') return;
            event.preventDefault();
            reveal();
          });
          parent.append(spoiler);
        } else {
          const element = document.createElement(token.startsWith('**') || token.startsWith('__') ? 'strong' : token.startsWith('~~') ? 's' : 'em');
          appendInline(element, token.slice(token.startsWith('**') || token.startsWith('__') || token.startsWith('~~') ? 2 : 1, token.startsWith('**') || token.startsWith('__') || token.startsWith('~~') ? -2 : -1));
          parent.append(element);
        }
        offset = match.index + token.length;
      }
      if (offset < source.length) parent.append(document.createTextNode(source.slice(offset)));
    }

    function appendLines(parent, blockLines) {
      blockLines.forEach((line, lineIndex) => {
        if (lineIndex) parent.append(document.createElement('br'));
        appendInline(parent, line);
      });
    }

    function tableCells(line) {
      const value = line.trim();
      const cells = [];
      let cell = '';
      let hasSeparator = false;
      let trailingSeparator = false;
      for (let cellIndex = 0; cellIndex < value.length; cellIndex += 1) {
        if (value[cellIndex] === '\\' && value[cellIndex + 1] === '|') {
          cell += '|';
          cellIndex += 1;
          trailingSeparator = false;
        } else if (value[cellIndex] === '|') {
          cells.push(cell.trim());
          cell = '';
          hasSeparator = true;
          trailingSeparator = true;
        } else {
          cell += value[cellIndex];
          trailingSeparator = false;
        }
      }
      cells.push(cell.trim());
      if (!hasSeparator) return null;
      if (value.startsWith('|')) cells.shift();
      if (trailingSeparator) cells.pop();
      return cells;
    }

    function isTable(at) {
      if (at + 1 >= lines.length) return false;
      const header = tableCells(lines[at]);
      const separator = tableCells(lines[at + 1]);
      return header && separator && header.length === separator.length && separator.every(cell => /^:?-{1,}:?$/.test(cell));
    }

    function isBlockStart(at) {
      const line = lines[at];
      return /^```/.test(line) || /^#{1,6}\s+/.test(line) || /^[-*+]\s+/.test(line) || /^\d+\.\s+/.test(line) || /^>\s?/.test(line) || /^(---|\*\*\*)\s*$/.test(line) || isTable(at);
    }

    while (index < lines.length) {
      if (!lines[index].trim()) {
        index += 1;
        continue;
      }

      const fence = lines[index].match(/^```\s*([A-Za-z0-9_+-]*)\s*$/);
      if (fence) {
        index += 1;
        const codeLines = [];
        while (index < lines.length && !/^```\s*$/.test(lines[index])) {
          codeLines.push(lines[index]);
          index += 1;
        }
        if (index < lines.length) index += 1;
        const pre = document.createElement('pre');
        const code = document.createElement('code');
        code.textContent = codeLines.join('\n');
        if (fence[1]) code.setAttribute('data-language', fence[1]);
        pre.append(code);
        node.append(pre);
        continue;
      }

      if (isTable(index)) {
        const header = tableCells(lines[index]);
        index += 2;
        const wrapper = document.createElement('div');
        wrapper.className = 'table-scroll';
        const table = document.createElement('table');
        const head = document.createElement('thead');
        const headRow = document.createElement('tr');
        header.forEach(value => {
          const cell = document.createElement('th');
          appendInline(cell, value);
          headRow.append(cell);
        });
        head.append(headRow);
        table.append(head);
        const body = document.createElement('tbody');
        while (index < lines.length && lines[index].trim()) {
          const values = tableCells(lines[index]);
          if (!values) break;
          const row = document.createElement('tr');
          header.forEach((_, cellIndex) => {
            const cell = document.createElement('td');
            appendInline(cell, values[cellIndex] || '');
            row.append(cell);
          });
          body.append(row);
          index += 1;
        }
        table.append(body);
        wrapper.append(table);
        node.append(wrapper);
        continue;
      }

      const heading = lines[index].match(/^#{1,6}\s+(.+)$/);
      if (heading) {
        const paragraph = document.createElement('p');
        paragraph.className = 'heading';
        appendInline(paragraph, heading[1]);
        node.append(paragraph);
        index += 1;
        continue;
      }

      if (/^(---|\*\*\*)\s*$/.test(lines[index])) {
        node.append(document.createElement('hr'));
        index += 1;
        continue;
      }

      const bullet = lines[index].match(/^[-*+]\s+(.+)$/);
      if (bullet) {
        const list = document.createElement('ul');
        while (index < lines.length) {
          const itemMatch = lines[index].match(/^[-*+]\s+(.+)$/);
          if (!itemMatch) break;
          const item = document.createElement('li');
          appendInline(item, itemMatch[1]);
          list.append(item);
          index += 1;
        }
        node.append(list);
        continue;
      }

      const numbered = lines[index].match(/^(\d+)\.\s+(.+)$/);
      if (numbered) {
        const list = document.createElement('ol');
        list.setAttribute('start', numbered[1]);
        while (index < lines.length) {
          const itemMatch = lines[index].match(/^\d+\.\s+(.+)$/);
          if (!itemMatch) break;
          const item = document.createElement('li');
          appendInline(item, itemMatch[1]);
          list.append(item);
          index += 1;
        }
        node.append(list);
        continue;
      }

      if (/^>\s?/.test(lines[index])) {
        const quote = document.createElement('blockquote');
        const quoteLines = [];
        while (index < lines.length && /^>\s?/.test(lines[index])) {
          quoteLines.push(lines[index].replace(/^>\s?/, ''));
          index += 1;
        }
        appendLines(quote, quoteLines);
        node.append(quote);
        continue;
      }

      const paragraphLines = [];
      while (index < lines.length && lines[index].trim() && (!paragraphLines.length || !isBlockStart(index))) {
        paragraphLines.push(lines[index]);
        index += 1;
      }
      const paragraph = document.createElement('p');
      appendLines(paragraph, paragraphLines);
      node.append(paragraph);
    }
    } catch (error) {
      console.error('web: markdown render failed', error);
      renderLiteral(node, text);
    }
  }

  function renderLiteral(node, text) {
    node.textContent = String(text);
    node.classList.add('literal');
  }

  function formatDuration(seconds) {
    const whole = Math.max(0, Math.round(Number(seconds) || 0));
    return Math.floor(whole / 60) + ':' + String(whole % 60).padStart(2, '0');
  }

  // A voice row's words for a part of a recording that never reached C3.
  const VOICE_UNSENT_TEXT = {cancelled: 'Cancelled, not sent.', refused: 'Not sent: C3 refused it.'};

  // voiceLabel names a voice note: its place in a longer recording, and its length.
  function voiceLabel(data) {
    const segment = Number(data.segment || 0);
    const place = segment ? ' · part ' + segment + (data.has_more ? '' : ', the last') : '';
    const duration = Number(data.duration_seconds || 0);
    return '🎤 Voice note' + place + (duration > 0 ? ' · ' + formatDuration(duration) : '');
  }

  // voiceShown is what a voice row says under its label, as [state, text]: the
  // transcript once heard, else C3's status for the note (transcribing, slow,
  // no speech, failed) or why a part was not sent; nothing while it uploads.
  function voiceShown(data) {
    const status = String(data.voice_status || '');
    if (data.unsent) return ['unsent', VOICE_UNSENT_TEXT[data.unsent] || 'Not sent.'];
    if (data.text && status && status !== 'heard') return [status, String(data.text)];
    if (data.text) return ['heard', String(data.text)];
    if (data.isSending) return null;
    return ['transcribing', 'Transcribing…'];
  }

  // mergeVoiceData folds a change into what a voice row knows. C3's slow
  // status never replaces a final one, so a late notice can't hide a transcript.
  function mergeVoiceData(known, change) {
    if (change.voice_status === 'slow' && known.text && known.voice_status !== 'slow') return known;
    return Object.assign({}, known, change, {voice: true});
  }

  // renderVoice draws a voice row: its label, then what voiceShown says, which
  // fades in where the row's earlier state was (the transcript replacing
  // "Transcribing…").
  function renderVoice(node, data) {
    const shown = voiceShown(data);
    const previous = node.dataset.voiceState;
    node.textContent = '';
    node.classList.add('literal');
    const label = document.createElement('span');
    label.className = 'voice-label';
    label.textContent = voiceLabel(data);
    node.append(label);
    node.dataset.voiceState = shown ? shown[0] : 'sending';
    if (!shown) return;
    const content = document.createElement('div');
    content.className = shown[0] === 'heard' ? 'voice-transcript' : 'voice-transcript voice-state';
    if (shown[0] === 'heard') renderVoiceTranscript(content, shown[1]);
    else content.textContent = shown[1];
    if (previous !== undefined && previous !== shown[0]) content.classList.add('voice-fresh');
    node.append(content);
  }

  // updateVoiceRow applies a change to a voice row: its data, its drawing, and
  // the joins that draw a recording's parts as one.
  function updateVoiceRow(row, change) {
    row.voiceData = mergeVoiceData(row.voiceData || {}, change);
    renderVoice(row.bodyNode, row.voiceData);
    const segment = Number(row.voiceData.segment || 0);
    row.classList.toggle('voice-continues', Boolean(segment && row.voiceData.has_more));
    row.classList.toggle('voice-continued', segment > 1);
  }

  // showVoiceInDrive puts the newest voice note's transcript, or its label, on the Drive transcript line.
  function showVoiceInDrive(messageID, data) {
    if (messageID && messageID < lastTranscriptMessageID) return;
    lastTranscriptMessageID = Math.max(lastTranscriptMessageID, messageID);
    const shown = voiceShown(data);
    setDriveTranscript(shown && shown[0] !== 'transcribing' ? shown[1] : voiceLabel(data).replace('🎤 ', ''));
  }

  function normaliseDocumentAttachment(value) {
    if (!value || value.kind !== 'html') return null;
    const url = String(value.url || '');
    if (!/^\/files\/[0-9a-f]{32}$/.test(url)) return null;
    return {
      kind: 'html',
      url,
      name: String(value.name || 'document.html'),
      bytes: Math.max(0, Number(value.bytes || 0))
    };
  }

  function formatDocumentSize(bytes) {
    const value = Math.max(0, Number(bytes || 0));
    if (value >= 1024 * 1024) return (value / (1024 * 1024)).toFixed(value >= 10 * 1024 * 1024 ? 0 : 1) + ' MB';
    return Math.max(1, Math.ceil(value / 1024)) + ' KB';
  }

  function markDocumentExpired(card, openButton, status) {
    card.classList.add('expired');
    openButton.disabled = true;
    status.textContent = 'expired';
  }

  async function documentIsAvailable(card, openButton, status, url) {
    try {
      const response = await fetch(url, {method: 'HEAD'});
      if (response.status === 404) {
        markDocumentExpired(card, openButton, status);
        return false;
      }
      if (!response.ok) throw new Error('document unavailable');
      status.textContent = '';
      return true;
    } catch (_) {
      status.textContent = 'unavailable';
      return false;
    }
  }

  function openDocumentViewer(attachmentValue, returnFocus) {
    const attachment = normaliseDocumentAttachment(attachmentValue);
    if (!attachment) return;
    documentViewerReturnFocus = returnFocus;
    documentViewerTitle.textContent = attachment.name;
    documentViewerFrame.textContent = '';
    const frame = document.createElement('iframe');
    frame.setAttribute('title', attachment.name);
    frame.setAttribute('sandbox', 'allow-scripts');
    frame.setAttribute('referrerpolicy', 'no-referrer');
    frame.setAttribute('src', attachment.url);
    documentViewerFrame.append(frame);
    documentViewer.hidden = false;
    documentViewerClose.focus();
  }

  function closeDocumentViewer() {
    if (documentViewer.hidden) return;
    documentViewer.hidden = true;
    documentViewerFrame.textContent = '';
    const returnFocus = documentViewerReturnFocus;
    documentViewerReturnFocus = null;
    if (returnFocus && returnFocus.focus) returnFocus.focus();
  }

  function createDocumentCard(attachmentValue) {
    const attachment = normaliseDocumentAttachment(attachmentValue);
    if (!attachment) return null;
    const card = document.createElement('section');
    card.className = 'doc-card';
    const icon = document.createElement('span');
    icon.className = 'doc-icon';
    icon.setAttribute('aria-hidden', 'true');
    icon.textContent = '📄';
    const details = document.createElement('div');
    details.className = 'doc-details';
    const name = document.createElement('div');
    name.className = 'doc-name';
    name.textContent = attachment.name;
    const size = document.createElement('div');
    size.className = 'doc-size';
    size.textContent = formatDocumentSize(attachment.bytes);
    const status = document.createElement('div');
    status.className = 'doc-status';
    status.setAttribute('aria-live', 'polite');
    const actions = document.createElement('div');
    actions.className = 'doc-actions';
    const openButton = document.createElement('button');
    openButton.type = 'button';
    openButton.textContent = 'Open';
    openButton.addEventListener('click', async () => {
      if (await documentIsAvailable(card, openButton, status, attachment.url)) {
        openDocumentViewer(attachment, openButton);
      }
    });
    actions.append(openButton);
    details.append(name, size, actions, status);
    card.append(icon, details);
    return card;
  }

  function announceDocumentReceived(data) {
    const attachment = normaliseDocumentAttachment(data.attachment);
    const messageID = Number(data.message_id || 0);
    if (!attachment || data.replay || currentView !== 'drive' || announcedDocumentMessageIDs.has(messageID)) return;
    announcedDocumentMessageIDs.add(messageID);
    localNotice('document');
  }

  function transcriptFoldParts(text) {
    if (text.length <= TRANSCRIPT_FOLD_THRESHOLD) return null;
    const lines = text.replace(/\r\n?/g, '\n').split('\n');
    if (lines.length >= 4) {
      return {
        head: lines.slice(0, 2).join('\n'),
        middle: lines.slice(2, -1).join('\n'),
        tail: lines[lines.length - 1]
      };
    }
    let headEnd = text.lastIndexOf(' ', TRANSCRIPT_FOLD_LINE_CHARS * 2);
    if (headEnd < TRANSCRIPT_FOLD_LINE_CHARS) headEnd = TRANSCRIPT_FOLD_LINE_CHARS * 2;
    let tailStart = text.indexOf(' ', text.length - TRANSCRIPT_FOLD_LINE_CHARS);
    if (tailStart <= headEnd) tailStart = text.length - TRANSCRIPT_FOLD_LINE_CHARS;
    return {
      head: text.slice(0, headEnd).trimEnd(),
      middle: text.slice(headEnd, tailStart).trim(),
      tail: text.slice(tailStart).trimStart()
    };
  }

  function renderVoiceTranscript(node, text) {
    node.textContent = '';
    const parts = transcriptFoldParts(text);
    if (!parts || !parts.middle) {
      node.textContent = text;
      return;
    }
    const head = document.createElement('div');
    head.className = 'transcript-part';
    head.textContent = parts.head;
    const toggle = document.createElement('button');
    toggle.className = 'transcript-fold';
    toggle.type = 'button';
    toggle.setAttribute('aria-expanded', 'false');
    toggle.textContent = '✂ ⋯ ✂';
    const middle = document.createElement('div');
    middle.className = 'transcript-middle transcript-part';
    middle.setAttribute('aria-hidden', 'true');
    middle.textContent = parts.middle;
    const tail = document.createElement('div');
    tail.className = 'transcript-part';
    tail.textContent = parts.tail;
    toggle.addEventListener('click', () => {
      const expanding = toggle.getAttribute('aria-expanded') !== 'true';
      toggle.setAttribute('aria-expanded', String(expanding));
      middle.setAttribute('aria-hidden', String(!expanding));
      if (expanding) {
        middle.classList.add('expanded');
        middle.style.maxHeight = middle.scrollHeight + 'px';
      } else {
        middle.style.maxHeight = middle.scrollHeight + 'px';
        requestAnimationFrame(() => {
          middle.classList.remove('expanded');
          middle.style.maxHeight = '0px';
        });
      }
    });
    node.append(head, toggle, middle, tail);
  }

  function rowKey(kind, id) {
    if (kind === 'mine') return 'mine:' + id;
    if (kind === 'status') return 'status:' + id;
    return 'agent:' + id;
  }

  function addMessage(kind, data, deliveryText, options) {
    const settings = options || {};
    const wasAtBottom = isNearMessageBottom();
    const id = Number(data.message_id || 0);
    const key = rowKey(kind, id);
    if (id && rows.has(key)) return rows.get(key);
    const row = document.createElement('article');
    row.className = 'message ' + (kind === 'mine' ? 'mine' : kind === 'status' ? 'status' : 'agent');
    const body = document.createElement('div');
    body.className = 'body';
    if (kind === 'agent') renderText(body, data.text || '');
    else if (kind !== 'mine' || !data.voice) renderLiteral(body, data.text || '');
    const documentAttachment = kind === 'agent' ? normaliseDocumentAttachment(data.attachment) : null;
    if (documentAttachment) body.append(createDocumentCard(documentAttachment));
    const meta = document.createElement('div');
    meta.className = 'meta';
    const timestamp = document.createElement('time');
    timestamp.textContent = new Date(data.timestamp || Date.now()).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit'});
    meta.append(timestamp);
    if (deliveryText) {
      const delivery = document.createElement('span');
      delivery.className = 'delivery';
      delivery.textContent = deliveryText;
      meta.append(delivery);
      row.delivery = delivery;
    }
    if (kind === 'agent' && id && String(data.text || '')) meta.append(createMessageAudioButton(id));
    row.append(body, meta);
    row.bodyNode = body;
    row.metaNode = meta;
    row.replyText = String(data.text || '');
    row.attachment = documentAttachment;
    if (kind === 'mine' && data.voice) updateVoiceRow(row, data);
    if (settings.before) messageList.insertBefore(row, settings.before);
    else messageList.append(row);
    if (kind === 'agent') updateDriveReply(data.text || '', id, documentAttachment);
    if (kind === 'mine' && data.voice) showVoiceInDrive(id, row.voiceData);
    if (id) {
      row.dataset.messageId = String(id);
      rows.set(key, row);
    }
    if (settings.history) row.dataset.historyEntry = 'true';
    if (!settings.quiet) finishAppendedMessage(wasAtBottom, settings.forceScroll);
    return row;
  }

  function rememberFreshReplay(kind, data) {
    freshReplayEvents.push({kind, data: Object.assign({}, data)});
    scheduleFreshHistoryFinish();
  }

  function scheduleFreshHistoryFinish() {
    window.clearTimeout(freshReplayTimer);
    freshReplayTimer = window.setTimeout(finishFreshHistory, HISTORY_REPLAY_SETTLE_MS);
  }

  function reconcileFreshHistory() {
    freshReplayEvents.forEach(event => {
      let kind = event.kind;
      const data = event.data;
      if (kind === 'edit') kind = data.voice ? 'mine' : 'agent';
      const id = Number(data.message_id || 0);
      const key = rowKey(kind, id);
      let entry = id ? replayHistoryByKey.get(key) : null;
      if (!entry) {
        entry = {kind, data: Object.assign({}, data)};
        replayHistoryEntries.push(entry);
        if (id) replayHistoryByKey.set(key, entry);
      } else {
        entry.data = mergeEntryData(kind, entry.data, data);
      }
    });
  }

  function updateDriveFromFreshHistory() {
    for (let index = replayHistoryEntries.length - 1; index >= 0; index -= 1) {
      const entry = replayHistoryEntries[index];
      if (!lastReplyMessageID && entry.kind === 'agent') {
        updateDriveReply(entry.data.text || '', entry.data.message_id, entry.data.attachment);
      }
      if (!lastTranscriptText && entry.kind === 'mine' && entry.data.voice) {
        const duration = Number(entry.data.duration_seconds || 0);
        lastTranscriptMessageID = Number(entry.data.message_id || 0);
        setDriveTranscript(entry.data.text ? String(entry.data.text) : 'Voice note' + (duration > 0 ? ' · ' + formatDuration(duration) : ''));
      }
      if (lastReplyMessageID && lastTranscriptText) break;
    }
  }

  function finishFreshHistory() {
    if (!freshHistoryPending) return;
    freshHistoryPending = false;
    window.clearTimeout(freshReplayTimer);
    reconcileFreshHistory();
    updateDriveFromFreshHistory();
    replayHistoryVisibleStart = Math.max(0, replayHistoryEntries.length - HISTORY_PAGE_SIZE);
    replayHistoryEntries.slice(replayHistoryVisibleStart).forEach(entry => {
      addMessage(entry.kind, entry.data, ownDelivery(entry.kind, entry.data), {quiet: true, history: true});
    });
    loadEarlierButton.hidden = replayHistoryVisibleStart === 0;
    messages.scrollTop = messages.scrollHeight;
    newMessagesButton.hidden = true;
    requestAnimationFrame(() => {
      messages.scrollTop = messages.scrollHeight;
      chatView.classList.add('history-ready');
    });
  }

  function loadEarlierHistory() {
    if (loadingEarlier || replayHistoryVisibleStart === 0) return;
    loadingEarlier = true;
    const oldHeight = messages.scrollHeight;
    const oldTop = messages.scrollTop;
    const nextStart = Math.max(0, replayHistoryVisibleStart - HISTORY_PAGE_SIZE);
    const firstVisible = messageList.querySelector('[data-history-entry="true"]');
    replayHistoryEntries.slice(nextStart, replayHistoryVisibleStart).forEach(entry => {
      addMessage(entry.kind, entry.data, ownDelivery(entry.kind, entry.data), {
        quiet: true, history: true, before: firstVisible
      });
    });
    replayHistoryVisibleStart = nextStart;
    loadEarlierButton.hidden = replayHistoryVisibleStart === 0;
    messages.scrollTop = oldTop + messages.scrollHeight - oldHeight;
    loadingEarlier = false;
  }

  function updateHiddenReplayEntry(kind, data) {
    const id = Number(data.message_id || 0);
    const entry = replayHistoryByKey.get(rowKey(kind, id));
    if (!entry) return false;
    entry.data = mergeEntryData(kind, entry.data, data);
    return true;
  }

  // ownDelivery is the delivery note under a row C3 took: "sent" for the
  // operator's own, none for a part of a recording that was not sent.
  function ownDelivery(kind, data) {
    return kind === 'mine' && !data.unsent ? 'sent' : '';
  }

  // mergeEntryData folds an edit into a history entry, a voice note's as its row would.
  function mergeEntryData(kind, known, change) {
    return kind === 'mine' && change.voice ? mergeVoiceData(known, change) : Object.assign({}, known, change);
  }

  function setDelivery(row, text, state) {
    if (!row.delivery) return;
    row.delivery.textContent = text;
    row.delivery.className = 'delivery ' + (state || '');
  }

  function recordMessageID(row, kind, id) {
    if (!id) return;
    const early = rows.get(rowKey(kind, id)); // drawn by a transcript that came before the note had its number
    if (early && early !== row && early.voiceData) {
      updateVoiceRow(row, {text: early.voiceData.text, voice_status: early.voiceData.voice_status, isSending: false});
      early.remove();
    }
    row.dataset.messageId = String(id);
    rows.set(rowKey(kind, id), row);
  }

  function clientID() {
    if (crypto.randomUUID) return crypto.randomUUID();
    const values = crypto.getRandomValues(new Uint32Array(4));
    return Array.from(values, value => value.toString(16)).join('-');
  }

  async function deliver(pending) {
    setDelivery(pending.row, pending.attempt ? 'not delivered — retrying' : 'sending', pending.attempt ? 'retrying' : '');
    try {
      const controller = new AbortController();
      const timeout = window.setTimeout(() => controller.abort(), 15000);
      let response;
      try {
        response = await fetch('/send', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({text: pending.text, client_id: pending.clientID}),
          signal: controller.signal
        });
      } finally {
        window.clearTimeout(timeout);
      }
      if (response.status === 202) {
        const result = await response.json();
        const id = Number(result.message_id || 0);
        recordMessageID(pending.row, 'mine', id);
        pendingRows.delete(pending.clientID);
        setDelivery(pending.row, 'sent', '');
        return;
      }
      if (response.status === 503) throw new Error('retry');
      let reason = 'request failed';
      try {
        const result = await response.json();
        if (result.error) reason = result.error;
      } catch (_) {
        if (response.status === 401) reason = 'sign in again';
      }
      pendingRows.delete(pending.clientID);
      setDelivery(pending.row, 'not sent — ' + reason, 'failed');
      return;
    } catch (_) {
      pending.attempt += 1;
      const delay = Math.min(30000, 2000 * Math.pow(2, pending.attempt - 1));
      setDelivery(pending.row, 'not delivered — retrying', 'retrying');
      window.setTimeout(() => deliver(pending), delay);
    }
  }

  function finishVoiceUpload() {
    if (recording || recordingStarting || voiceUploads.size) return;
    micButton.disabled = false;
    micButton.setAttribute('aria-pressed', 'false');
    micButton.textContent = '🎤';
  }

  function settleVoiceUpload(pending) {
    if (pending.settled) return false;
    pending.settled = true;
    voiceUploads.delete(pending);
    return true;
  }

  // keepAsDraft marks a note C3 couldn't take through a fault of its own (no
  // ffmpeg, a full disk) to become the draft when it fails, for Resend. False
  // when it can't: a part of a longer recording, or another draft in the slot.
  function keepAsDraft(pending) {
    if (pending.place && pending.place.segment || driveDraft && driveDraft.clientID !== pending.clientID) return false;
    pending.fromDraft = pending.fromDraft || {
      blob: pending.blob,
      mimeType: pending.mimeType,
      duration: Number(pending.row.voiceData.duration_seconds || 0),
      clientID: pending.clientID,
      source: pending.drive ? 'drive' : 'chat'
    };
    return true;
  }

  function failVoiceUpload(pending, reason) {
    if (!settleVoiceUpload(pending)) return;
    if (pending.fromDraft && (!driveDraft || driveDraft.clientID === pending.fromDraft.clientID)) keepDriveDraft(pending.fromDraft, false);
    pendingRows.delete(pending.clientID);
    setDelivery(pending.row, 'not sent — ' + reason, 'failed');
    if (pending.place && pending.place.segment) sendUnsentPart(pending.place, 'refused', pending.row);
    finishVoiceUpload();
    if (pending.drive) {
      resetReplyTracking();
      setState('idle');
      localNotice('error');
    }
  }

  async function deliverVoice(pending) {
    if (pending.settled) return;
    voiceUploads.add(pending);
    setDelivery(pending.row, pending.attempt ? 'not delivered — retrying' : 'sending', pending.attempt ? 'retrying' : '');
    if (!recording && !recordingStarting) {
      micButton.disabled = true;
      micButton.setAttribute('aria-pressed', 'false');
      micButton.textContent = 'uploading…';
    }
    const controller = new AbortController();
    pending.controller = controller;
    const attemptTimeout = window.setTimeout(() => controller.abort(), 60000);
    try {
      const response = await fetch('/voice-note', {
        method: 'POST',
        headers: Object.assign({'Content-Type': pending.mimeType, 'X-Client-Id': pending.clientID}, voicePartHeaders(pending.place)),
        body: pending.blob,
        signal: controller.signal
      });
      if (response.status === 202) {
        const result = await response.json();
        if (!settleVoiceUpload(pending)) return;
        const messageID = Number(result.message_id || 0);
        recordMessageID(pending.row, 'mine', messageID);
        pendingRows.delete(pending.clientID);
        setDelivery(pending.row, 'sent', '');
        updateVoiceRow(pending.row, {isSending: false});
        finishVoiceUpload();
        if (pending.fromDraft && (!driveDraft || driveDraft.clientID === pending.fromDraft.clientID)) {
          deleteStoredDriveDraft().catch(error => console.error('web: drive draft delete after send failed', error));
        }
        if (pending.drive) driveUploadAccepted(pending.clientID, messageID);
        return;
      }
      if (response.status === 503) throw new Error('retry');
      let reason = 'request failed';
      try {
        const result = await response.json();
        if (result.error) reason = result.error;
      } catch (_) {
        if (response.status === 401) reason = 'sign in again';
      }
      if (response.status >= 500) {
        const stored = await readStoredDriveDraft().catch(() => null); // all tabs share one place for a draft
        if (stored && stored.clientID !== pending.clientID || !keepAsDraft(pending)) throw new Error('retry');
        reason += '; saved as draft';
      }
      failVoiceUpload(pending, reason);
    } catch (_) {
      if (pending.settled) return;
      pending.attempt += 1;
      const delay = Math.min(30000, 2000 * Math.pow(2, pending.attempt - 1));
      setDelivery(pending.row, 'not delivered — retrying', 'retrying');
      window.setTimeout(() => deliverVoice(pending), delay);
    } finally {
      window.clearTimeout(attemptTimeout);
      if (pending.controller === controller) pending.controller = null;
    }
  }

  // voicePartHeaders are a part's place in a longer recording, as /voice-note reads them.
  function voicePartHeaders(place) {
    const headers = {};
    if (place && place.segment) headers['X-Voice-Segment'] = String(place.segment);
    if (place && place.has_more) headers['X-Voice-More'] = '1';
    return headers;
  }

  // sendUnsentPart tells the session that part `place` of a recording never
  // reached it (cancelled, or refused by C3), so every numbered part arrives. A
  // lost connection or 503 is retried with the same client id. row, when
  // given, is the refused part's own row, which then says so.
  async function sendUnsentPart(place, reason, row) {
    const id = clientID();
    pendingRows.set(id, row);
    const headers = Object.assign({'Content-Type': 'audio/webm', 'X-Client-Id': id, 'X-Voice-Unsent': reason}, voicePartHeaders(place));
    for (let attempt = 0; ; attempt += 1) {
      const response = await fetch('/voice-note', {method: 'POST', headers, body: ''}).catch(() => null);
      if (response && response.status === 202) {
        const result = await response.json().catch(() => ({}));
        if (row) {
          recordMessageID(row, 'mine', Number(result.message_id || 0));
          updateVoiceRow(row, {unsent: reason, isSending: false});
        }
        break;
      }
      if (response && response.status !== 503) break;
      await new Promise(resolve => window.setTimeout(resolve, Math.min(30000, 2000 * Math.pow(2, attempt))));
    }
    pendingRows.delete(id);
  }

  let recording;
  let recordingStarting = false;

  function hasUnsentWork() {
    return !isLoggedOut && unsentWork({
      recording: Boolean(recording && recording.recorder.state !== 'inactive'),
      recordingStarting,
      pendingCount: pendingRows.size,
      undurableDraft: Boolean(driveDraft && !driveDraftDurable),
      draftWriteInFlight: driveDraftWriteInFlight > 0
    });
  }

  function preserveUnreleasedRecordingAsDraft(announce) {
    const notice = announce ? 'draft-saved' : '';
    if (recording && recording.recorder.state !== 'inactive') {
      if (!recording.saveAsDraft) stopRecording(false, false, notice, true);
      return true;
    }
    if (recordingStarting) {
      preserveRecordingWhenStarted = notice || 'quiet';
      return true;
    }
    return false;
  }

  function recorderMimeType() {
    const choices = ['audio/webm;codecs=opus', 'audio/webm', 'audio/mp4'];
    if (!MediaRecorder.isTypeSupported) return '';
    return choices.find(type => MediaRecorder.isTypeSupported(type)) || '';
  }

  function recordingMilliseconds(capture) {
    return capture ? Math.max(0, performance.now() - capture.started) : 0;
  }

  function stopRecording(discard, refuse, cancelNotice, saveAsDraft) {
    if (!recording || recording.recorder.state === 'inactive') return;
    recording.discard = Boolean(discard);
    recording.refuse = Boolean(refuse);
    recording.cancelNotice = cancelNotice || '';
    // Once a part has gone out the recording can't become a draft: the rest goes out as its last part.
    recording.saveAsDraft = Boolean(saveAsDraft) && recording.segment === 1;
    if (recording.source === 'drive') setDriveLocked(false);
    window.clearInterval(recording.rotation);
    window.clearInterval(recording.clock);
    recording.recorder.stop();
    micButton.setAttribute('aria-pressed', 'false');
    micButton.disabled = true;
    micButton.textContent = 'uploading…';
    if (recording.source === 'drive' && !recording.discard && !recording.refuse && !recording.saveAsDraft) setState('sending');
  }

  async function startRecording(source) {
    if (recordingStarting) return;
    const recordingSource = source === 'drive' ? 'drive' : 'chat';
    recordingStarting = true;
    if (recordingSource === 'drive') setState('recording');
    micButton.disabled = true;
    setVoiceStatus('');
    let stream;
    try {
      stream = await navigator.mediaDevices.getUserMedia({audio: {
        echoCancellation: true,
        noiseSuppression: true,
        autoGainControl: true
      }});
      const capture = {stream, mimeType: recorderMimeType(), started: performance.now(), segment: 1, failed: false, source: recordingSource, discard: false, refuse: false, saveAsDraft: false};
      startRecordingPart(capture);
      recording = capture;
      // Chromium ends the track without stopping MediaRecorder if the mic is lost.
      const track = stream.getAudioTracks()[0];
      if (track) track.addEventListener('ended', () => {
        if (recording === capture) stopRecording(false, capture.source === 'drive' && driveIsHeld());
      }, {once: true});
      recordingStarting = false;
      micButton.disabled = false;
      micButton.setAttribute('aria-pressed', 'true');
      micButton.textContent = '● 0:00';
      if (capture.source === 'drive') setState('recording');
      capture.clock = window.setInterval(() => {
        if (recording === capture) micButton.textContent = recordingClock(capture);
      }, 250);
      capture.rotation = window.setInterval(() => sendRecordingPart(capture), VOICE_PART_MS);
      if (preserveRecordingWhenStarted) {
        const notice = preserveRecordingWhenStarted === 'draft-saved' ? 'draft-saved' : '';
        preserveRecordingWhenStarted = '';
        window.setTimeout(() => stopRecording(false, false, notice, true), 0);
      } else if (capture.source === 'drive' && drivePendingRecordingAction) {
        const action = drivePendingRecordingAction;
        drivePendingRecordingAction = '';
        window.setTimeout(() => stopRecording(action === 'cancel-locked', action === 'refuse', action === 'cancel-locked' ? 'recording-cancelled' : ''), 0);
      }
    } catch (_) {
      if (stream) stream.getTracks().forEach(track => track.stop());
      recording = null;
      recordingStarting = false;
      finishVoiceUpload();
      setVoiceStatus('microphone unavailable — check browser permission', 5000);
      drivePendingRecordingAction = '';
      preserveRecordingWhenStarted = '';
      if (recordingSource === 'drive') setState('idle');
      if (recordingSource === 'drive') setDriveLocked(false);
    }
  }

  // recordingClock is the mic button while it records: the whole recording's
  // time, and once it has gone out in parts, the part it is on.
  function recordingClock(capture) {
    const clock = '● ' + formatDuration((performance.now() - capture.started) / 1000);
    return capture.segment > 1 ? clock + ' · part ' + capture.segment : clock;
  }

  // startRecordingPart records the capture's next part on its stream. When a
  // part's recorder stops, its audio goes out as a numbered part if a later
  // part has taken over (sendRecordingPart), or else it ends the recording.
  function startRecordingPart(capture) {
    const recorder = capture.mimeType ? new MediaRecorder(capture.stream, {mimeType: capture.mimeType}) : new MediaRecorder(capture.stream);
    const part = {recorder, chunks: [], segment: capture.segment, started: performance.now(), isContinued: false};
    recorder.addEventListener('dataavailable', event => {
      if (event.data && event.data.size) part.chunks.push(event.data);
    });
    recorder.addEventListener('stop', () => {
      if (part.isContinued) uploadRecordingPart(capture, part, true);
      else finishRecording(capture, part);
    }, {once: true});
    recorder.addEventListener('error', () => failRecordingPart(capture, part), {once: true});
    recorder.start(MEDIA_RECORDER_TIMESLICE_MS);
    capture.recorder = recorder;
    capture.part = part;
  }

  // sendRecordingPart sends the recording so far as part N, more to follow,
  // and records on as part N+1: the next part starts before this one stops,
  // so no word falls between them.
  function sendRecordingPart(capture) {
    const ended = capture.part;
    if (recording !== capture || ended.recorder.state === 'inactive') return;
    capture.segment += 1;
    try {
      startRecordingPart(capture);
    } catch (_) {
      capture.segment -= 1; // no recorder for another part: what was heard goes out as the last part
      stopRecording(false, capture.source === 'drive' && driveIsHeld());
      return;
    }
    ended.isContinued = true;
    ended.recorder.stop();
    micButton.textContent = recordingClock(capture);
  }

  // uploadRecordingPart sends one part of a recording: a numbered part once
  // the recording is longer than one, else the whole note.
  function uploadRecordingPart(capture, part, hasMore) {
    const mimeType = part.recorder.mimeType || (part.chunks[0] && part.chunks[0].type) || 'audio/webm';
    const blob = new Blob(part.chunks, {type: mimeType});
    const place = hasMore || part.segment > 1 ? {segment: part.segment, has_more: hasMore} : null;
    const row = addMessage('mine', Object.assign({
      voice: true, duration_seconds: (performance.now() - part.started) / 1000, timestamp: new Date().toISOString(), isSending: true
    }, place), 'sending', {forceScroll: true});
    const id = clientID();
    pendingRows.set(id, row);
    const isDrive = capture.source === 'drive' && !hasMore;
    if (isDrive) {
      resetReplyTracking();
      awaitingClientID = id;
    }
    deliverVoice({blob, mimeType, clientID: id, row, attempt: 0, drive: isDrive, place});
  }

  // finishRecording ends a recording once its current part's recorder stops:
  // as a draft, cancelled, too short, or sent as its last part (the whole note
  // when it never went out in parts). A recording that has sent a part always
  // ends with a last part the session sees: its audio, or a line that it was
  // not sent.
  function finishRecording(capture, part) {
    if (capture.isFinished) return;
    capture.isFinished = true;
    if (recording === capture) recording = null;
    window.clearInterval(capture.rotation);
    window.clearInterval(capture.clock);
    capture.stream.getTracks().forEach(track => track.stop());
    if (capture.failed) {
      finishVoiceUpload();
      setVoiceStatus('microphone recording failed', 4000);
      if (capture.source === 'drive') setState('idle');
      if (capture.source === 'drive') setDriveLocked(false);
      return;
    }
    const milliseconds = recordingMilliseconds(capture);
    if (capture.saveAsDraft) {
      finishVoiceUpload();
      if (capture.source === 'drive') {
        setState('idle');
        setDriveTranscript('saved as draft');
      }
      const actualType = part.recorder.mimeType || (part.chunks[0] && part.chunks[0].type) || 'audio/webm';
      const blob = new Blob(part.chunks, {type: actualType});
      if (blob.size) {
        keepDriveDraft({
          blob,
          mimeType: actualType,
          duration: milliseconds / 1000,
          clientID: clientID(),
          source: capture.source
        }, capture.cancelNotice === 'draft-saved');
      } else {
        setVoiceStatus('could not save recording draft', 4000);
        localNotice('error');
      }
      return;
    }
    if (capture.discard || capture.refuse) {
      if (capture.segment > 1) {
        sendUnsentPart({segment: capture.segment, has_more: false}, 'cancelled', null);
        setVoiceStatus('Recording cancelled after part ' + (capture.segment - 1) + '.', 4000);
      }
      finishVoiceUpload();
      if (capture.source === 'drive') {
        setState('idle');
        setDriveTranscript(capture.discard ? 'cancelled' : 'send refused');
        localNotice(capture.discard ? capture.cancelNotice || 'recording-cancelled' : 'send-refused');
      }
      return;
    }
    if (capture.segment === 1 && milliseconds < 400) {
      finishVoiceUpload();
      setVoiceStatus('too short', 3000);
      if (capture.source === 'drive') setState('idle');
      return;
    }
    uploadRecordingPart(capture, part, false);
  }

  // failRecordingPart: the recorder failed. A recording that never went out in
  // parts is lost, as before; one that has ends with what it heard as its last
  // part. A failure of a part already handed on leaves that part's upload be.
  function failRecordingPart(capture, part) {
    if (part !== capture.part) return;
    if (capture.segment === 1) capture.failed = true;
    if (part.recorder.state !== 'inactive') part.recorder.stop();
    else finishRecording(capture, part);
  }

  micButton.addEventListener('click', () => {
    if (recording) stopRecording();
    else if (!recordingStarting) startRecording('chat');
  });

  if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia || !window.MediaRecorder) {
    micButton.hidden = true;
    setVoiceStatus('Voice notes need the HTTPS link.');
  }

  composer.addEventListener('submit', event => {
    event.preventDefault();
    const text = input.value;
    if (!text.trim()) return;
    const row = addMessage('mine', {text, timestamp: new Date().toISOString()}, 'sending', {forceScroll: true});
    const id = clientID();
    pendingRows.set(id, row);
    input.value = '';
    counter.hidden = true;
    counter.textContent = '';
    input.focus({preventScroll: true});
    scrollBottom();
    deliver({text, clientID: id, row, attempt: 0});
  });

  input.addEventListener('input', () => {
    const length = input.value.length;
    counter.hidden = length <= 15000;
    counter.textContent = length + ' / 16000';
  });

  input.addEventListener('keydown', event => {
    // Enter sends and Shift+Enter breaks the line on a physical keyboard; touch devices keep
    // Enter as a newline (no reliable Shift there) and send with the button.
    if (event.key !== 'Enter' || event.shiftKey || event.isComposing) return;
    if (window.matchMedia('(pointer: coarse)').matches) return;
    event.preventDefault();
    if (input.value.trim()) composer.requestSubmit();
  });

  function renderOwn(data) {
    ownMessageIDs.add(Number(data.message_id || 0));
    const pending = pendingRows.get(data.client_id || '');
    if (pending) {
      recordMessageID(pending, 'mine', Number(data.message_id || 0));
      pendingRows.delete(data.client_id);
      if (data.voice) {
        const change = Object.assign({}, data, {isSending: false});
        if (!Number(data.duration_seconds || 0)) delete change.duration_seconds;
        if (!data.text) delete change.text;
        updateVoiceRow(pending, change);
        showVoiceInDrive(Number(data.message_id || 0), pending.voiceData);
      }
      if (!data.unsent) setDelivery(pending, 'sent', '');
      return pending;
    }
    return addMessage('mine', data, ownDelivery('mine', data));
  }

  const player = document.createElement('audio');
  player.preload = 'auto';
  player.hidden = true;
  document.body.append(player);
  const audioQueue = [];
  const audioHistory = [];
  const ignoredAudioReplyIDs = [];
  let currentAudio;
  let voiceEnabled = false;
  let audioUnlocked = false;
  let unlockingAudio = false;
  let audioContext;
  let suppressPlaybackPauseUntil = 0;
  let awaitingClientID = '';
  let awaitingMessageID = 0;
  const ownMessageIDs = new Set(); // the operator's messages the stream has brought
  let activeReplyID = 0;
  let replyTimer;
  let audioWaitTimer;
  let wakeLockSentinel;
  let wakeLockRequesting = false;

  function updateVoiceButton() {
    voiceButton.textContent = voiceEnabled ? '🔊' : '🔇';
    voiceButton.setAttribute('aria-pressed', String(voiceEnabled));
    renderDrive();
  }

  function updateReplayButtons() {
    const disabled = !lastReplyMessageID || !lastReplyHasSpeech;
    replayAudioButton.disabled = disabled;
    driveReplayButton.disabled = disabled;
  }

  function createMessageAudioButton(messageID) {
    const button = document.createElement('button');
    button.className = 'message-audio';
    button.type = 'button';
    button.dataset.audioMessageId = String(messageID);
    let buttons = messageAudioButtons.get(messageID);
    if (!buttons) {
      buttons = new Set();
      messageAudioButtons.set(messageID, buttons);
    }
    buttons.add(button);
    button.addEventListener('click', event => {
      event.stopPropagation();
      playMessageAudio(messageID, true, true);
    });
    updateMessageAudioButton(button, messageID);
    return button;
  }

  function updateMessageAudioButton(button, messageID) {
    const playing = currentAudio && Number(currentAudio.message_id || 0) === messageID && !player.paused;
    const pending = pendingSpeakReplyIDs.has(messageID);
    button.textContent = pending ? '…' : playing ? '⏸' : '▶';
    button.setAttribute('aria-label', pending ? 'Preparing spoken reply' : playing ? 'Stop spoken reply' : 'Play spoken reply');
    button.setAttribute('aria-busy', String(pending));
  }

  function updateMessageAudioButtons() {
    messageAudioButtons.forEach((buttons, messageID) => {
      buttons.forEach(button => updateMessageAudioButton(button, messageID));
    });
    if (lastReplyMessageID) updateMessageAudioButton(driveReplyPlayButton, lastReplyMessageID);
    updateReplayButtons();
  }

  async function requestSpeakAudio(messageID) {
    if (speakRequests.has(messageID)) return speakRequests.get(messageID);
    pendingSpeakReplyIDs.add(messageID);
    updateMessageAudioButtons();
    const request = (async () => {
      const response = await fetch('/speak', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({message_id: messageID})
      });
      if (!response.ok) throw new Error('speech unavailable');
      const item = await response.json();
      if (Number(item.message_id || 0) !== messageID || !String(item.url || '').startsWith('/audio/')) {
        throw new Error('invalid speech response');
      }
      item.explicit = true;
      item.queuedAt = Date.now();
      return item;
    })();
    speakRequests.set(messageID, request);
    try {
      return await request;
    } finally {
      speakRequests.delete(messageID);
      pendingSpeakReplyIDs.delete(messageID);
      updateMessageAudioButtons();
    }
  }

  function queuedAudioForMessage(messageID) {
    if (currentAudio && Number(currentAudio.message_id || 0) === messageID) return currentAudio;
    return audioQueue.find(item => Number(item.message_id || 0) === messageID) || null;
  }

  function queueMessageAudio(item, replaceCurrent) {
    const messageID = Number(item.message_id || 0);
    for (let index = audioQueue.length - 1; index >= 0; index -= 1) {
      if (Number(audioQueue[index].message_id || 0) === messageID) audioQueue.splice(index, 1);
    }
    if (replaceCurrent) {
      suppressPlaybackPauseUntil = performance.now() + 500;
      player.pause();
      currentAudio = null;
      clearPlayerSource();
      audioQueue.unshift(item);
    } else {
      audioQueue.push(item);
    }
    updateMessageAudioButtons();
    playNext();
  }

  async function playMessageAudio(messageID, replaceCurrent, togglePlaying) {
    if (!messageID) return;
    if (togglePlaying && replaceCurrent && currentAudio && Number(currentAudio.message_id || 0) === messageID && !player.paused) {
      stopPlayback();
      return;
    }
    if (pendingSpeakReplyIDs.has(messageID)) return;
    if (!replaceCurrent && (lastAudioPlayedMessageID >= messageID || queuedAudioForMessage(messageID))) return;
    if (!audioUnlocked && !(await unlockAudio())) return;
    try {
      const item = await requestSpeakAudio(messageID);
      if (!replaceCurrent && (lastAudioPlayedMessageID >= messageID || queuedAudioForMessage(messageID))) return;
      queueMessageAudio(item, replaceCurrent);
    } catch (_) {
      setVoiceStatus('Spoken reply unavailable.', 4000);
      localNotice('error');
    }
  }

  function createAudioContext() {
    if (audioContext) return audioContext;
    const AudioContextClass = window.AudioContext || window.webkitAudioContext;
    if (!AudioContextClass) throw new Error('Web Audio unavailable');
    audioContext = new AudioContextClass();
    audioContext.addEventListener('statechange', resumeAudioContext);
    return audioContext;
  }

  function resumeAudioContext() {
    if (!audioContext || audioContext.state !== 'suspended' || document.visibilityState !== 'visible') return;
    if (!voiceEnabled && state !== 'speaking') return;
    audioContext.resume().catch(() => {});
  }

  function playEarcon(kind) {
    if (!audioContext || state === 'speaking') return;
    audioContext.resume().catch(() => {});
    const tones = kind === 'armed' ? [[EARCON_ARM_HZ, EARCON_ARM_MS]] :
      kind === 'sending' ? [[EARCON_SEND_LOW_HZ, EARCON_SEND_TONE_MS], [EARCON_SEND_HIGH_HZ, EARCON_SEND_TONE_MS]] :
      kind === 'accepted' ? [[990, 70]] :
      kind === 'reply' ? [[560, 90]] :
      kind === 'endspeak' ? [[660, 55], [440, 55]] :
      kind === 'entering' ? [[520, 45], [760, 45]] :
      kind === 'reconnect' ? [[520, 40], [700, 40]] :
      kind === 'leaving' ? [[320, 60, 60], [320, 60]] :
      kind === 'document' ? [[1040, 60]] :
      [[EARCON_ERROR_HZ, EARCON_ERROR_MS]];
    let begins = audioContext.currentTime + 0.01;
    tones.forEach(([frequency, milliseconds, gap]) => {
      const oscillator = audioContext.createOscillator();
      const gain = audioContext.createGain();
      const ends = begins + milliseconds / 1000;
      oscillator.frequency.value = frequency;
      gain.gain.setValueAtTime(0.0001, begins);
      gain.gain.linearRampToValueAtTime(EARCON_GAIN, begins + EARCON_ATTACK_MS / 1000);
      gain.gain.exponentialRampToValueAtTime(0.0001, ends);
      oscillator.connect(gain);
      gain.connect(audioContext.destination);
      oscillator.start(begins);
      oscillator.stop(ends);
      begins = ends + Number(gap || 0) / 1000;
    });
  }

  function preserveVoiceWorkOnHide() {
    if (isLoggedOut) return;
    preserveUnreleasedRecordingAsDraft(false);
  }

  function resetReplyTracking() {
    window.clearTimeout(replyTimer);
    window.clearTimeout(audioWaitTimer);
    replyTimer = null;
    audioWaitTimer = null;
    awaitingClientID = '';
    awaitingMessageID = 0;
    activeReplyID = 0;
  }

  function driveUploadAccepted(id, messageID) {
    if (id !== awaitingClientID || !messageID) return;
    awaitingMessageID = messageID;
    setState('thinking');
    localNotice('sent');
    replyTimer = window.setTimeout(() => {
      if (state !== 'thinking' || activeReplyID) return;
      resetReplyTracking();
      setState('idle');
      localNotice('reply-timeout');
    }, REPLY_TIMEOUT_MS);
  }

  // answersAwaited: the reply is to the awaited message, or names none. One of
  // those that a reconnect replays counts only after the awaited message itself
  // came by: until then it is older than the question.
  function answersAwaited(data) {
    const replyTo = Number(data.reply_to || 0);
    if (replyTo !== 0) return replyTo === awaitingMessageID;
    return !data.replay || ownMessageIDs.has(awaitingMessageID);
  }

  function handleDriveReply(data) {
    if (state !== 'thinking' || !awaitingMessageID || activeReplyID) return;
    if (!answersAwaited(data)) return;
    if (normaliseDocumentAttachment(data.attachment)) {
      resetReplyTracking();
      setState('idle');
      return;
    }
    activeReplyID = Number(data.message_id || 0);
    if (!activeReplyID) return;
    localNotice('reply-ready');
    window.clearTimeout(replyTimer);
    replyTimer = null;
    if (!voiceEnabled || driveMuted) {
      resetReplyTracking();
      setState('idle');
      return;
    }
    refreshAudioWait();
  }

  function refreshAudioWait() {
    if (!activeReplyID || state !== 'thinking') return;
    window.clearTimeout(audioWaitTimer);
    audioWaitTimer = window.setTimeout(() => {
      if (state === 'thinking') setState('idle');
    }, REPLY_AUDIO_WAIT_MS);
  }

  function ignoreAudioReply(messageID) {
    if (!messageID || ignoredAudioReplyIDs.includes(messageID)) return;
    ignoredAudioReplyIDs.push(messageID);
    if (ignoredAudioReplyIDs.length > 20) ignoredAudioReplyIDs.shift();
  }

  function markInterrupted(item) {
    const row = rows.get(rowKey('agent', Number(item && item.message_id || 0)));
    if (!row || row.classList.contains('interrupted')) return;
    row.classList.add('interrupted');
    const label = document.createElement('span');
    label.className = 'interruption';
    label.textContent = '⚠ interrupted';
    row.metaNode.append(label);
  }

  function interruptCurrentReply() {
    if (state !== 'speaking' || !currentAudio) return false;
    const interrupted = currentAudio;
    const messageID = Number(interrupted.message_id || 0);
    markInterrupted(interrupted);
    ignoreAudioReply(messageID);
    for (let index = audioQueue.length - 1; index >= 0; index -= 1) {
      if (Number(audioQueue[index].message_id || 0) === messageID) audioQueue.splice(index, 1);
    }
    if (audioHistory[audioHistory.length - 1] === interrupted) audioHistory.pop();
    updateReplayButtons();
    suppressPlaybackPauseUntil = performance.now() + 500;
    player.pause();
    currentAudio = null;
    clearPlayerSource();
    stopAudioButton.hidden = true;
    updateMessageAudioButtons();
    return true;
  }

  function updateMediaMetadata(item) {
    if (!navigator.mediaSession || !window.MediaMetadata || !item) return;
    const row = rows.get(rowKey('agent', Number(item.message_id || 0)));
    navigator.mediaSession.metadata = new MediaMetadata({
      title: String(row ? row.replyText : '').slice(0, 60),
      artist: 'C3'
    });
  }

  function clearPlayerSource() {
    player.removeAttribute('src');
    player.load();
  }

  function stopPlayback() {
    const wasSpeaking = state === 'speaking';
    suppressPlaybackPauseUntil = performance.now() + 500;
    player.pause();
    currentAudio = null;
    audioQueue.length = 0;
    clearPlayerSource();
    stopAudioButton.hidden = true;
    updateMessageAudioButtons();
    if (currentView === 'drive' && state === 'speaking') setState('idle');
    if (wasSpeaking) localNotice('speaking-end');
  }

  function mutePlaybackNow() {
    if (currentAudio) ignoreAudioReply(Number(currentAudio.message_id || 0));
    if (activeReplyID) ignoreAudioReply(activeReplyID);
    audioQueue.forEach(item => ignoreAudioReply(Number(item.message_id || 0)));
    stopPlayback();
  }

  function playNext() {
    if (currentAudio || !audioQueue.length || unlockingAudio) return;
    const next = audioQueue[0];
    if (!voiceEnabled && !next.explicit) return;
    if (!rows.has(rowKey('agent', Number(next.message_id || 0))) && Date.now() - Number(next.queuedAt || 0) < 2000) {
      window.setTimeout(playNext, 50);
      return;
    }
    currentAudio = audioQueue.shift();
    const playing = currentAudio;
    player.src = playing.url;
    updateMediaMetadata(playing);
    player.play().then(() => {
      if (currentAudio !== playing) return;
      audioUnlocked = true;
      audioHistory.push(playing);
      if (audioHistory.length > 20) audioHistory.shift();
      lastAudioPlayedMessageID = Math.max(lastAudioPlayedMessageID, Number(playing.message_id || 0));
      updateReplayButtons();
      updateMessageAudioButtons();
    }).catch(() => {
      if (currentAudio !== playing) return;
      audioQueue.unshift(playing);
      currentAudio = null;
      audioUnlocked = false;
      setVoiceStatus('Tap 🔊 to unlock spoken replies.');
      updateMessageAudioButtons();
    });
  }

  function replayAt(index) {
    const item = audioHistory[index];
    if (!item) return;
    playMessageAudio(Number(item.message_id || 0), true, false);
  }

  function replayLast() {
    playMessageAudio(lastReplyMessageID, true, false);
  }

  function replayPrevious() {
    const currentID = Number(currentAudio && currentAudio.message_id || lastReplyMessageID || 0);
    for (let index = audioHistory.length - 1; index >= 0; index -= 1) {
      const messageID = Number(audioHistory[index].message_id || 0);
      if (messageID && messageID !== currentID) {
        playMessageAudio(messageID, true, false);
        return;
      }
    }
  }

  async function unlockAudio() {
    unlockingAudio = true;
    player.src = '/audio/unlock';
    try {
      await player.play();
      audioUnlocked = true;
      player.pause();
      clearPlayerSource();
      setVoiceStatus('');
      return true;
    } catch (_) {
      audioUnlocked = false;
      setVoiceStatus('Could not unlock audio playback.', 4000);
      return false;
    } finally {
      unlockingAudio = false;
    }
  }

  async function changeVoicePreference(enabled) {
    if (enabled && !audioUnlocked && !(await unlockAudio())) return false;
    try {
      const response = await fetch('/voice', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({enabled})
      });
      if (!response.ok) throw new Error('preference failed');
      voiceEnabled = enabled;
      updateVoiceButton();
      if (!enabled) {
        stopPlayback();
      } else {
        playNext();
      }
      updateWakeLock();
      return true;
    } catch (_) {
      setVoiceStatus('Could not change spoken replies.', 4000);
      return false;
    }
  }

  voiceButton.addEventListener('click', async () => {
    if (voiceEnabled && !audioUnlocked) {
      if (await unlockAudio()) playNext();
      return;
    }
    const enabled = !voiceEnabled;
    setDriveMuted(!enabled);
    await changeVoicePreference(enabled);
  });

  stopAudioButton.addEventListener('click', stopPlayback);
  replayAudioButton.addEventListener('click', replayLast);
  function enterDriveSpeaking() {
    const wasSpeaking = state === 'speaking';
    window.clearTimeout(audioWaitTimer);
    audioWaitTimer = null;
    setState('speaking');
    if (!wasSpeaking) localNotice('speaking-start');
  }

  player.addEventListener('play', () => {
    if (unlockingAudio) return;
    stopAudioButton.hidden = false;
    updateMessageAudioButtons();
    if (currentView === 'drive') enterDriveSpeaking();
  });
  player.addEventListener('pause', () => {
    if (unlockingAudio || performance.now() < suppressPlaybackPauseUntil) return;
    stopAudioButton.hidden = true;
    updateMessageAudioButtons();
    if (currentView === 'drive' && state === 'speaking') {
      setState('idle');
      localNotice('speaking-end');
    }
  });

  function finishPlayback() {
    if (unlockingAudio) return;
    const wasSpeaking = state === 'speaking';
    currentAudio = null;
    stopAudioButton.hidden = true;
    clearPlayerSource();
    updateMessageAudioButtons();
    if (audioQueue.length) {
      playNext();
    } else if (currentView === 'drive') {
      setState('idle');
      if (wasSpeaking) localNotice('speaking-end');
    }
  }

  player.addEventListener('ended', finishPlayback);
  player.addEventListener('error', finishPlayback);

  if (navigator.mediaSession) {
    const actions = {
      play: () => currentAudio ? player.play() : replayLast(),
      pause: stopPlayback,
      stop: stopPlayback,
      nexttrack: replayLast,
      previoustrack: replayPrevious
    };
    Object.entries(actions).forEach(([name, handler]) => {
      try { navigator.mediaSession.setActionHandler(name, handler); } catch (_) {}
    });
  }

  function wantsWakeLock() {
    return currentView === 'drive' || voiceEnabled;
  }

  async function requestWakeLock() {
    if (!navigator.wakeLock || wakeLockSentinel || wakeLockRequesting || !wantsWakeLock() || document.visibilityState !== 'visible') return;
    wakeLockRequesting = true;
    try {
      const sentinel = await navigator.wakeLock.request('screen');
      wakeLockSentinel = sentinel;
      sentinel.addEventListener('release', () => {
        if (wakeLockSentinel === sentinel) wakeLockSentinel = null;
        if (wantsWakeLock() && document.visibilityState === 'visible') window.setTimeout(requestWakeLock, 0);
      }, {once: true});
    } catch (_) {
    } finally {
      wakeLockRequesting = false;
    }
  }

  function updateWakeLock() {
    if (wantsWakeLock()) {
      requestWakeLock();
    } else if (wakeLockSentinel) {
      const sentinel = wakeLockSentinel;
      wakeLockSentinel = null;
      sentinel.release().catch(() => {});
    }
  }

  function connect() {
    setConnection('reconnecting…', '');
    const events = new EventSource('/events');
    events.onopen = () => {
      const reconnected = streamOpenedOnce;
      streamOpenedOnce = true;
      setConnection(detached ? 'no session attached — reconnected' : '● connected', detached ? 'detached' : 'connected');
      if (reconnected) {
        localNotice('reconnected');
        reconnectCatchUpPending = true;
        scheduleReconnectCatchUp();
      } else {
        scheduleFreshHistoryFinish();
      }
      resumeUploads();
    };
    events.onerror = () => {
      const closed = events.readyState === EventSource.CLOSED;
      const firstClosedNotice = closed && connectionClass !== 'disconnected';
      setConnection(closed ? 'disconnected — reload to sign in' : 'reconnecting…', closed ? 'disconnected' : '');
      if (firstClosedNotice) localNotice('disconnected');
    };
    function markConnected() {
      if (presenceKnown) return;
      const announce = driveIsHeld() || connectionClass !== 'connected';
      detached = false;
      permissionHeld = false;
      setConnection('connected', 'connected');
      if (announce) localNotice('connected');
    }
    events.addEventListener('presence', event => {
      const data = JSON.parse(event.data);
      const wasPresenceKnown = presenceKnown;
      const wasDetached = detached;
      const wasPermissionHeld = permissionHeld;
      const signature = presenceSignature(data);
      const changed = signature !== lastPresenceSignature;
      lastPresenceSignature = signature;
      presenceKnown = true;
      presence = {
        attached: Boolean(data.attached),
        cli: String(data.cli || ''),
        cwd: String(data.cwd || ''),
        pid: Number(data.pid || 0),
        sessionID: String(data.session_id || ''),
        since: String(data.since || '')
      };
      detached = !presence.attached;
      if (presence.attached) permissionHeld = false;
      setConnection(presenceShortText(), presence.attached ? 'connected' : 'detached');
      renderPresenceSheet();
      if (!data.replay) {
        if (!presence.attached && changed) announcePresenceChange('no-session');
        else if (presence.attached && wasPermissionHeld) announcePresenceChange('permission-returned');
        else if (presence.attached && (wasDetached || !wasPresenceKnown)) announcePresenceChange('session-returned');
      }
    });
    events.addEventListener('message', event => {
      markConnected();
      const data = JSON.parse(event.data);
      if (freshHistoryPending && data.replay) {
        rememberFreshReplay('agent', data);
        return;
      }
      if (freshHistoryPending) finishFreshHistory();
      addMessage('agent', data);
      announceDocumentReceived(data);
      handleDriveReply(data);
      scheduleReconnectCatchUp();
    });
    events.addEventListener('own', event => {
      const data = JSON.parse(event.data);
      if (freshHistoryPending && data.replay) {
        rememberFreshReplay('mine', data);
        return;
      }
      if (freshHistoryPending) finishFreshHistory();
      renderOwn(data);
    });
    events.addEventListener('status', event => {
      const data = JSON.parse(event.data);
      addMessage('status', data);
      if (data.notice === 'held') {
        if (!presenceKnown) {
          const announce = !detached;
          detached = true;
          setConnection('no session attached', 'detached');
          if (announce) localNotice('no-session');
        }
      } else if (data.notice === 'permission') {
        const announce = !permissionHeld;
        permissionHeld = true;
        renderDrive();
        if (announce) localNotice('permission-held');
      }
    });
    events.addEventListener('typing', () => {
      markConnected();
      typing.textContent = 'agent is typing…';
      window.clearTimeout(typingTimer);
      typingTimer = window.setTimeout(() => { typing.textContent = ''; }, 3500);
    });
    events.addEventListener('edit', event => {
      markConnected();
      const data = JSON.parse(event.data);
      if (freshHistoryPending && data.replay) {
        rememberFreshReplay('edit', data);
        return;
      }
      if (freshHistoryPending) finishFreshHistory();
      if (data.voice) {
        const messageID = Number(data.message_id || 0);
        const change = {text: String(data.text || ''), voice_status: String(data.voice_status || ''), isSending: false};
        const row = rows.get(rowKey('mine', messageID));
        if (row) updateVoiceRow(row, change);
        else if (!updateHiddenReplayEntry('mine', data)) addMessage('mine', data, 'sent');
        const hidden = replayHistoryByKey.get(rowKey('mine', messageID));
        showVoiceInDrive(messageID, row ? row.voiceData : hidden ? hidden.data : data);
      } else {
        const messageID = Number(data.message_id || 0);
        const row = rows.get(rowKey('agent', messageID));
        if (row) {
          row.replyText = String(data.text || '');
          renderText(row.bodyNode, data.text || '');
          if (row.attachment) row.bodyNode.append(createDocumentCard(row.attachment));
        } else if (!updateHiddenReplayEntry('agent', data)) addMessage('agent', data);
        if (messageID === lastReplyMessageID) updateDriveReply(data.text || '', data.message_id, row && row.attachment);
      }
      scheduleReconnectCatchUp();
    });
    events.addEventListener('prefs', event => {
      const data = JSON.parse(event.data);
      logoutButton.hidden = Boolean(data.front_viewer); // the front signs its viewer in and out
      voiceEnabled = Boolean(data.voice);
      updateVoiceButton();
      if (!voiceEnabled) {
        stopPlayback();
      }
      updateWakeLock();
      scheduleReconnectCatchUp();
    });
    events.addEventListener('audio', event => {
      if (!voiceEnabled || (currentView === 'drive' && driveMuted)) return;
      const item = JSON.parse(event.data);
      if (ignoredAudioReplyIDs.includes(Number(item.message_id || 0))) return;
      if (queuedAudioForMessage(Number(item.message_id || 0))) return;
      item.queuedAt = Date.now();
      window.clearTimeout(audioWaitTimer);
      audioWaitTimer = null;
      audioQueue.push(item);
      playNext();
    });
  }

  function scheduleReconnectCatchUp() {
    if (!reconnectCatchUpPending) return;
    window.clearTimeout(reconnectCatchUpTimer);
    reconnectCatchUpTimer = window.setTimeout(() => {
      reconnectCatchUpPending = false;
      if (!voiceEnabled || driveMuted || !newestAgentReplyID || newestAgentReplyID <= lastAudioPlayedMessageID) return;
      if (catchUpRequestedReplyIDs.has(newestAgentReplyID)) return;
      catchUpRequestedReplyIDs.add(newestAgentReplyID);
      playMessageAudio(newestAgentReplyID, false, false);
    }, HISTORY_REPLAY_SETTLE_MS);
  }

  let driveHold;
  let lockedCancelHold;
  let lastDriveReleaseAt = -DRIVE_CLICK_GUARD_MS;
  let edgeSwipe;

  driveView.addEventListener('pointerdown', event => {
    if (!driveMuteButton.contains(event.target)) activateDriveAudio();
  }, true);

  function capturePointer(node, pointerID) {
    try { node.setPointerCapture(pointerID); } catch (_) {}
  }

  function cancelDriveHoldRecording(noticeKind) {
    const notice = noticeKind || 'recording-cancelled';
    setDriveLocked(false);
    if (recording && recording.source === 'drive') {
      if (recording.segment === 1 && draftDecision(recordingMilliseconds(recording)) === 'draft') {
        stopRecording(false, false, 'draft-saved', true);
      } else {
        stopRecording(true, false, notice);
      }
      return;
    }
    if (recordingStarting) {
      drivePendingRecordingAction = 'cancel-locked';
    }
  }

  driveCircle.addEventListener('pointerdown', event => {
    if (event.button !== 0 || !event.isPrimary || currentView !== 'drive' || driveHold) return;
    event.preventDefault();
    if (driveLocked) {
      driveHold = {
        pointerID: event.pointerId,
        startX: event.clientX,
        startY: event.clientY,
        mode: 'locked-send',
        cancelArmed: false,
        locked: true,
        timer: 0
      };
      driveCircle.classList.add('drive-pressed');
      capturePointer(driveCircle, event.pointerId);
      return;
    }
    if (!driveIsHeld() && (state === 'recording' || state === 'sending' || state === 'thinking')) return;
    if (recording || recordingStarting) return;
    let mode = '';
    let holdNotice = 'hold-start';
    if (driveIsHeld()) {
      mode = 'ptt';
      startRecording('drive');
    } else if (state === 'speaking') {
      if (interruptCurrentReply()) {
        mode = 'ptt';
        startRecording('drive');
        holdNotice = 'barge-in';
      }
    } else if (state === 'idle') {
      mode = 'ptt';
      startRecording('drive');
    }
    if (!mode) return;
    driveHold = {pointerID: event.pointerId, startX: event.clientX, startY: event.clientY, mode, cancelArmed: false, cancelZoneRect: null, locked: false, timer: 0};
    driveCircle.classList.add('drive-pressed');
    if (mode === 'ptt') showDriveLockHint(false);
    capturePointer(driveCircle, event.pointerId);
    if (holdNotice) localNotice(holdNotice);
    activateDriveAudio();
  });

  driveCircle.addEventListener('pointermove', event => {
    if (!driveHold || driveHold.pointerID !== event.pointerId) return;
    if (driveHold.mode === 'locked-send' || driveHold.locked) return;
    const horizontal = Math.abs(event.clientX - driveHold.startX);
    const downward = event.clientY - driveHold.startY;
    const upward = -downward;
    const decision = cancelDecision({upward, downward, horizontal, armed: driveHold.cancelArmed, released: false});
    if (driveHold.mode === 'ptt') {
      showDriveLockHint(upward >= DRIVE_HOLD_CANCEL_PX && upward >= horizontal);
      if (decision === 'lock') {
        driveHold.locked = true;
        showDriveCancelZone(false);
        setDriveLocked(true);
        return;
      }
    }
    if (decision === 'arm') {
      driveHold.cancelArmed = true;
      hideDriveLockHint();
      showDriveCancelZone(true);
      const rect = driveCancelZone.getBoundingClientRect();
      driveHold.cancelZoneRect = {left: rect.left, right: rect.right, top: rect.top, bottom: rect.bottom};
      localNotice('cancel-armed');
    } else if (decision === 'disarm') {
      driveHold.cancelArmed = false;
      driveHold.cancelZoneRect = null;
      showDriveCancelZone(false);
    }
  });

  function releaseDriveCircle(event, cancelled) {
    if (!driveHold || driveHold.pointerID !== event.pointerId) return;
    const hold = driveHold;
    driveHold = null;
    window.clearTimeout(hold.timer);
    driveCircle.classList.remove('drive-pressed');
    showDriveCancelZone(false);
    lastDriveReleaseAt = performance.now();
    if (!hold.locked) hideDriveLockHint();
    if (cancelled) {
      if (!hold.locked && hold.mode === 'ptt') preserveUnreleasedRecordingAsDraft(true);
      return;
    }
    const horizontal = Math.abs(event.clientX - hold.startX);
    const downward = event.clientY - hold.startY;
    const upward = -downward;
    const insideZone = pointInsideRect(event.clientX, event.clientY, hold.cancelZoneRect);
    const releaseDecision = cancelDecision({upward, downward, horizontal, armed: hold.cancelArmed, released: true, insideZone});
    if (releaseDecision === 'cancel' && hold.mode === 'ptt') {
      cancelDriveHoldRecording('recording-cancelled');
      return;
    }
    if (hold.mode === 'locked-send') {
      setDriveLocked(false);
      if (recording && recording.source === 'drive') {
        if (!driveIsHeld()) localNotice('sending');
        stopRecording(false, driveIsHeld());
      } else if (recordingStarting) {
        if (!driveIsHeld()) localNotice('sending');
        drivePendingRecordingAction = driveIsHeld() ? 'refuse' : 'send';
      }
      return;
    }
    if (hold.locked || hold.mode !== 'ptt') return;
    if (recording && recording.source === 'drive') {
      if (!driveIsHeld()) localNotice('sending');
      stopRecording(false, driveIsHeld());
    } else if (recordingStarting) {
      if (!driveIsHeld()) localNotice('sending');
      drivePendingRecordingAction = driveIsHeld() ? 'refuse' : 'send';
    }
  }

  driveCircle.addEventListener('pointerup', event => releaseDriveCircle(event, false));
  driveCircle.addEventListener('pointercancel', event => releaseDriveCircle(event, true));
  driveCircle.addEventListener('click', event => {
    if (performance.now() - lastDriveReleaseAt <= DRIVE_CLICK_GUARD_MS) event.stopPropagation();
    event.preventDefault();
  });

  driveCancelButton.addEventListener('pointerdown', event => {
    if (event.button !== 0 || !event.isPrimary || currentView !== 'drive' || !driveLocked || lockedCancelHold) return;
    event.preventDefault();
    lockedCancelHold = {pointerID: event.pointerId, timer: 0};
    driveCancelButton.classList.add('holding');
    capturePointer(driveCancelButton, event.pointerId);
    localNotice('cancel-armed');
    lockedCancelHold.timer = window.setTimeout(() => {
      if (!lockedCancelHold || lockedCancelHold.pointerID !== event.pointerId) return;
      lockedCancelHold = null;
      driveCancelButton.classList.remove('holding');
      cancelDriveHoldRecording('recording-cancelled');
    }, DRIVE_LOCKED_CANCEL_MS);
  });

  function releaseLockedCancel(event) {
    if (!lockedCancelHold || lockedCancelHold.pointerID !== event.pointerId) return;
    const hold = lockedCancelHold;
    lockedCancelHold = null;
    window.clearTimeout(hold.timer);
    driveCancelButton.classList.remove('holding');
  }

  driveCancelButton.addEventListener('pointerup', releaseLockedCancel);
  driveCancelButton.addEventListener('pointercancel', releaseLockedCancel);
  driveCancelButton.addEventListener('click', event => event.preventDefault());

  driveMuteButton.addEventListener('click', async () => {
    if (driveIsHeld() || state === 'recording') return;
    if (!driveMuted) {
      setDriveMuted(true);
      mutePlaybackNow();
      if (state === 'thinking') {
        resetReplyTracking();
        setState('idle');
      }
      localNotice('muted');
      await changeVoicePreference(false);
    } else {
      setDriveMuted(false);
      await activateDriveAudio();
      localNotice('unmuted');
    }
  });

  driveReplayButton.addEventListener('click', async () => {
    if (driveIsHeld() || state === 'recording' || state === 'sending' || state === 'thinking') return;
    vibrate(15);
    replayLast();
  });

  driveReplyPlayButton.addEventListener('click', event => {
    event.stopPropagation();
    playMessageAudio(lastReplyMessageID, true, true);
  });

  driveDraftResend.addEventListener('click', resendDriveDraft);
  chatDraftResend.addEventListener('click', resendDriveDraft);
  driveDraftDiscard.addEventListener('click', discardDriveDraft);
  chatDraftDiscard.addEventListener('click', discardDriveDraft);

  driveChatButton.addEventListener('click', () => switchView('chat'));
  chatDriveButton.addEventListener('click', () => switchView('drive'));
  driveLastReply.addEventListener('click', () => switchView('chat'));
  driveChip.addEventListener('click', event => {
    event.stopPropagation();
    openPresenceSheet();
  });
  presenceSheetClose.addEventListener('click', closePresenceSheet);
  hapticsToggle.addEventListener('click', event => {
    event.stopPropagation();
    setHapticsEnabled(!hapticsEnabled);
  });
  presenceSheet.addEventListener('click', closePresenceSheet);
  presenceSheetBackdrop.addEventListener('click', event => {
    if (event.target === presenceSheetBackdrop) closePresenceSheet();
  });
  attachButton.addEventListener('click', openUploadSheet);
  document.getElementById('upload-close').addEventListener('click', () => uploadSheet.close());
  uploadSheet.addEventListener('close', () => {
    if (uploadPercent === null) showUploadState(null, ''); // what wasn't sent was seen
  });
  uploadSheet.addEventListener('click', event => {
    if (event.target === uploadSheet) uploadSheet.close(); // beside the sheet
  });
  documentViewerClose.addEventListener('click', closeDocumentViewer);
  loadEarlierButton.addEventListener('click', loadEarlierHistory);
  newMessagesButton.addEventListener('click', scrollBottom);
  messages.addEventListener('scroll', () => {
    if (messages.scrollTop <= 1 && replayHistoryVisibleStart > 0) loadEarlierHistory();
    if (isNearMessageBottom()) newMessagesButton.hidden = true;
  });

  document.addEventListener('keydown', event => {
    if (uploadSheet.open) return;
    if (event.key === 'Escape' && !documentViewer.hidden) {
      event.preventDefault();
      closeDocumentViewer();
      return;
    }
    if (event.key === 'Escape' && !presenceSheetBackdrop.hidden) {
      event.preventDefault();
      closePresenceSheet();
      return;
    }
    if (currentView === 'drive' && !driveMuteButton.contains(event.target)) activateDriveAudio();
    if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    const target = event.target;
    if (target && (target.matches('input, textarea, [contenteditable="true"]'))) return;
    if (event.key === 'ArrowLeft') {
      event.preventDefault();
      switchView('drive');
      activateDriveAudio();
    } else if (event.key === 'ArrowRight') {
      event.preventDefault();
      switchView('chat');
    }
  });

  document.addEventListener('pointerdown', event => {
    if (!event.isPrimary || edgeSwipe) return;
    const width = document.documentElement.clientWidth;
    if (event.clientX <= VIEW_EDGE_START_PX) {
      edgeSwipe = {pointerID: event.pointerId, edge: 'left', startX: event.clientX, startY: event.clientY, cancelled: false};
    } else if (event.clientX >= width - VIEW_EDGE_START_PX) {
      edgeSwipe = {pointerID: event.pointerId, edge: 'right', startX: event.clientX, startY: event.clientY, cancelled: false};
    }
  }, true);

  document.addEventListener('pointermove', event => {
    if (!edgeSwipe || edgeSwipe.pointerID !== event.pointerId) return;
    if (Math.abs(event.clientY - edgeSwipe.startY) >= GESTURE_VERTICAL_CANCEL_PX) edgeSwipe.cancelled = true;
  }, true);

  function finishEdgeSwipe(event) {
    if (!edgeSwipe || edgeSwipe.pointerID !== event.pointerId) return;
    const swipe = edgeSwipe;
    edgeSwipe = null;
    if (swipe.cancelled) return;
    const distance = event.clientX - swipe.startX;
    if (swipe.edge === 'right' && distance <= -VIEW_SWIPE_DISTANCE_PX) switchView('chat');
    if (swipe.edge === 'left' && distance >= VIEW_SWIPE_DISTANCE_PX) switchView('drive');
  }

  document.addEventListener('pointerup', finishEdgeSwipe, true);
  document.addEventListener('pointercancel', () => { edgeSwipe = null; }, true);

  // How many recordings the boards still keep in this browser (board.js).
  function countBoardVoices() {
    return new Promise(resolve => {
      const request = window.indexedDB.open(BOARD_VOICE_DATABASE_NAME);
      request.onupgradeneeded = () => request.transaction.abort(); // no board was open here: leave no empty database
      request.onerror = () => resolve(0);
      request.onsuccess = () => {
        const database = request.result;
        const count = database.transaction('recordings').objectStore('recordings').count();
        count.onsuccess = () => resolve(count.result);
        count.onerror = () => resolve(0);
        database.close();
      };
    }).catch(() => 0);
  }

  // The notes of files not sent yet, [store, key] each, with the words typed for them (upload.js): in
  // localStorage, or over plain HTTP in this tab's sessionStorage.
  function uploadNotes() {
    return ['localStorage', 'sessionStorage'].flatMap(name => {
      try {
        const store = window[name];
        return Object.keys(store).filter(key => key.startsWith('c3-upload:')).map(key => [store, key]);
      } catch (_) {
        return [];
      }
    });
  }

  // Whether this browser still keeps something unsent that a logout deletes; the draft may be another tab's.
  // Files on their way have had their own question.
  async function keepsUnsent() {
    return Boolean(driveDraft || uploadPercent === null && uploadNotes().length ||
      await readStoredDriveDraft().catch(() => null) || await countBoardVoices());
  }

  // What waits to be sent outlives a sign-in that ran out, but not a logout: the browser may be a borrowed one.
  function forgetUnsent() {
    for (const [store, key] of uploadNotes()) store.removeItem(key);
    return Promise.allSettled([BOARD_VOICE_DATABASE_NAME, DRIVE_DRAFT_DATABASE_NAME].map(name => new Promise(resolve => {
      const request = window.indexedDB.deleteDatabase(name);
      request.onsuccess = request.onerror = request.onblocked = resolve; // a blocked one goes once the other tab lets go
    })));
  }

  logoutButton.addEventListener('click', async () => {
    if (hasUnsentWork() && !window.confirm('A voice note or a file is not sent yet. Leave and lose it?')) return;
    if (uploadPercent !== null && !window.confirm('Files are still being sent. Leave and stop them?')) return;
    if (!hasUnsentWork() && await keepsUnsent() &&
      !window.confirm('This browser still keeps a voice note or a file that was not sent. Log out and lose it?')) return;
    const response = await fetch('/logout', {method: 'POST'});
    if (!response.ok && response.status !== 401) return;
    isLoggedOut = true;
    uploadPercent = null; // asked already
    uploadFrame.remove(); // it would ask as well
    await forgetUnsent();
    location.assign('/login');
  });
  window.addEventListener('beforeunload', event => {
    if (!hasUnsentWork() && uploadPercent === null) return;
    event.preventDefault();
    event.returnValue = '';
  });
  window.addEventListener('pagehide', () => {
    preserveVoiceWorkOnHide();
  });
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'hidden') {
      preserveVoiceWorkOnHide();
      return;
    }
    resumeAudioContext();
    requestWakeLock();
  });
  if (window.isSecureContext && 'serviceWorker' in navigator) {
    navigator.serviceWorker.register('/sw.js').catch(error => {
      console.error('web: service worker registration failed', error);
    });
  }
  if (window.visualViewport) window.visualViewport.addEventListener('resize', scrollBottom);
  input.addEventListener('focus', scrollBottom);
  updateReplayButtons();
  switchView(currentView, false);
  loadDriveDraft();
  connect();
  if (currentView === 'chat') input.focus({preventScroll: true});
})();
