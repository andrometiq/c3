(() => {
  // Where to return to after signing in: only ever an upload link. auth.js reads it.
  const next = new URLSearchParams(location.search).get('next') || '';
  try {
    if (/^\/upload\/[0-9a-f]{32}$/.test(next)) localStorage.setItem('c3-login-next', next);
    else localStorage.removeItem('c3-login-next');
  } catch (_) {}
  const button = document.getElementById('fresh');
  const result = document.getElementById('result');
  button.addEventListener('click', async () => {
    button.disabled = true;
    result.className = '';
    result.textContent = 'Requesting…';
    try {
      const controller = new AbortController();
      const timeout = window.setTimeout(() => controller.abort(), 15000);
      const response = await fetch('/login/link', {method: 'POST', signal: controller.signal});
      window.clearTimeout(timeout);
      if (response.status === 202) result.textContent = 'Link sent — check your Telegram DM.';
      else if (response.status === 429) result.textContent = 'A link was requested recently. Check Telegram or wait a minute.';
      else throw new Error('unavailable');
    } catch (_) {
      result.textContent = 'Could not send a link. Try again.';
      result.className = 'failure';
    } finally {
      button.disabled = false;
    }
  });
})();
