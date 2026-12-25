(() => {
  const token = location.hash.startsWith('#') ? location.hash.slice(1) : '';
  history.replaceState(null, '', location.pathname);
  const button = document.getElementById('continue');
  const result = document.getElementById('result');
  button.addEventListener('click', async () => {
    button.disabled = true;
    result.className = '';
    result.textContent = 'Signing in…';
    try {
      const controller = new AbortController();
      const timeout = window.setTimeout(() => controller.abort(), 15000);
      const response = await fetch('/auth', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({token}),
        signal: controller.signal
      });
      window.clearTimeout(timeout);
      if (!response.ok) throw new Error('denied');
      let next = '';
      try {
        next = localStorage.getItem('c3-login-next') || '';
        localStorage.removeItem('c3-login-next');
      } catch (_) {}
      location.assign(/^\/upload\/[0-9a-f]{32}$/.test(next) ? next : '/');
    } catch (_) {
      result.textContent = 'Link invalid or expired — request a fresh one.';
      result.className = 'failure';
      button.disabled = false;
    }
  });
})();
