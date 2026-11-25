(() => {
  const $ = id => document.getElementById(id);
  const amount = value => value == null ? 'Unavailable' : Number(value).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2});
  async function request(url, options) {
    const response = await fetch(url, options);
    if (!response.ok) {
      const data = await response.json().catch(() => ({}));
      throw new Error(typeof data.detail === 'string' ? data.detail : `Request failed (${response.status})`);
    }
    return response.json();
  }
  async function refresh() {
    try {
      const data = await request('/api/equity-alerts');
      const rows = new Map(data.accounts.map(row => [String(row.login), row]));
      $('equity-rows').replaceChildren();
      const alerts = [];
      $('equity-count').textContent = Object.keys(data.thresholds).length;
      $('equity-connection').textContent = data.health === 'connected' ? 'Live' : 'Offline';
      $('equity-empty').hidden = Object.keys(data.thresholds).length > 0;
      for (const [login, threshold] of Object.entries(data.thresholds)) {
        const row = rows.get(login);
        const valid = data.health === 'connected' && row && row.threshold === threshold;
        const status = valid ? row.status : 'unavailable';
        const tr = document.createElement('tr');
        for (const value of [login, amount(valid ? row.equity : null), amount(valid ? row.balance : null), amount(valid ? row.credit : null), amount(threshold), status === 'alert' ? 'BELOW THRESHOLD' : status === 'ok' ? 'OK' : 'Waiting / unavailable']) {
          const td = document.createElement('td');
          if (tr.children.length === 5) {
            const badge = document.createElement('span'); badge.className = `status-badge ${status}`; badge.textContent = status === 'alert' ? 'Low equity' : status === 'ok' ? 'Healthy' : 'Unavailable'; td.append(badge);
          } else td.textContent = value;
          tr.append(td);
        }
        if (status === 'alert') {
          tr.className = 'breach';
          alerts.push(`Account: ${login} | equity: ${amount(row.equity)} | balance: ${amount(row.balance)} | credit: ${amount(row.credit)} | threshold: ${amount(threshold)}`);
        }
        const td = document.createElement('td'), button = document.createElement('button');
        const actions = document.createElement('div'); actions.className = 'row-actions';
        const edit = document.createElement('button'); edit.type = 'button'; edit.textContent = 'Edit';
        edit.onclick = () => { $('equity-login').value = login; $('equity-limit').value = threshold; $('equity-limit').focus(); };
        button.textContent = 'Remove'; button.type = 'button';
        button.onclick = async () => {
          try { await request(`/api/equity-alerts/${login}`, {method: 'DELETE'}); await refresh(); }
          catch (error) { $('equity-message').textContent = error.message; }
        };
        actions.append(edit, button); td.append(actions); tr.append(td); $('equity-rows').append(tr);
      }
      const banner = alerts.length ? `${alerts.length} account${alerts.length > 1 ? 's' : ''} below threshold` : '';
      $('equity-breaches').textContent = alerts.length;
      $('equity-banner').hidden = alerts.length === 0;
      if ($('equity-banner').textContent !== banner) $('equity-banner').textContent = banner;
      $('equity-banner').style.whiteSpace = 'pre-line';
      $('equity-message').textContent = data.health === 'connected' ? '' : 'Waiting for MT5';
    } catch (error) {
      $('equity-message').textContent = error.message;
      $('equity-banner').textContent = '';
      $('equity-rows').replaceChildren();
      $('equity-connection').textContent = 'Offline';
      $('equity-breaches').textContent = '—';
    }
  }
  $('equity-form').onsubmit = async event => {
    event.preventDefault();
    try {
      await request('/api/equity-alerts', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({login: Number($('equity-login').value), threshold: Number($('equity-limit').value)})});
      await refresh();
      $('equity-form').reset();
    } catch (error) { $('equity-message').textContent = error.message; }
  };
  async function poll() { await refresh(); setTimeout(poll, document.hidden ? 2000 : 250); }
  async function loadTelegram() {
    try {
      const data = await request('/api/settings/telegram');
      $('telegram-enabled').checked = data.enabled;
      $('telegram-chat').value = data.chat_id;
      $('telegram-token').placeholder = data.token_saved ? 'Saved · leave blank to keep' : 'Paste bot token';
      $('equity-telegram').textContent = data.enabled ? 'Enabled' : 'Configure →';
      $('telegram-message').textContent = data.error || '';
    } catch (error) { $('telegram-message').textContent = error.message; }
  }
  async function saveTelegram() {
    await request('/api/settings/telegram', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({enabled: $('telegram-enabled').checked, bot_token: $('telegram-token').value.trim(), chat_id: $('telegram-chat').value.trim()})});
    $('telegram-token').value = '';
    await loadTelegram();
  }
  $('telegram-form').onsubmit = async event => {
    event.preventDefault();
    const button = $('telegram-form').querySelector('[type="submit"]'); button.disabled = true;
    try { await saveTelegram(); $('telegram-message').textContent = 'Saved'; }
    catch (error) { $('telegram-message').textContent = error.message; }
    finally { button.disabled = false; }
  };
  $('telegram-test').onclick = async () => {
    $('telegram-test').disabled = true;
    try {
      await saveTelegram();
      await request('/api/settings/telegram/test', {method: 'POST'});
      $('telegram-message').textContent = 'Test sent';
    } catch (error) { $('telegram-message').textContent = error.message; }
    finally { $('telegram-test').disabled = false; }
  };
  loadTelegram();
  poll();
})();
