(() => {
  const $ = id => document.getElementById(id);
  let data = null, tab = 'accounts', bookMode = 'B-Book';
  let availableGroups = [];
  const fmt = value => value == null ? '—' : Number(value).toLocaleString('en-US', {maximumFractionDigits: 2, minimumFractionDigits: 2});
  const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const state = text => $('reportState').textContent = text;
  const fail = error => { $('reportError').textContent = error.message || String(error); state('Error'); };
  async function json(url, options) {
    const response = await fetch(url, options);
    const body = await response.json();
    if (!response.ok) throw new Error(body.detail || `HTTP ${response.status}`);
    return body;
  }
  async function initialize() {
    try {
      const status = await json('/api/managers');
      if (!status.mt5_available) throw new Error(`MT5 Manager API unavailable: ${status.mt5_error}`);
      state('Loading groups');
      const result = await json('/api/groups');
      availableGroups = result.groups;
      renderGroups();
      state(`${result.groups.length} groups ready`);
    } catch (error) { fail(error); }
  }
  function groupMatches(name, pattern) {
    const safe = pattern.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(/\\\*/g, '.*').replace(/\\\?/g, '.');
    return new RegExp('^' + safe + '$', 'i').test(name);
  }
  function matchingGroups(expression) {
    const tokens = expression.split(',').map(x => x.trim()).filter(Boolean);
    const include = tokens.filter(x => !x.startsWith('!'));
    const exclude = tokens.filter(x => x.startsWith('!')).map(x => x.slice(1).trim());
    if (exclude.some(x => !x)) throw new Error('Add a group name or pattern after !');
    return availableGroups.filter(name => (!include.length || include.some(p => groupMatches(name, p))) && !exclude.some(p => groupMatches(name, p)));
  }
  function updateGroupCount() {
    $('rGroupCount').textContent = `${$('rGroup').selectedOptions.length} selected`;
  }
  function renderGroups() {
    try {
      $('reportError').textContent = '';
      const expression = $('rGroupQuery').value.trim();
      const matches = expression ? matchingGroups(expression) : availableGroups;
      $('rGroup').innerHTML = matches.map(name => `<option value="${escape(name)}"${expression ? ' selected' : ''}>${escape(name)}</option>`).join('');
      updateGroupCount();
      if (expression) state(`${matches.length} groups match`);
    } catch (error) { $('reportError').textContent = error.message; $('rGroup').innerHTML = ''; updateGroupCount(); }
  }
  $('rGroupQuery').addEventListener('input', renderGroups);
  $('rGroup').addEventListener('change', updateGroupCount);
  const today = new Date();
  const iso = d => d.toISOString().slice(0, 10);
  $('rClosing').value = iso(today);
  $('rOpening').value = iso(new Date(today.getTime() - 7 * 86400000));
  function syncSummaryDates() {
    const auto = $('rAutoFlow').checked;
    $('rFlowStart').disabled = auto;
    $('rFlowEnd').disabled = auto;
    if (auto) {
      const opening = $('rOpening').value, closing = $('rClosing').value;
      $('rFlowStart').value = opening ? iso(new Date(Date.parse(opening + 'T00:00:00Z') + (opening === closing ? 0 : 86400000))) : '';
      $('rFlowEnd').value = closing;
    }
  }
  ['rOpening','rClosing','rAutoFlow'].forEach(id => $(id).addEventListener('change', syncSummaryDates));
  syncSummaryDates();
  function tile(label, value, note='') { return `<article><small>${escape(label)}</small><strong>${escape(value)}</strong><small>${escape(note)}</small></article>`; }
  const amount = value => typeof value === 'number' && Number.isFinite(value);
  const total = (rows, field) => rows.length && rows.every(row => amount(row[field])) ? rows.reduce((sum, row) => sum + row[field], 0) : null;
  function chart(id, rows, key, field, note='') {
    const points = rows.filter(row => amount(row[field])).slice(0, 10);
    const max = Math.max(1, ...points.map(row => Math.abs(row[field])));
    $(id).innerHTML = (points.length ? points.map(row => {
      const value = row[field];
      return `<div class="rank-row"><span class="rank-label" title="${escape(row[key])}">${escape(row[key])}</span><div class="rank-track"><div class="rank-fill${value < 0 ? ' negative' : ''}" style="width:${Math.abs(value)/max*100}%"></div></div><span class="rank-value ${value < 0 ? 'down' : 'up'}">${escape(fmt(value))}</span></div>`;
    }).join('') : '<div class="empty">No complete values available.</div>') + (note ? `<p class="chart-note">${escape(note)}</p>` : '');
  }
  function quality(rows) {
    const missing = rows.filter(row => !amount(row['Client PnL'])).length;
    const provisional = rows.filter(row => String(row['Data Quality']).includes('provisional')).length;
    const changed = rows.filter(row => String(row['Data Quality']).includes('Currency changed')).length;
    const reviewed = rows.filter(row => row['Data Quality'] !== 'Complete').length;
    $('qualityPanel').innerHTML = [['Accounts in currency',rows.length],['Complete P&L unavailable',missing],['Provisional snapshots',provisional],['Currency changed',changed],['Accounts with quality notes',reviewed]].map(([label,value]) => `<div class="quality-line"><span>${escape(label)}</span><strong>${value}</strong></div>`).join('') + '<p class="chart-note">Open the Accounts and Diagnostics tabs for the exact reasons.</p>';
  }
  function renderAnalytics() {
    if (!data) return;
    const currency = $('chartCurrency').value;
    const accounts = data.accounts.filter(row => row.Currency === currency);
    const summary = data.summary.find(row => row.Currency === currency) || {};
    const sourceFields = ['Opening Equity','Closing Equity','Deposit','Credit In','Credit Out','Additional','Withdrawal'];
    const complete = accounts.filter(row => amount(row['Client PnL']) && sourceFields.every(field => amount(row[field])) && !String(row['Data Quality']).includes('Currency changed'));
    $('analyticsScope').textContent = `${complete.length} of ${accounts.length} accounts with complete source amounts · ${currency} · ${bookMode}`;
    $('reportKpis').innerHTML = tile('Client equity P&L',fmt(summary['Client PnL']),currency) + tile('Broker P&L',fmt(summary['Broker PnL']),bookMode) + tile('Opening equity',fmt(summary['Opening Equity']),currency) + tile('Closing equity',fmt(summary['Closing Equity']),currency) + tile('Deposits',fmt(summary.Deposit),currency) + tile('Withdrawals',fmt(summary.Withdrawal),currency) + tile('Closed trade P/L',fmt(total(complete,'Closed P/L')),'Reference only; already reflected in equity') + tile('Accounts with complete inputs',`${complete.length} / ${accounts.length}`,'Charts use this cohort');
    const winners = complete.filter(row => row['Client PnL'] > 0).sort((a,b) => b['Client PnL'] - a['Client PnL']).slice(0,10).map(row => ({label:`${row.Login} · ${row.Group}`,value:row['Client PnL']}));
    const losers = complete.filter(row => row['Client PnL'] < 0).sort((a,b) => a['Client PnL'] - b['Client PnL']).slice(0,10).map(row => ({label:`${row.Login} · ${row.Group}`,value:row['Client PnL']}));
    chart('winnersChart',winners,'label','value','Client net P&L; posted charges are already included.');
    chart('losersChart',losers,'label','value','Client net P&L; posted charges are already included.');
    const groups = data.group_summary.filter(row => row.Currency === currency && amount(row['Broker PnL'])).sort((a,b) => Math.abs(b['Broker PnL']) - Math.abs(a['Broker PnL'])).slice(0,10).map(row => ({label:row.Group,value:row['Broker PnL']}));
    chart('groupChart',groups,'label','value',bookMode === 'B-Book' ? 'Positive = broker profit; negative = broker loss.' : 'A-Book: gross posted commission and swap income.');
    chart('equityChart',[{label:'Opening equity',value:summary['Opening Equity']},{label:'Closing equity',value:summary['Closing Equity']}],'label','value','Actual UTC snapshots for this currency; missing amounts are omitted.');
    chart('fundingMixChart',['Deposit','Withdrawal','Credit In','Credit Out','Additional'].map(field => ({label:field,value:summary[field]})),'label','value','Cash-flow categories are excluded from equity-based P&L.');
    chart('chargesChart',[{label:'Client commission',value:summary['Client Commission']},{label:'Client swap',value:summary['Client Swap']}],'label','value','Posted charges are already reflected in equity-based P&L.');
    const logins = new Set(accounts.map(row => Number(row.Login)));
    const dated = new Map();
    data.audit.forEach(row => {
      if (!logins.has(Number(row.Login)) || !amount(row['Reported Amount']) || !['Deposit','Withdrawal','Credit In','Credit Out','Additional'].includes(row.Category)) return;
      const day = String(row['Time UTC'] || '').slice(0,10);
      const signed = row['Reported Amount'] * (['Withdrawal','Credit Out'].includes(row.Category) ? -1 : 1);
      dated.set(day,(dated.get(day) || 0) + signed);
    });
    chart('fundingChart',[...dated].sort((a,b) => a[0].localeCompare(b[0])).slice(-10).map(([label,value]) => ({label,value})),'label','value','Net deposits, credits and bonus less withdrawals and credit out.');
    quality(accounts);
  }
  function render() {
    if (!data) return;
    const q = $('reportSearch').value.toLowerCase();
    const rows = (data[tab] || []).filter(row => Object.values(row).some(value => String(value ?? '').toLowerCase().includes(q)));
    const columns = rows.length ? Object.keys(rows[0]) : (data[tab][0] ? Object.keys(data[tab][0]) : []);
    $('reportTable').innerHTML = rows.length ? `<table><thead><tr>${columns.map(c => `<th>${escape(c)}</th>`).join('')}</tr></thead><tbody>${rows.map(row => `<tr>${columns.map(c => `<td>${escape(typeof row[c] === 'number' ? fmt(row[c]) : row[c] ?? '—')}</td>`).join('')}</tr>`).join('')}</tbody></table>` : '<div class="empty">No rows match this report view.</div>';
  }
  $('reportForm').addEventListener('submit', async event => {
    event.preventDefault();
    $('reportError').textContent = '';
    $('reportResults').hidden = true;
    const groups = [...$('rGroup').selectedOptions].map(x => x.value);
    if (!groups.length) { fail(new Error('Select one or more groups.')); return; }
    const logins = $('rLogins').value.trim() ? $('rLogins').value.split(/[\s,;]+/).map(Number) : [];
    if (logins.some(x => !Number.isSafeInteger(x) || x <= 0)) { fail(new Error('Account logins must be positive integers.')); return; }
    const payload = {groups,group_filter:$('rGroupQuery').value.trim(),logins,opening:$('rOpening').value,closing:$('rClosing').value,flow_start:$('rAutoFlow').checked ? null : $('rFlowStart').value || null,flow_end:$('rAutoFlow').checked ? null : $('rFlowEnd').value || null,book_mode:$('rBook').value};
    $('runReport').disabled = true;
    state('Calculating…');
    try {
      data = await json('/api/report', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
      bookMode = payload.book_mode;
      $('reportResults').hidden = false;
      state(`Generated ${new Date(data.generated).toLocaleString()}`);
      const currencies = [...new Set([...data.accounts.map(row => row.Currency),...data.summary.map(row => row.Currency)])].filter(Boolean).sort();
      $('chartCurrency').innerHTML = currencies.map(value => `<option value="${escape(value)}">${escape(value)}</option>`).join('');
      if (currencies.length) renderAnalytics();
      $('reportWarnings').innerHTML = data.warnings.map(w => `<p class="warn">${escape(w)}</p>`).join('') + (!data.coverage || !data.aligned ? '<p class="warn">Coverage or date alignment is incomplete. Review diagnostics before using totals.</p>' : '');
      $('exports').innerHTML = ['accounts','summary','available','deals','diagnostics','excel'].map(k => `<a href="/api/report/${data.id}/export/${k}">${k.toUpperCase()}</a>`).join('');
      render();
    } catch (error) { fail(error); }
    finally { $('runReport').disabled = false; }
  });
  $('reportSearch').addEventListener('input',render);
  $('chartCurrency').addEventListener('change',renderAnalytics);
  document.querySelectorAll('[data-report-tab]').forEach(button => button.addEventListener('click', () => {tab=button.dataset.reportTab; document.querySelectorAll('[data-report-tab]').forEach(b=>b.classList.toggle('on',b===button));render();}));
  async function monitorHealth() {
    try {
      const health = await json('/health');
      if (health.mt5 !== 'connected') {
        $('state').textContent = health.mt5 === 'stale' ? 'MT5 feed stale' : health.error && health.error !== 'Connecting to MT5' ? 'MT5 connection failed' : 'Connecting to MT5';
        $('state').title = health.error || 'Waiting for fresh MT5 data';
        $('dot').className = 'dot wait';
      } else {
        $('state').textContent = 'live'; $('state').title = '';
        $('dot').className = 'dot live';
      }
    } catch { $('state').textContent = 'Feed unavailable'; $('dot').className = 'dot wait'; }
  }
  monitorHealth(); setInterval(monitorHealth, 5000);
  initialize();
})();
