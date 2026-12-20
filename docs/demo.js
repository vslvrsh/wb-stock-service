(() => {
  'use strict';

  const CAT = {
    csv_bad_row: 'Битая строка CSV',
    unknown_barcode: 'Нет в WB',
    order_shortage: 'Дефицит заказов',
    warning: 'Дубликат (warn)',
  };

  const META = {
    ok: { label: 'Успешно', cls: 'ok' },
    dry_run: { label: 'Dry-run (без записи)', cls: 'info' },
    halted_confirmation: { label: 'СТОП: нужно подтверждение', cls: 'err' },
  };

  const SAMPLE_PROBLEMS = [
    { category: 'csv_bad_row', barcode: '2047988801124', chrt_id: null, line: 118, raw: 'н/д', reason: 'Нечисловое значение остатка — строка пропущена' },
    { category: 'csv_bad_row', barcode: '2047988804419', chrt_id: null, line: 342, raw: '12,5', reason: 'Дробное значение остатка — строка пропущена' },
    { category: 'csv_bad_row', barcode: '2047988809031', chrt_id: null, line: 615, raw: '-3', reason: 'Отрицательный остаток — строка пропущена' },
    { category: 'warning', barcode: '2054147913721', chrt_id: 21904412, line: 704, raw: '40 / 0', reason: 'Дубль баркода с разными остатками — пропущен для безопасности' },
    { category: 'unknown_barcode', barcode: '2099001122334', chrt_id: null, line: 891, raw: '15', reason: 'Баркод отсутствует в карточках кабинета WB (пропущен)' },
    { category: 'unknown_barcode', barcode: '2099001122341', chrt_id: null, line: 892, raw: '8', reason: 'Баркод отсутствует в карточках кабинета WB (пропущен)' },
    { category: 'order_shortage', barcode: '2047988821560', chrt_id: 19843210, line: 512, raw: 'CSV=1, резерв=2', reason: 'Новых заказов больше остатка в CSV — отправлено 0' },
  ];

  const SAMPLE_UPDATES = [
    { chrt_id: 19843210, vendor: 'NS-HOODIE-BLK', size: 'L', barcodes: ['2047988821560'], csv: 1, res: 2, prev: 3, target: 0, status: 'updated' },
    { chrt_id: 19843305, vendor: 'NS-JACKET-WNT', size: 'M', barcodes: ['2047988833001', '2047988833002'], csv: 24, res: 3, prev: 19, target: 21, status: 'updated' },
    { chrt_id: 19843412, vendor: 'NS-CAP-NAVY', size: 'ONE', barcodes: ['2047988844100'], csv: 52, res: 4, prev: 50, target: 48, status: 'updated' },
    { chrt_id: 19843588, vendor: 'NS-BAG-TECH', size: 'ONE', barcodes: ['2047988855901'], csv: 14, res: 0, prev: 9, target: 14, status: 'updated' },
    { chrt_id: 19843690, vendor: 'NS-TSHIRT-WHT', size: 'XL', barcodes: ['2047988866120'], csv: 0, res: 1, prev: 4, target: 0, status: 'updated' },
  ];

  const SAMPLE_LOGS = [
    { ts: '2026-12-20T15:15:01Z', method: 'POST', url: '/content/v2/get/cards/list?ascending=true', attempt: 1, status: 200, ms: 340, headers: { Authorization: 'Bearer eyJ***MASKED***' }, note: 'Загружено 603 карточки (ascending=true)' },
    { ts: '2026-12-20T15:15:02Z', method: 'GET', url: '/api/v3/warehouses', attempt: 1, status: 200, ms: 190, headers: { Authorization: 'Bearer eyJ***MASKED***' }, note: 'Выбран «Основной склад» (ID 507142)' },
    { ts: '2026-12-20T15:15:02Z', method: 'GET', url: '/api/v3/orders/new', attempt: 1, status: 200, ms: 260, headers: { Authorization: 'Bearer eyJ***MASKED***' }, note: 'Учтено 29 неотгруженных FBS-заказов' },
    { ts: '2026-12-20T15:15:03Z', method: 'PUT', url: '/api/v3/stocks/507142', attempt: 1, status: 204, ms: 410, headers: { Authorization: 'Bearer eyJ***MASKED***' }, note: 'Батч 148 изменённых позиций (≤ 1000/запрос)' },
  ];

  let nextId = 15;
  const state = {
    tab: 'problems',
    runs: [
      { id: 14, time: '20.12.2026, 18:15:03', trigger: 'scheduled', status: 'ok', updated: 148, unchanged: 455, errs: 7, http: 5, ms: 1420, alert: '', problems: SAMPLE_PROBLEMS, updates: SAMPLE_UPDATES },
      { id: 13, time: '20.12.2026, 17:45:01', trigger: 'dry-run', status: 'dry_run', updated: 148, unchanged: 455, errs: 7, http: 4, ms: 980, alert: 'Проверка без записи PUT на WB', problems: SAMPLE_PROBLEMS, updates: SAMPLE_UPDATES.map(u => ({ ...u, status: 'dry_run' })) },
      { id: 12, time: '20.12.2026, 17:10:00', trigger: 'scheduled', status: 'halted_confirmation', updated: 0, unchanged: 603, errs: 0, http: 3, ms: 610, alert: 'Стоп-кран: обнуляется 64% положительных позиций (> 50%). На WB ничего не отправлено.', problems: SAMPLE_PROBLEMS.slice(0, 3), updates: [] },
    ],
    inspectedIndex: 0,
    logs: [...SAMPLE_LOGS],
  };

  const el = (id) => document.getElementById(id);
  const esc = (v) => String(v ?? '').replace(/[&<>"']/g, s => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[s]));

  function renderTop() {
    const latest = state.runs[0];
    const run = state.runs[state.inspectedIndex] || latest;
    const meta = META[latest.status] || META.ok;
    el('topStatusBadge').className = `badge ${meta.cls}`;
    el('topStatusBadge').textContent = meta.label;
    el('alertBanner').classList.toggle('visible', latest.status === 'halted_confirmation');
    el('alertText').textContent = latest.alert || '';
    el('kpiUpdated').textContent = `${run.updated} / ${run.unchanged}`;
    el('kpiUpdatedSub').textContent = `изменено / без изм. · ${run.ms} мс · ${run.http} HTTP`;
    el('kpiProblems').textContent = String(run.problems.length);
    el('cntProblems').textContent = `(${run.problems.length})`;
    el('cntUpdates').textContent = `(${run.updates.length})`;
    el('inspectRunLabel').textContent = `Прогон #${run.id} (${run.trigger}) · ${run.time}`;
  }

  function renderTable() {
    const box = el('tabContent');
    const q = (el('searchInput').value || '').trim().toLowerCase();
    const run = state.runs[state.inspectedIndex] || state.runs[0];

    if (state.tab === 'problems') {
      const cat = el('categoryFilter').value;
      const rows = run.problems.filter(r => {
        if (cat !== 'all' && r.category !== cat) return false;
        return !q || `${r.barcode} ${r.raw} ${r.reason} ${r.category}`.toLowerCase().includes(q);
      });
      if (!rows.length) { box.innerHTML = '<div class="empty">Проблемных позиций по фильтру нет.</div>'; return; }
      box.innerHTML = `<table><thead><tr><th>Категория</th><th>Баркод</th><th>chrtId</th><th>Строка</th><th>Значение</th><th>Причина</th></tr></thead><tbody>${rows.map(r => `<tr>
        <td><span class="badge ${r.category === 'warning' || r.category === 'order_shortage' ? 'warn' : 'err'}">${esc(CAT[r.category] || r.category)}</span></td>
        <td class="mono">${esc(r.barcode)}</td><td class="mono num">${esc(r.chrt_id ?? '—')}</td><td class="num">${esc(r.line)}</td>
        <td class="mono">${esc(r.raw)}</td><td>${esc(r.reason)}</td></tr>`).join('')}</tbody></table>`;
      return;
    }

    if (state.tab === 'updates') {
      const rows = run.updates.filter(u => !q || `${u.chrt_id} ${u.vendor} ${u.barcodes.join(' ')}`.toLowerCase().includes(q));
      if (!rows.length) { box.innerHTML = '<div class="empty">В этом прогоне обновлений на WB не отправлялось.</div>'; return; }
      box.innerHTML = `<table><thead><tr><th>chrtId</th><th>Артикул (размер)</th><th>Баркод(ы)</th><th>CSV</th><th>Резерв</th><th>Было → Стало</th><th>Статус</th></tr></thead><tbody>${rows.map(u => `<tr>
        <td class="mono num">${u.chrt_id}</td><td><strong>${esc(u.vendor)}</strong> <span class="brand-sub">${esc(u.size)}</span></td>
        <td class="mono">${esc(u.barcodes.join(', '))}</td><td class="num">${u.csv}</td><td class="num">${u.res ? `-${u.res}` : '0'}</td>
        <td class="num"><strong>${u.prev} → ${u.target}</strong></td>
        <td><span class="badge ${u.status === 'dry_run' ? 'info' : 'ok'}">${esc(u.status)}</span></td></tr>`).join('')}</tbody></table>`;
      return;
    }

    if (state.tab === 'history') {
      box.innerHTML = `<table><thead><tr><th>ID</th><th>Время</th><th>Триггер</th><th>Статус</th><th>Обновлено</th><th>Без изм.</th><th>HTTP / мс</th><th>Примечание</th></tr></thead><tbody>${state.runs.map((r, i) => {
        const m = META[r.status] || META.ok;
        return `<tr style="cursor:pointer" data-run-idx="${i}"><td class="num"><strong>#${r.id}</strong></td><td class="num">${esc(r.time)}</td><td>${esc(r.trigger)}</td>
          <td><span class="badge ${m.cls}">${esc(m.label)}</span></td><td class="num">${r.updated}</td><td class="num">${r.unchanged}</td>
          <td class="num">${r.http} (${r.ms} мс)</td><td>${esc(r.alert || '—')}</td></tr>`;
      }).join('')}</tbody></table>`;
      box.querySelectorAll('[data-run-idx]').forEach(tr => tr.addEventListener('click', () => {
        state.inspectedIndex = Number(tr.getAttribute('data-run-idx'));
        setTab('problems');
      }));
      return;
    }

    box.innerHTML = `<table><thead><tr><th>Время (UTC)</th><th>Запрос</th><th>Статус</th><th>мс</th><th>Аудит (токены замаскированы)</th></tr></thead><tbody>${state.logs.map(l => `<tr>
      <td class="mono num">${esc(l.ts.replace('T', ' ').slice(0, 19))}</td><td class="mono"><strong>${esc(l.method)}</strong> ${esc(l.url)}</td>
      <td><span class="badge ok">${l.status}</span></td><td class="num">${l.ms}</td>
      <td><details><summary>${esc(l.note)}</summary><pre>${esc(JSON.stringify(l, null, 2))}</pre></details></td></tr>`).join('')}</tbody></table>`;
  }

  function setTab(tab) {
    state.tab = tab;
    document.querySelectorAll('.tab-btn').forEach(b => b.classList.toggle('active', b.dataset.tab === tab));
    el('filtersRow').style.display = (tab === 'problems' || tab === 'updates') ? 'flex' : 'none';
    el('categoryFilter').style.display = tab === 'problems' ? 'inline-block' : 'none';
    renderTop();
    renderTable();
  }

  function addRun(status, trigger, alertMsg) {
    const now = new Date();
    const t = now.toLocaleString('ru-RU');
    const isStop = status === 'halted_confirmation';
    state.runs.unshift({
      id: nextId++, time: t, trigger, status,
      updated: isStop ? 0 : 148, unchanged: isStop ? 603 : 455, errs: isStop ? 0 : 7,
      http: isStop ? 3 : (status === 'dry_run' ? 4 : 5), ms: isStop ? 540 : 1180, alert: alertMsg,
      problems: isStop ? SAMPLE_PROBLEMS.slice(0, 3) : SAMPLE_PROBLEMS,
      updates: isStop ? [] : SAMPLE_UPDATES.map(u => ({ ...u, status: status === 'dry_run' ? 'dry_run' : 'updated' })),
    });
    state.logs.unshift({
      ts: now.toISOString(), method: isStop || status === 'dry_run' ? 'GET' : 'PUT',
      url: isStop || status === 'dry_run' ? '/api/v3/stocks/507142 (read)' : '/api/v3/stocks/507142',
      attempt: 1, status: isStop || status === 'dry_run' ? 200 : 204, ms: isStop ? 210 : 390,
      headers: { Authorization: 'Bearer eyJ***MASKED***' }, note: alertMsg || 'Батч-обновление остатков завершено',
    });
    state.inspectedIndex = 0;
    renderTop();
    renderTable();
  }

  document.querySelectorAll('.tab-btn').forEach(b => b.addEventListener('click', () => setTab(b.dataset.tab)));
  el('searchInput').addEventListener('input', renderTable);
  el('categoryFilter').addEventListener('change', renderTable);
  el('btnSync').addEventListener('click', () => addRun('ok', 'manual', 'Ручной прогон выполнен успешно'));
  el('btnDryRun').addEventListener('click', () => addRun('dry_run', 'dry-run', 'Dry-run: дельта рассчитана, PUT на WB не отправлялся'));
  el('btnSimulateStop').addEventListener('click', () => addRun('halted_confirmation', 'scheduled', 'Стоп-кран: число валидных строк CSV упало на 58% (> 50%). На WB ничего не отправлено до подтверждения.'));
  el('btnConfirm').addEventListener('click', () => addRun('ok', 'confirmed', 'Оператор подтвердил прогон после стоп-крана — остатки применены на WB'));

  setTab('problems');
})();
