"""Giao dien Web theo doi truc tiep cho Docker Manager (sieu nhe, khong ton RAM)."""

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Docker Manager</title>
<style>
  body { font-family: Arial, sans-serif; background: #f4f6f9; color: #222; margin: 0; padding: 20px; }
  .wrap { max-width: 1000px; margin: 0 auto; }
  .top { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; }
  h1 { font-size: 20px; margin: 0; }
  button { background: #0066cc; color: #fff; border: 0; padding: 8px 14px; border-radius: 4px; cursor: pointer; font-weight: bold; }
  button:disabled { opacity: 0.6; cursor: default; }
  .btn-mail { display: inline-block; background: #0f6cbd; color: #fff; text-decoration: none; padding: 5px 10px; border-radius: 4px; font-size: 12px; font-weight: bold; }
  .btn-mail:hover { background: #004578; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin-bottom: 18px; }
  .card { background: #fff; padding: 12px 14px; border-radius: 6px; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }
  .card .lbl { font-size: 12px; color: #666; margin-bottom: 4px; }
  .card .val { font-size: 22px; font-weight: bold; }
  .box { background: #fff; border-radius: 6px; box-shadow: 0 1px 3px rgba(0,0,0,0.08); overflow: hidden; margin-bottom: 18px; }
  .box h2 { font-size: 15px; margin: 0; padding: 12px 14px; background: #fafafa; border-bottom: 1px solid #eee; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { padding: 9px 12px; border-bottom: 1px solid #eee; text-align: left; }
  th { background: #fafafa; color: #555; }
  .st-ok { color: #009933; font-weight: bold; }
  .st-run { color: #0066cc; font-weight: bold; }
  .st-err { color: #cc0000; font-weight: bold; }
  .st-warn { color: #d97706; font-weight: bold; }
  .note { font-size: 12px; color: #666; }
</style>
</head>
<body>
<div class="wrap">
  <div class="top">
    <div>
      <h1>Docker Manager</h1>
      <div class="note" id="updated">Đang tải dữ liệu...</div>
    </div>
    <button id="btnRefresh" onclick="refreshNow()">Làm mới trạng thái</button>
  </div>

  <div class="cards">
    <div class="card"><div class="lbl">Tổng nhận</div><div class="val" id="sTotal">0</div></div>
    <div class="card"><div class="lbl">Đang chờ</div><div class="val" id="sPending">0</div></div>
    <div class="card"><div class="lbl">Đang check</div><div class="val" id="sDisp">0</div></div>
    <div class="card"><div class="lbl">Đã xong</div><div class="val" id="sDone">0</div></div>
    <div class="card"><div class="lbl">Chờ Client kéo</div><div class="val" id="sOutbox">0</div></div>
  </div>

  <div class="box">
    <h2 id="wTitle">Worker Check</h2>
    <table>
      <thead><tr><th>URL</th><th>Trạng thái</th><th>Luồng</th><th>Tổng tài khoản</th></tr></thead>
      <tbody id="wBody"></tbody>
    </table>
  </div>

  <div class="box">
    <h2 id="sTitle">Worker Service</h2>
    <table>
      <thead><tr><th>URL</th><th>Trạng thái</th><th>Đang quét</th><th>Hàng đợi / Đã quét</th><th>Thao tác</th></tr></thead>
      <tbody id="sBody"></tbody>
    </table>
  </div>

  <div class="box">
    <h2 id="pTitle">Proxy Server</h2>
    <table>
      <thead><tr><th>URL</th><th>Trạng thái</th><th>Sẵn sàng</th><th>Đã đổi IP</th></tr></thead>
      <tbody id="pBody"></tbody>
    </table>
  </div>
</div>

<script>
function stateClass(st) {
  if (st === 'RUNNING') return 'st-run';
  if (st === 'IDLE' || st === 'COMPLETED' || st === 'READY') return 'st-ok';
  if (st.indexOf('LƯU LƯỢNG') >= 0) return 'st-warn';
  return 'st-err';
}
function renderRows(tbodyId, rows, withMailAction = false) {
  const tb = document.getElementById(tbodyId);
  const cols = withMailAction ? 5 : 4;
  if (!rows || rows.length === 0) {
    tb.innerHTML = '<tr><td colspan="' + cols + '" style="color:#888">Chưa có worker</td></tr>';
    return;
  }
  tb.innerHTML = rows.map(r => {
    const cleanUrl = String(r.url || '').replace(/\\/+$/, '');
    const actionCell = withMailAction
      ? '<td><a class="btn-mail" href="' + cleanUrl + '/mail" target="_blank" rel="noopener">Mở mail</a></td>'
      : '';
    return '<tr><td>' + cleanUrl + '</td>' +
      '<td class="' + stateClass(r.state) + '">' + r.state + '</td>' +
      '<td>' + r.active_threads + '</td>' +
      '<td>' + r.total_accounts + '</td>' +
      actionCell + '</tr>';
  }).join('');
}
function applyData(d) {
  const st = d.stats || {};
  document.getElementById('sTotal').textContent = st.total || 0;
  document.getElementById('sPending').textContent = st.pending || 0;
  document.getElementById('sDisp').textContent = st.dispatched || 0;
  document.getElementById('sDone').textContent = st.done || 0;
  document.getElementById('sOutbox').textContent = st.outbox_to_client || 0;
  document.getElementById('wTitle').textContent = 'Worker Check: ' + (d.online_workers || 0) + '/' + (d.total_workers || 0) + ' Online';
  document.getElementById('sTitle').textContent = 'Worker Service: ' + (d.online_services || 0) + '/' + (d.total_services || 0) + ' Online';
  document.getElementById('pTitle').textContent = 'Proxy Server: ' + (d.online_proxies || 0) + '/' + (d.total_proxies || 0) + ' Online';
  renderRows('wBody', d.workers || [], false);
  renderRows('sBody', d.services || [], true);
  renderRows('pBody', d.proxy_servers || [], false);
  document.getElementById('updated').textContent = 'Cập nhật lúc: ' + new Date().toLocaleTimeString();
}
async function loadStatus() {
  try {
    const r = await fetch('/status');
    if (r.ok) applyData(await r.json());
  } catch (e) {}
}
async function refreshNow() {
  const btn = document.getElementById('btnRefresh');
  btn.disabled = true;
  btn.textContent = 'Đang kiểm tra...';
  try {
    const r = await fetch('/refresh_status', { method: 'POST' });
    if (r.ok) applyData(await r.json());
  } finally {
    btn.disabled = false;
    btn.textContent = 'Làm mới trạng thái';
  }
}
loadStatus();
setInterval(loadStatus, 5000);
</script>
</body>
</html>
"""
