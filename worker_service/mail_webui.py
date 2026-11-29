"""Giao diện đọc mail kiểu Outlook Web cho worker_service (truy vấn SQLite đã tải sẵn)."""

MAIL_WEBUI_HTML = """<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Hộp thư Docker</title>
<style>
  * { box-sizing: border-box; }
  html, body { height: 100%; margin: 0; font-family: "Segoe UI", Arial, sans-serif; background: #f3f2f1; color: #201f1e; font-size: 13px; }
  .app { display: flex; flex-direction: column; height: 100vh; }
  .topbar { display: flex; align-items: center; gap: 12px; padding: 8px 16px; background: #0f6cbd; color: #fff; flex-shrink: 0; }
  .brand { font-size: 16px; font-weight: 600; white-space: nowrap; }
  .search-box { display: flex; align-items: center; gap: 6px; flex: 1; max-width: 620px; }
  .search-box input { flex: 1; border: 0; border-radius: 4px; padding: 7px 10px; font-size: 13px; outline: none; background: #fff; color: #201f1e; }
  .btn { border: 0; border-radius: 4px; padding: 7px 12px; cursor: pointer; font-weight: 600; font-size: 12px; }
  .btn:disabled { opacity: 0.6; cursor: default; }
  .btn-light { background: #ffffff; color: #0f6cbd; }
  .btn-primary { background: #0f6cbd; color: #ffffff; }
  .btn-subtle { background: #edebe9; color: #323130; }
  .btn-check { background: #107c10; color: #ffffff; }
  .stats { margin-left: auto; font-size: 12px; white-space: nowrap; opacity: 0.95; }

  .workspace { display: flex; flex: 1; min-height: 0; }
  .col-left { width: 280px; min-width: 240px; background: #faf9f8; border-right: 1px solid #e1dfdd; display: flex; flex-direction: column; }
  .panel-head { padding: 10px 12px; border-bottom: 1px solid #e1dfdd; background: #f3f2f1; display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .panel-title { font-weight: 600; color: #323130; }
  .acct-filter { padding: 8px 10px; border-bottom: 1px solid #edebe9; }
  .acct-filter input { width: 100%; border: 1px solid #d2d0ce; border-radius: 4px; padding: 6px 8px; font-size: 12px; outline: none; }
  .acct-list { flex: 1; overflow-y: auto; }
  .acct-item { padding: 9px 12px; border-bottom: 1px solid #edebe9; cursor: pointer; }
  .acct-item:hover { background: #f3f2f1; }
  .acct-item.active { background: #deecf9; border-left: 3px solid #0f6cbd; padding-left: 9px; }
  .acct-email { font-weight: 600; word-break: break-all; margin-bottom: 4px; }
  .acct-meta { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; font-size: 11px; color: #605e5c; }
  .pill { display: inline-block; padding: 1px 6px; border-radius: 3px; font-size: 11px; font-weight: 600; }
  .pill-live { background: #dff6dd; color: #107c10; }
  .pill-dead { background: #fde7e9; color: #a80000; }
  .pill-unk { background: #edebe9; color: #605e5c; }
  .pill-svc { background: #e1dfdd; color: #323130; }

  .folders-box { border-top: 1px solid #e1dfdd; max-height: 220px; overflow-y: auto; background: #f3f2f1; }
  .folder-item { display: flex; justify-content: space-between; align-items: center; padding: 7px 12px; cursor: pointer; font-size: 12px; }
  .folder-item:hover { background: #e1dfdd; }
  .folder-item.active { background: #cfe4fa; color: #004578; font-weight: 600; }

  .col-mid { width: 340px; min-width: 280px; background: #ffffff; border-right: 1px solid #e1dfdd; display: flex; flex-direction: column; }
  .msg-list { flex: 1; overflow-y: auto; }
  .msg-item { padding: 10px 12px; border-bottom: 1px solid #edebe9; cursor: pointer; }
  .msg-item:hover { background: #f3f2f1; }
  .msg-item.active { background: #cfe4fa; }
  .msg-top { display: flex; justify-content: space-between; align-items: baseline; gap: 8px; margin-bottom: 2px; }
  .msg-sender { font-weight: 600; color: #201f1e; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .msg-date { font-size: 11px; color: #605e5c; white-space: nowrap; }
  .msg-subj { font-size: 13px; color: #201f1e; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; margin-bottom: 2px; }
  .msg-unread .msg-subj { font-weight: 700; color: #0f6cbd; }
  .msg-prev { font-size: 12px; color: #605e5c; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .msg-tags { margin-top: 4px; display: flex; gap: 6px; font-size: 11px; color: #0f6cbd; }

  .col-right { flex: 1; min-width: 0; background: #ffffff; display: flex; flex-direction: column; }
  .reader-bar { padding: 10px 16px; border-bottom: 1px solid #e1dfdd; background: #faf9f8; display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
  .reader-acct { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .reader-actions { display: flex; align-items: center; gap: 8px; }
  .token-msg { font-size: 12px; color: #605e5c; }

  .mail-view { flex: 1; display: flex; flex-direction: column; min-height: 0; overflow-y: auto; }
  .mail-head { padding: 16px 20px 12px; border-bottom: 1px solid #edebe9; }
  .mail-subject { font-size: 19px; font-weight: 600; margin: 0 0 12px; color: #201f1e; word-break: break-word; }
  .sender-row { display: flex; align-items: flex-start; gap: 12px; }
  .avatar { width: 38px; height: 38px; border-radius: 50%; background: #0f6cbd; color: #fff; display: flex; align-items: center; justify-content: center; font-weight: 700; font-size: 15px; flex-shrink: 0; }
  .sender-meta { flex: 1; min-width: 0; }
  .sender-line { display: flex; justify-content: space-between; align-items: baseline; gap: 10px; flex-wrap: wrap; }
  .sender-name { font-weight: 600; font-size: 14px; }
  .sender-addr { color: #605e5c; font-size: 12px; }
  .recip-line { font-size: 12px; color: #605e5c; margin-top: 3px; word-break: break-word; }
  .att-bar { display: flex; flex-wrap: wrap; gap: 8px; padding: 10px 20px; background: #faf9f8; border-bottom: 1px solid #edebe9; }
  .att-chip { display: inline-flex; align-items: center; gap: 6px; padding: 5px 10px; background: #fff; border: 1px solid #d2d0ce; border-radius: 4px; text-decoration: none; color: #201f1e; font-size: 12px; }
  .att-chip:hover { border-color: #0f6cbd; color: #0f6cbd; }
  .mail-body-wrap { flex: 1; padding: 0; min-height: 300px; }
  .mail-frame { width: 100%; height: 100%; min-height: 420px; border: 0; display: block; background: #fff; }
  .mail-text { padding: 18px 20px; white-space: pre-wrap; word-break: break-word; font-family: "Segoe UI", Arial, sans-serif; line-height: 1.5; }
  .empty { padding: 28px 16px; text-align: center; color: #605e5c; }
</style>
</head>
<body>
<div class="app">
  <div class="topbar">
    <div class="brand">Hộp thư Docker</div>
    <div class="search-box">
      <input id="searchInput" type="text" placeholder="Tìm nhanh tiêu đề, người gửi, nội dung...">
      <button class="btn btn-light" id="btnSearch" onclick="runSearch()">Tìm</button>
      <button class="btn btn-subtle" id="btnClearSearch" onclick="clearSearch()" style="display:none">Xóa tìm</button>
    </div>
    <div class="stats" id="topStats">Đang tải...</div>
  </div>

  <div class="workspace">
    <div class="col-left">
      <div class="panel-head">
        <span class="panel-title">Tài khoản</span>
        <button class="btn btn-check" id="btnCheckAll" onclick="checkAllTokens()">Check tất cả</button>
      </div>
      <div class="acct-filter">
        <input id="acctFilter" type="text" placeholder="Lọc email hoặc dịch vụ..." oninput="filterAccountsLocal()">
      </div>
      <div class="acct-list" id="acctList"></div>
      <div class="folders-box" id="folderBox" style="display:none"></div>
    </div>

    <div class="col-mid">
      <div class="panel-head">
        <span class="panel-title" id="listTitle">Danh sách thư</span>
      </div>
      <div class="msg-list" id="msgList">
        <div class="empty">Chọn một tài khoản để xem thư</div>
      </div>
    </div>

    <div class="col-right">
      <div class="reader-bar" id="readerBar">
        <div class="reader-acct" id="readerAcct">
          <span>Chưa chọn tài khoản</span>
        </div>
        <div class="reader-actions">
          <span class="token-msg" id="tokenMsg"></span>
          <button class="btn btn-check" id="btnCheckToken" onclick="checkCurrentToken()" disabled>Check token</button>
        </div>
      </div>
      <div class="mail-view" id="mailView">
        <div class="empty">Chọn một thư để đọc đầy đủ</div>
      </div>
    </div>
  </div>
</div>

<script>
const S = {
  accounts: [],
  filteredAccounts: [],
  selectedAccount: '',
  selectedFolder: '',
  messages: [],
  selectedMsgUid: '',
  searchMode: false,
  lastQuery: ''
};

function esc(v) {
  return String(v == null ? '' : v)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function fmtDate(iso) {
  if (!iso) return '';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return esc(iso);
  return d.toLocaleString('vi-VN');
}

function fmtShortDate(iso) {
  if (!iso) return '';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return esc(iso);
  const now = new Date();
  if (d.toDateString() === now.toDateString()) {
    return d.toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit' });
  }
  return d.toLocaleDateString('vi-VN');
}

function fmtBytes(n) {
  const b = Number(n || 0);
  if (b < 1024) return b + ' B';
  if (b < 1048576) return Math.round(b / 1024) + ' KB';
  return (b / 1048576).toFixed(1) + ' MB';
}

function tokenBadge(st) {
  if (st === 'live') return '<span class="pill pill-live">Live</span>';
  if (st === 'dead') return '<span class="pill pill-dead">Die</span>';
  return '<span class="pill pill-unk">Chưa check</span>';
}

async function loadAccounts(keepSelection = true) {
  const r = await fetch('/api/mail/accounts');
  if (!r.ok) return;
  const data = await r.json();
  S.accounts = data.accounts || [];
  const st = data.stats || {};
  document.getElementById('topStats').textContent =
    (st.total_accounts || 0) + ' tài khoản · ' + (st.total_messages || 0) + ' thư';
  filterAccountsLocal();
  if (keepSelection && S.selectedAccount) {
    renderReaderHeader();
  } else if (!S.selectedAccount && S.accounts.length > 0) {
    selectAccount(S.accounts[0].account_key);
  }
}

function filterAccountsLocal() {
  const q = (document.getElementById('acctFilter').value || '').trim().toLowerCase();
  S.filteredAccounts = !q
    ? S.accounts
    : S.accounts.filter(a =>
        a.email.toLowerCase().includes(q) ||
        a.account.toLowerCase().includes(q) ||
        (a.services || []).join(',').toLowerCase().includes(q)
      );
  renderAccounts();
}

function renderAccounts() {
  const box = document.getElementById('acctList');
  if (!S.filteredAccounts.length) {
    box.innerHTML = '<div class="empty">Chưa có tài khoản</div>';
    return;
  }
  box.innerHTML = S.filteredAccounts.map(a => {
    const active = a.account_key === S.selectedAccount ? ' active' : '';
    const svcs = (a.services || []).slice(0, 3).map(s => '<span class="pill pill-svc">' + esc(s) + '</span>').join('');
    return '<div class="acct-item' + active + '" data-key="' + esc(a.account_key) + '" onclick="selectAccount(this.dataset.key)">' +
      '<div class="acct-email">' + esc(a.email) + '</div>' +
      '<div class="acct-meta">' + tokenBadge(a.token_status) +
      '<span>' + (a.mail_count || 0) + ' thư</span>' + svcs + '</div></div>';
  }).join('');
}

async function selectAccount(accountKey) {
  S.selectedAccount = accountKey;
  S.selectedFolder = '';
  S.searchMode = false;
  document.getElementById('btnClearSearch').style.display = 'none';
  renderAccounts();
  renderReaderHeader();
  await Promise.all([loadFolders(accountKey), loadMessages(accountKey, '')]);
}

function renderReaderHeader() {
  const acct = S.accounts.find(a => a.account_key === S.selectedAccount);
  const el = document.getElementById('readerAcct');
  const btn = document.getElementById('btnCheckToken');
  if (!acct) {
    el.innerHTML = '<span>Chưa chọn tài khoản</span>';
    btn.disabled = true;
    return;
  }
  btn.disabled = false;
  const svcs = (acct.services || []).map(s => '<span class="pill pill-svc">' + esc(s) + '</span>').join(' ');
  el.innerHTML = '<strong>' + esc(acct.email) + '</strong> ' + tokenBadge(acct.token_status) + ' ' + svcs;
  document.getElementById('tokenMsg').textContent = acct.token_error || '';
}

async function loadFolders(accountKey) {
  const fBox = document.getElementById('folderBox');
  const r = await fetch('/api/mail/folders?account=' + encodeURIComponent(accountKey));
  if (!r.ok) { fBox.style.display = 'none'; return; }
  const data = await r.json();
  const folders = data.folders || [];
  const total = folders.reduce((s, f) => s + (f.count || 0), 0);
  let html = '<div class="folder-item' + (S.selectedFolder === '' ? ' active' : '') + '" data-fid="" onclick="pickFolder(this.dataset.fid)"><span>Tất cả thư</span><span>' + total + '</span></div>';
  html += folders.map(f => {
    const act = S.selectedFolder === f.folder_id ? ' active' : '';
    return '<div class="folder-item' + act + '" data-fid="' + esc(f.folder_id) + '" onclick="pickFolder(this.dataset.fid)">' +
      '<span>' + esc(f.display_name) + '</span><span>' + f.count + '</span></div>';
  }).join('');
  fBox.innerHTML = html;
  fBox.style.display = 'block';
}

async function pickFolder(folderId) {
  S.selectedFolder = folderId;
  S.searchMode = false;
  await loadFolders(S.selectedAccount);
  await loadMessages(S.selectedAccount, folderId);
}

async function loadMessages(accountKey, folderId) {
  document.getElementById('listTitle').textContent = 'Danh sách thư';
  const url = '/api/mail/messages?account=' + encodeURIComponent(accountKey) + '&folder=' + encodeURIComponent(folderId || '');
  const r = await fetch(url);
  if (!r.ok) return;
  const data = await r.json();
  S.messages = data.messages || [];
  renderMessageList();
  if (S.messages.length > 0) {
    openMessage(S.messages[0].msg_uid);
  } else {
    document.getElementById('mailView').innerHTML = '<div class="empty">Thư mục này chưa có thư</div>';
  }
}

function renderMessageList() {
  const list = document.getElementById('msgList');
  if (!S.messages.length) {
    list.innerHTML = '<div class="empty">Không tìm thấy thư phù hợp</div>';
    return;
  }
  list.innerHTML = S.messages.map(m => {
    const act = m.msg_uid === S.selectedMsgUid ? ' active' : '';
    const unread = m.is_read ? '' : ' msg-unread';
    const sender = m.from_name || m.from_address || 'Không rõ';
    const subj = m.subject || 'Không có tiêu đề';
    const extra = S.searchMode && m.account_email ? '<span>' + esc(m.account_email) + '</span>' : '';
    const ftag = m.folder_name ? '<span>' + esc(m.folder_name) + '</span>' : '';
    const att = m.has_attachments ? '<span>Đính kèm</span>' : '';
    return '<div class="msg-item' + act + unread + '" data-uid="' + esc(m.msg_uid) + '" onclick="openMessage(this.dataset.uid)">' +
      '<div class="msg-top"><span class="msg-sender">' + esc(sender) + '</span>' +
      '<span class="msg-date">' + fmtShortDate(m.received_at) + '</span></div>' +
      '<div class="msg-subj">' + esc(subj) + '</div>' +
      '<div class="msg-prev">' + esc(m.body_preview || '') + '</div>' +
      ((extra || ftag || att) ? '<div class="msg-tags">' + extra + ftag + att + '</div>' : '') +
      '</div>';
  }).join('');
}

async function runSearch() {
  const q = (document.getElementById('searchInput').value || '').trim();
  if (!q) { clearSearch(); return; }
  S.searchMode = true;
  S.lastQuery = q;
  document.getElementById('btnClearSearch').style.display = 'inline-block';
  document.getElementById('listTitle').textContent = 'Kết quả tìm kiếm';
  const r = await fetch('/api/mail/search?q=' + encodeURIComponent(q));
  if (!r.ok) return;
  const data = await r.json();
  S.messages = data.messages || [];
  renderMessageList();
  if (S.messages.length > 0) {
    openMessage(S.messages[0].msg_uid);
  } else {
    document.getElementById('mailView').innerHTML = '<div class="empty">Không có thư nào khớp từ khóa</div>';
  }
}

function clearSearch() {
  document.getElementById('searchInput').value = '';
  document.getElementById('btnClearSearch').style.display = 'none';
  S.searchMode = false;
  if (S.selectedAccount) {
    loadMessages(S.selectedAccount, S.selectedFolder);
  } else {
    S.messages = [];
    renderMessageList();
  }
}

function sanitizeMailHtml(rawHtml) {
  let clean = String(rawHtml || '');
  clean = clean.replace(/<script\\b[^<]*(?:(?!<\\/script>)<[^<]*)*<\\/script>/gi, '');
  clean = clean.replace(/\\son[a-z]+\\s*=\\s*("[^"]*"|'[^']*'|[^\\s>]+)/gi, '');
  return '<!DOCTYPE html><html><head><meta charset="utf-8"><base target="_blank">' +
    '<style>body{margin:16px 20px;font-family:"Segoe UI",Arial,sans-serif;font-size:14px;color:#201f1e;word-break:break-word;}img{max-width:100%;height:auto;}table{max-width:100%;}</style>' +
    '</head><body>' + clean + '</body></html>';
}

async function openMessage(msgUid) {
  S.selectedMsgUid = msgUid;
  renderMessageList();
  const r = await fetch('/api/mail/message?id=' + encodeURIComponent(msgUid));
  if (!r.ok) return;
  const data = await r.json();
  const m = data.message;
  if (!m) return;

  if (m.account_key && m.account_key !== S.selectedAccount) {
    S.selectedAccount = m.account_key;
    renderAccounts();
    renderReaderHeader();
    loadFolders(m.account_key);
  }

  const fromDisplay = m.from_name ? (m.from_name + ' <' + m.from_address + '>') : (m.from_address || 'Không rõ');
  const avatarChar = (m.from_name || m.from_address || '?').trim().charAt(0).toUpperCase() || '?';
  const toTxt = (m.to || []).map(x => x.address || x.name).filter(Boolean).join(', ');
  const ccTxt = (m.cc || []).map(x => x.address || x.name).filter(Boolean).join(', ');
  const visibleAtts = (m.attachments || []).filter(a => !a.isInline);

  let attHtml = '';
  if (visibleAtts.length > 0) {
    attHtml = '<div class="att-bar">' + visibleAtts.map(a => {
      const dl = '/api/mail/attachment?msg_id=' + encodeURIComponent(m.msg_uid) + '&att_id=' + encodeURIComponent(a.id);
      return '<a class="att-chip" href="' + dl + '" target="_blank">' +
        '<span>' + esc(a.name) + '</span><span>' + fmtBytes(a.size) + '</span></a>';
    }).join('') + '</div>';
  }

  let bodyHtml = '';
  if ((m.body_type || 'html').toLowerCase() === 'html') {
    bodyHtml = '<div class="mail-body-wrap"><iframe class="mail-frame" id="mailFrame" sandbox="allow-same-origin allow-popups" referrerpolicy="no-referrer"></iframe></div>';
  } else {
    bodyHtml = '<div class="mail-text">' + esc(m.body_content || '') + '</div>';
  }

  document.getElementById('mailView').innerHTML =
    '<div class="mail-head">' +
      '<div class="mail-subject">' + esc(m.subject || 'Không có tiêu đề') + '</div>' +
      '<div class="sender-row">' +
        '<div class="avatar">' + esc(avatarChar) + '</div>' +
        '<div class="sender-meta">' +
          '<div class="sender-line">' +
            '<span><span class="sender-name">' + esc(fromDisplay) + '</span></span>' +
            '<span class="sender-addr">' + fmtDate(m.received_at) + '</span>' +
          '</div>' +
          (toTxt ? '<div class="recip-line">Đến: ' + esc(toTxt) + '</div>' : '') +
          (ccTxt ? '<div class="recip-line">CC: ' + esc(ccTxt) + '</div>' : '') +
        '</div>' +
      '</div>' +
    '</div>' + attHtml + bodyHtml;

  const frame = document.getElementById('mailFrame');
  if (frame) {
    frame.srcdoc = sanitizeMailHtml(m.body_content || '');
    frame.onload = function() {
      try {
        frame.style.height = '420px';
        const h = frame.contentWindow.document.documentElement.scrollHeight;
        frame.style.height = Math.max(420, h + 24) + 'px';
      } catch (e) {}
    };
  }
}

async function checkCurrentToken() {
  if (!S.selectedAccount) return;
  const btn = document.getElementById('btnCheckToken');
  btn.disabled = true;
  btn.textContent = 'Đang check...';
  document.getElementById('tokenMsg').textContent = '';
  try {
    const r = await fetch('/api/mail/check_token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ account_key: S.selectedAccount })
    });
    if (r.ok) {
      await loadAccounts(true);
    }
  } finally {
    btn.disabled = false;
    btn.textContent = 'Check token';
  }
}

async function checkAllTokens() {
  const btn = document.getElementById('btnCheckAll');
  btn.disabled = true;
  btn.textContent = 'Đang check...';
  try {
    const r = await fetch('/api/mail/check_all_tokens', { method: 'POST' });
    if (r.ok) {
      await loadAccounts(true);
    }
  } finally {
    btn.disabled = false;
    btn.textContent = 'Check tất cả';
  }
}

document.getElementById('searchInput').addEventListener('keydown', function(e) {
  if (e.key === 'Enter') runSearch();
});

loadAccounts(false);
</script>
</body>
</html>
"""
