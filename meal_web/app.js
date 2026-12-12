/* 우리집 식사 기록 — 서버 /meal/api/* 와 이야기하는 작은 웹앱 (빌드 도구 없이 그대로 서빙). */
'use strict';

const MEAL = {
  breakfast: { ko: '아침', e: '🌅' },
  lunch: { ko: '점심', e: '🌞' },
  dinner: { ko: '저녁', e: '🌙' },
  snack: { ko: '간식', e: '🍪' },
};
const GROUP_EMOJI = { grains: '🍚', protein: '🍗', vegetables: '🥦', fruits: '🍎', dairy: '🥛' };
const GROUP_STATE = { good: '충분해요 👍', low: '조금 더 먹어요', none: '아직 안 먹었어요' };
const AGE_EMOJI = { toddler: '👶', child: '🧒', teen: '🧑', adult: '🧑‍💼', senior: '👵' };
const COLORS = ['#4f46e5', '#0e7490', '#c2410c', '#be185d', '#15803d', '#7c3aed', '#b45309', '#475569'];
const PHOTO_MAX = 1280;   // 분석용 사진 긴 변(px)
const THUMB_MAX = 480;    // 저장용 작은 사진
const POLL_MS = 3000;
const POLL_LIMIT = 40;    // 2분이면 서버가 멈춘 분석을 실패로 돌린다
const FAMILY = 'family';
// 앱이 가입 때 고른 역할(자녀·부모님…)을 알려 준다 — 나이를 따로 묻지 않으려고.
const ROLE_HINT = new URLSearchParams(window.location.search).get('role') || '';

const S = {
  me: null, people: [], ai: false, isAdmin: false, ageGroups: [],
  date: todayStr(), who: null, day: null, reco: null, recoFor: '', recoLoading: false,
  polls: 0, pollTimer: null, planned: new Set(), uploading: false,
};
const $app = document.getElementById('app');
const $photo = document.getElementById('photoInput');

/* ── 도우미 ─────────────────────────────────────────────────────────────── */
function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
function pad(n) { return String(n).padStart(2, '0'); }
function todayStr() { const d = new Date(); return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`; }
function addDays(s, n) { const d = new Date(`${s}T12:00:00`); d.setDate(d.getDate() + n); return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`; }
function dayLabel(s) {
  const d = new Date(`${s}T12:00:00`);
  const base = `${d.getMonth() + 1}월 ${d.getDate()}일 (${'일월화수목금토'[d.getDay()]})`;
  if (s === todayStr()) return `오늘 · ${base}`;
  if (s === addDays(todayStr(), -1)) return `어제 · ${base}`;
  if (s === addDays(todayStr(), 1)) return `내일 · ${base}`;
  return base;
}
function nowTime() { const d = new Date(); return `${pad(d.getHours())}:${pad(d.getMinutes())}`; }
function guessMealType() {
  const h = new Date().getHours() + new Date().getMinutes() / 60;
  if (h < 10.5) return 'breakfast';
  if (h < 14.5) return 'lunch';
  if (h >= 17 && h < 21.5) return 'dinner';
  return 'snack';
}
function person(uid) { return S.people.find((p) => p.user_id === uid); }
function colorOf(uid) { const i = S.people.findIndex((p) => p.user_id === uid); return COLORS[(i < 0 ? 0 : i) % COLORS.length]; }
function initial(name) { return esc((name || '?').trim().slice(0, 1)); }
function fmt(n) { return Number(n || 0).toLocaleString('ko-KR'); }
function canEditAge(uid) { return uid === S.me || S.isAdmin; }
/** 사진을 올리면 누구 식사가 되는지: 보고 있는 사람, '가족 모두'면 나 */
function uploadTarget() { return S.who && S.who !== FAMILY ? S.who : S.me; }
function defaultMealType() { return S.date === todayStr() ? guessMealType() : 'lunch'; }
/** '내 점심' / '민준의 점심' */
function whoseMeal(uid, type) {
  const p = person(uid);
  const m = MEAL[type] || MEAL.snack;
  return `${!p || p.is_me ? '내' : `${p.name}의`} ${m.ko}`;
}
/** 받침이 있으면 a, 없으면 b — '아빠는' / '동생은' */
function josa(word, a, b) {
  const c = (word || '').charCodeAt(word.length - 1);
  if (c >= 0xac00 && c <= 0xd7a3) return word + ((c - 0xac00) % 28 ? a : b);
  return `${word}${a}(${b})`;
}

let toastTimer = null;
function toast(msg) {
  document.querySelector('.toast')?.remove();
  const t = document.createElement('div');
  t.className = 'toast'; t.setAttribute('role', 'status'); t.textContent = msg;
  document.body.appendChild(t);
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => t.remove(), 2600);
}

async function api(path, { method = 'GET', body } = {}) {
  const res = await fetch(`api/${path}`, {
    method, credentials: 'same-origin',
    headers: body ? { 'Content-Type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  let data = null;
  try { data = await res.json(); } catch (_) { data = null; }
  if (!res.ok) {
    const err = new Error((data && data.detail) || '잠시 뒤 다시 해 주세요');
    err.status = res.status;
    throw err;
  }
  return data;
}

/* ── 사진 줄이기: 큰 사진을 그대로 올리면 느리고 데이터가 많이 든다 ───────── */
async function loadBitmap(file) {
  if (window.createImageBitmap) {
    try { return await createImageBitmap(file, { imageOrientation: 'from-image' }); } catch (_) { /* 아래로 */ }
  }
  return new Promise((resolve, reject) => {
    const url = URL.createObjectURL(file);
    const img = new Image();
    img.onload = () => { URL.revokeObjectURL(url); resolve(img); };
    img.onerror = () => { URL.revokeObjectURL(url); reject(new Error('사진을 열지 못했어요')); };
    img.src = url;
  });
}
function toJpeg(src, max, quality) {
  const w = src.width; const h = src.height;
  const scale = Math.min(1, max / Math.max(w, h));
  const c = document.createElement('canvas');
  c.width = Math.round(w * scale); c.height = Math.round(h * scale);
  c.getContext('2d').drawImage(src, 0, 0, c.width, c.height);
  return c.toDataURL('image/jpeg', quality);
}

/* ── 그리기 ─────────────────────────────────────────────────────────────── */
function render() {
  if (!S.day) return;
  const isFamily = S.who === FAMILY;
  const canNext = S.date < todayStr();
  $app.innerHTML = `
    <header class="top"><h1>🍚 우리집 식사 기록</h1></header>
    <nav class="datebar" aria-label="날짜 고르기">
      <button class="iconbtn" data-act="prev" aria-label="전날 보기">◀</button>
      <div class="day">${esc(dayLabel(S.date))}</div>
      <button class="iconbtn" data-act="next" aria-label="다음날 보기" ${canNext ? '' : 'disabled'}>▶</button>
    </nav>
    ${renderPeople()}
    <section class="card" style="padding:12px">
      <button class="cta" data-act="photo" ${S.uploading ? 'disabled' : ''}><span class="emoji" aria-hidden="true">📷</span>${S.uploading ? '올리는 중…' : '사진 찍어 올리기'}</button>
      <p class="small muted center" style="margin:8px 4px 0">${esc(whoseMeal(uploadTarget(), defaultMealType()))}으로 바로 저장돼요. 틀리면 사진을 눌러 고쳐요.</p>
      <button class="linkbtn" data-act="manual">✏️ 사진 없이 메뉴만 적기</button>
      ${S.ai ? '' : '<p class="small muted" style="margin:4px 8px 0">지금은 사진 분석이 준비 중이라 사진과 메뉴만 저장돼요.</p>'}
    </section>
    ${isFamily ? renderFamily() : renderPerson()}
  `;
}

function renderPeople() {
  const chip = (uid, name, bg, label) => `
    <button class="person" data-act="who" data-uid="${esc(uid)}" aria-pressed="${S.who === uid}">
      <span class="avatar" style="background:${bg}" aria-hidden="true">${label}</span>
      <span class="pname">${esc(name)}</span>
    </button>`;
  return `<nav class="people" aria-label="누구의 식사를 볼까요">
    ${chip(FAMILY, '가족 모두', '#64748b', '👨‍👩‍👧')}
    ${S.people.map((p) => chip(p.user_id, p.is_me ? `${p.name} (나)` : p.name, colorOf(p.user_id), initial(p.name))).join('')}
  </nav>`;
}

function renderAgeLine() {
  const p = person(S.who);
  if (!p) return '';
  const g = S.ageGroups.find((x) => x.key === p.age_group);
  if (!g) return '';
  const change = canEditAge(p.user_id) ? ' <button class="linkbtn inline" data-act="age-open">바꾸기</button>' : '';
  return `<p class="small muted center" style="margin:4px 0 16px">${AGE_EMOJI[g.key] || '🎂'} ${esc(g.label)} 기준으로 영양과 메뉴를 맞췄어요.${change}</p>`;
}

function logsOf(uid) { return S.day.logs.filter((l) => l.user_id === uid); }

function mealRow(l, showName) {
  const m = MEAL[l.meal_type] || MEAL.snack;
  const a = l.analysis;
  let status = '';
  if (l.status === 'analyzing') status = '<span class="pill orange"><span class="spin" aria-hidden="true">🔍</span> 살펴보는 중…</span>';
  else if (l.status === 'failed') status = `<span class="pill bad">분석 못 함 · 눌러서 다시</span>`;
  else if (l.status === 'not_food') status = '<span class="pill bad">음식 사진이 아니에요</span>';
  else if (a) status = `<span class="pill orange">${fmt(a.kcal)} kcal</span>`;
  const thumb = l.has_photo
    ? `<img class="thumb" src="api/photo/${encodeURIComponent(l.id)}" alt="" loading="lazy">`
    : `<span class="thumb" aria-hidden="true">${m.e}</span>`;
  const who = showName ? `${esc(l.name)} · ` : '';
  return `<button class="meal" data-act="detail" data-id="${esc(l.id)}">
    ${thumb}
    <span class="info">
      <span class="title">${esc(l.menu || (l.status === 'analyzing' ? '무엇인지 살펴보는 중' : '이름 없는 식사'))}</span><br>
      <span class="meta">${who}${m.e} ${m.ko}${l.eaten_time ? ` · ${esc(l.eaten_time)}` : ''}</span><br>
      ${status}
    </span>
  </button>`;
}

function renderPerson() {
  const logs = logsOf(S.who);
  const sum = S.day.summaries[S.who];
  const list = logs.length
    ? logs.map((l) => mealRow(l, false)).join('')
    : '<p class="muted" style="margin:0">아직 기록이 없어요. 위 버튼으로 첫 식사를 남겨 보세요!</p>';
  return `
    <section class="card"><h2>🍽️ 먹은 것 <span class="tag">${logs.length}번</span></h2>${list}</section>
    ${sum && sum.meals ? renderSummary(sum) : ''}
    ${logs.length && !(sum && sum.meals) ? `<section class="card"><p class="muted" style="margin:0">📷 ${S.ai ? '사진으로 기록하면 열량과 영양을 알려 드려요.' : '사진 분석이 준비되면 열량과 영양을 알려 드려요.'}</p></section>` : ''}
    ${renderReco()}
    ${renderAgeLine()}
  `;
}

function renderSummary(sum) {
  const pct = Math.round((sum.totals.kcal / Math.max(1, sum.kcal_target)) * 100);
  const groups = sum.groups.map((g) => {
    const dots = '●'.repeat(Math.min(8, Math.round(g.have))) + '○'.repeat(Math.max(0, Math.min(8, Math.round(g.target)) - Math.min(8, Math.round(g.have))));
    return `<div class="group ${g.status}">
      <div class="gname"><span class="e" aria-hidden="true">${GROUP_EMOJI[g.key] || ''}</span>${esc(g.label)}</div>
      <div class="dots" aria-label="${g.have}번 먹음, 하루 기준 ${g.target}번">${dots}</div>
      <div class="state">${GROUP_STATE[g.status]}</div>
    </div>`;
  }).join('');
  const hints = sum.hints.length ? `<ul class="hints">${sum.hints.map((h) => `<li>💡 ${esc(h)}</li>`).join('')}</ul>` : '';
  return `<section class="card">
    <h2>📊 영양 한눈에 <span class="tag">${esc(sum.age_label)} 기준 · 어림값</span></h2>
    <div class="kcal"><b>${fmt(sum.totals.kcal)}</b><span>kcal</span><span class="muted small">/ 하루 기준 ${fmt(sum.kcal_target)} kcal</span></div>
    <div class="bar" role="img" aria-label="하루 기준의 ${pct}%"><i style="width:${Math.min(100, pct)}%"></i></div>
    <div class="small muted">하루 기준의 ${pct}%</div>
    <table class="nutri small" style="margin-top:10px">
      <tr><td>🍚 탄수화물 (밥·빵·면)</td><td>${fmt(sum.totals.carbs_g)} g</td></tr>
      <tr><td>🍗 단백질 (고기·생선·달걀·콩)</td><td>${fmt(sum.totals.protein_g)} g</td></tr>
      <tr><td>🧈 지방 (기름)</td><td>${fmt(sum.totals.fat_g)} g</td></tr>
      <tr><td>🧂 나트륨 (짠맛)</td><td>${fmt(sum.totals.sodium_mg)} mg</td></tr>
    </table>
    <div class="groups">${groups}</div>
    ${hints}
  </section>`;
}

function renderReco() {
  if (S.date > todayStr()) return '';
  const tomorrowLabel = S.date === todayStr() ? '내일' : '다음날';
  if (S.recoLoading && !S.reco) {
    return `<section class="card"><h2>🌟 ${tomorrowLabel}은 이렇게 먹어 볼까요?</h2><p class="muted">메뉴를 고르는 중… <span class="spin">🍳</span></p></section>`;
  }
  const r = S.reco;
  if (!r) return '';
  const rows = r.meals.map((m, i) => {
    const mt = MEAL[m.meal_type] || MEAL.snack;
    const key = `${r.for_date}|${m.meal_type}|${m.menu}`;
    const done = S.planned.has(key);
    return `<div class="reco">
      <span class="mt" aria-hidden="true">${mt.e}</span>
      <span class="info"><span class="small muted">${mt.ko}</span><br>
        <span class="title">${esc(m.menu)}</span><br><span class="why">${esc(m.why)}</span></span>
      <button class="btn ${done ? 'done' : ''}" data-act="plan" data-i="${i}" ${done ? 'disabled' : ''}>${done ? '넣었어요 ✓' : '식단에 넣기'}</button>
    </div>`;
  }).join('');
  return `<section class="card">
    <h2>🌟 ${tomorrowLabel}은 이렇게 먹어 볼까요?</h2>
    ${rows}
    ${r.tip ? `<div class="tip">💬 ${esc(r.tip)}</div>` : ''}
    ${r.notice ? `<p class="small muted">${esc(r.notice)}</p>` : ''}
    <div class="row" style="margin-top:10px">
      <button class="btn" data-act="reco-refresh">🔄 다른 메뉴 보기</button>
    </div>
    <p class="small muted" style="margin:8px 0 0">${r.source === 'ai' ? '인공지능이 오늘 식사를 보고 골랐어요.' : '오늘 부족했던 음식을 채우는 기본 추천이에요.'} '식단에 넣기'를 누르면 가족 식단표에 들어가요.</p>
  </section>`;
}

function renderFamily() {
  const rows = S.people.map((p) => {
    const sum = S.day.summaries[p.user_id] || { meals: 0, logged: 0, groups: [], totals: { kcal: 0 } };
    const need = sum.meals ? sum.groups.filter((g) => g.status !== 'good').map((g) => GROUP_EMOJI[g.key]).join(' ') : '';
    const line = sum.logged
      ? `${sum.logged}번 기록${sum.meals ? ` · ${fmt(sum.totals.kcal)} kcal` : ''}`
      : '아직 기록이 없어요';
    return `<button class="member" data-act="who" data-uid="${esc(p.user_id)}">
      <span class="avatar" style="background:${colorOf(p.user_id)}" aria-hidden="true">${initial(p.name)}</span>
      <span class="info"><b>${esc(p.name)}</b><br><span class="small muted">${line}</span>
        ${need ? `<br><span class="small">더 먹으면 좋아요: <span class="need">${need}</span></span>` : ''}</span>
      <span aria-hidden="true">›</span>
    </button>`;
  }).join('');
  const all = S.day.logs.length ? S.day.logs.map((l) => mealRow(l, true)).join('') : '';
  return `
    <section class="card"><h2>👨‍👩‍👧 가족 한눈에</h2>${rows}</section>
    ${all ? `<section class="card"><h2>🍽️ 가족이 먹은 것 <span class="tag">${S.day.logs.length}번</span></h2>${all}</section>` : ''}
  `;
}

/* ── 아래에서 올라오는 창 ──────────────────────────────────────────────── */
function openSheet(html, onClick) {
  closeSheet();
  const bg = document.createElement('div');
  bg.className = 'sheet-bg';
  bg.innerHTML = `<div class="sheet" role="dialog" aria-modal="true">${html}</div>`;
  bg.addEventListener('click', (e) => {
    if (e.target === bg) { closeSheet(); return; }
    const b = e.target.closest('[data-sact]');
    if (b) onClick(b.dataset.sact, b, bg);
  });
  document.body.appendChild(bg);
  document.body.style.overflow = 'hidden';
  // 입력칸에 바로 초점을 주면 휴대폰 자판이 튀어나와 화면을 가린다 — 버튼에만.
  bg.querySelector('button')?.focus({ preventScroll: true });
  return bg;
}
function closeSheet() {
  document.querySelector('.sheet-bg')?.remove();
  document.body.style.overflow = '';
}

/** 사진은 고르자마자 올린다 — 누가·언제는 지금 보는 사람과 시각으로 정하고, 틀리면 나중에 고친다. */
async function quickUpload(photo) {
  const uid = uploadTarget();
  const type = defaultMealType();
  S.uploading = true; render();
  try {
    const res = await api('logs', {
      method: 'POST',
      body: {
        user_id: uid, date: S.date, meal_type: type, menu: '',
        eaten_time: S.date === todayStr() ? nowTime() : null,
        photo: photo.full, thumb: photo.thumb,
      },
    });
    const where = whoseMeal(uid, type);
    if (res.status === 'analyzing') toast(`${where}으로 올렸어요! 영양을 살펴볼게요 🔍`);
    else toast(S.ai && res.notice ? res.notice : `${where}으로 저장했어요 👍`);
    S.uploading = false;
    await loadDay();
  } catch (e) {
    S.uploading = false; render();
    toast(e.message);
  }
}

function openManual() {
  const uid = uploadTarget();
  const type = defaultMealType();
  const sheet = openSheet(`
    <h2>✏️ 무엇을 먹었나요?</h2>
    <p class="muted" style="margin-top:-8px">${esc(whoseMeal(uid, type))}으로 저장돼요.</p>
    <input class="field" id="menuInput" maxlength="60" placeholder="예: 김치찌개와 밥" autocomplete="off" enterkeyhint="done">
    <div class="row" style="margin-top:18px">
      <button class="btn" data-sact="cancel">취소</button>
      <button class="btn primary" data-sact="save" style="flex:2">저장하기</button>
    </div>`, async (act, b, bg) => {
    if (act === 'cancel') { closeSheet(); return; }
    if (act !== 'save') return;
    const menu = bg.querySelector('#menuInput').value.trim();
    if (!menu) { toast('무엇을 먹었는지 적어 주세요'); bg.querySelector('#menuInput').focus(); return; }
    b.disabled = true; b.textContent = '저장하는 중…';
    try {
      await api('logs', {
        method: 'POST',
        body: { user_id: uid, date: S.date, meal_type: type, menu, eaten_time: S.date === todayStr() ? nowTime() : null },
      });
      closeSheet(); toast('저장했어요 👍');
      await loadDay();
    } catch (e) { toast(e.message); b.disabled = false; b.textContent = '저장하기'; }
  });
  // 메뉴만 적기는 글자를 쓰러 들어온 것이니 바로 자판을 띄운다.
  sheet.querySelector('#menuInput').focus();
}

function openAgePicker() {
  const p = person(S.who);
  if (!p) return;
  const html = `
    <h2>🎂 ${esc(josa(p.is_me ? '나' : p.name, '은', '는'))} 몇 살인가요?</h2>
    <p class="muted" style="margin-top:-8px">나이에 맞게 영양 기준과 추천 메뉴를 맞춰 드려요.</p>
    <div class="choices">${S.ageGroups.map((g) => `<button class="choice" data-sact="age" data-age="${g.key}" aria-pressed="${g.key === p.age_group}">${AGE_EMOJI[g.key] || ''} ${esc(g.label)}</button>`).join('')}</div>
    <div class="row" style="margin-top:16px"><button class="btn" data-sact="cancel">닫기</button></div>`;
  openSheet(html, async (act, b) => {
    if (act === 'cancel') { closeSheet(); return; }
    if (act !== 'age') return;
    try {
      await api('profile', { method: 'PUT', body: { user_id: p.user_id, age_group: b.dataset.age } });
      closeSheet();
      await loadMe(); S.reco = null; S.recoFor = ''; await loadDay();
      toast('나이에 맞게 맞춰 드릴게요');
    } catch (err) { toast(err.message); }
  });
}

function openDetail(id) {
  const l = S.day.logs.find((x) => x.id === id);
  if (!l) return;
  const a = l.analysis;
  const m = MEAL[l.meal_type] || MEAL.snack;
  const editable = S.day.editable.includes(l.id);
  const items = a && a.items.length ? `<h3>보이는 음식</h3><p style="margin:0">${a.items.map((i) => `${esc(i.name)}${i.amount ? ` (${esc(i.amount)})` : ''}`).join(', ')}</p>` : '';
  const nutri = a ? `<h3>영양 (어림값)</h3><table class="nutri">
      <tr><td>🔥 열량</td><td>${fmt(a.kcal)} kcal</td></tr>
      <tr><td>🍚 탄수화물</td><td>${fmt(a.carbs_g)} g</td></tr>
      <tr><td>🍗 단백질</td><td>${fmt(a.protein_g)} g</td></tr>
      <tr><td>🧈 지방</td><td>${fmt(a.fat_g)} g</td></tr>
      <tr><td>🍬 당류</td><td>${fmt(a.sugar_g)} g</td></tr>
      <tr><td>🌾 식이섬유</td><td>${fmt(a.fiber_g)} g</td></tr>
      <tr><td>🧂 나트륨</td><td>${fmt(a.sodium_mg)} mg</td></tr></table>` : '';
  const state = l.status === 'analyzing' ? '<p class="muted"><span class="spin">🔍</span> 영양을 살펴보는 중이에요…</p>'
    : (l.status === 'failed' || l.status === 'not_food') ? `<p class="pill bad">${esc(l.error || '분석하지 못했어요')}</p>` : '';
  const canAnalyze = editable && l.has_photo && S.ai && l.status !== 'analyzing';
  const html = `
    <h2>${m.e} ${esc(l.menu || '이름 없는 식사')}</h2>
    <p class="muted" style="margin-top:-8px">${esc(l.name)} · ${m.ko}${l.eaten_time ? ` · ${esc(l.eaten_time)}` : ''}</p>
    ${l.has_photo ? `<img class="preview" src="api/photo/${encodeURIComponent(l.id)}" alt="식사 사진">` : ''}
    ${state}
    ${a && a.comment ? `<div class="bubble">💬 ${esc(a.comment)}</div>` : ''}
    ${items}${nutri}
    ${editable ? `
      <h3>누가 먹었나요?</h3>
      <div class="choices">${S.people.map((p) => `<button class="choice" data-sact="set-who" data-uid="${esc(p.user_id)}" aria-pressed="${p.user_id === l.user_id}">${esc(p.is_me ? '나' : p.name)}</button>`).join('')}</div>
      <h3>언제 먹었나요?</h3>
      <div class="choices">${Object.entries(MEAL).map(([k, mm]) => `<button class="choice" data-sact="set-type" data-type="${k}" aria-pressed="${k === l.meal_type}">${mm.e} ${mm.ko}</button>`).join('')}</div>
      <h3>메뉴 이름 고치기</h3>
      <input class="field" id="fixInput" maxlength="60" value="${esc(l.menu)}">
      <div class="row" style="margin-top:10px">
        <button class="btn" data-sact="fix">이름만 고치기</button>
        ${canAnalyze ? '<button class="btn primary" data-sact="fix-analyze">고치고 다시 분석</button>' : ''}
      </div>
      <div class="row" style="margin-top:10px">
        <button class="btn danger" data-sact="delete">🗑️ 지우기</button>
        <button class="btn" data-sact="cancel">닫기</button>
      </div>` : '<div class="row" style="margin-top:16px"><button class="btn" data-sact="cancel">닫기</button></div>'}`;
  openSheet(html, async (act, b, bg) => {
    if (act === 'cancel') { closeSheet(); return; }
    try {
      if (act === 'set-who' || act === 'set-type') {
        const body = act === 'set-who' ? { user_id: b.dataset.uid } : { meal_type: b.dataset.type };
        await api(`logs/${encodeURIComponent(l.id)}`, { method: 'PATCH', body });
        bg.querySelectorAll(`[data-sact="${act}"]`).forEach((x) => x.setAttribute('aria-pressed', String(x === b)));
        toast('고쳤어요');
        await loadDay();
        return;
      }
      if (act === 'delete') {
        if (!window.confirm('이 식사 기록을 지울까요? 지우면 되돌릴 수 없어요.')) return;
        await api(`logs/${encodeURIComponent(l.id)}`, { method: 'DELETE' });
        toast('지웠어요');
      } else if (act === 'fix' || act === 'fix-analyze') {
        const menu = bg.querySelector('#fixInput').value.trim();
        await api(`logs/${encodeURIComponent(l.id)}`, { method: 'PATCH', body: { menu, reanalyze: act === 'fix-analyze' } });
        toast(act === 'fix-analyze' ? '다시 살펴보고 있어요 🔍' : '고쳤어요');
      } else {
        return;
      }
      closeSheet();
      await loadDay();
    } catch (e) { toast(e.message); }
  });
}

/* ── 불러오기 ──────────────────────────────────────────────────────────── */
async function loadMe() {
  const me = await api(`me${ROLE_HINT ? `?role=${encodeURIComponent(ROLE_HINT)}` : ''}`);
  S.me = me.me; S.people = me.people; S.ai = me.ai; S.isAdmin = me.is_admin; S.ageGroups = me.age_groups;
  if (!S.who) S.who = S.me;
}

async function loadDay() {
  clearTimeout(S.pollTimer);
  let next;
  try {
    next = await api(`day?date=${S.date}`);
  } catch (e) { showError(e); return; }
  // 분석을 기다리며 3초마다 묻는다. 바뀐 게 없으면 다시 그리지 않아야 누르던 버튼이 사라지지 않는다.
  const changed = JSON.stringify(next) !== JSON.stringify(S.day);
  S.day = next;
  if (changed || !$app.querySelector('.cta')) render();
  const waiting = S.day.logs.some((l) => l.status === 'analyzing');
  if (waiting && S.polls < POLL_LIMIT) {
    S.polls += 1;
    S.pollTimer = setTimeout(loadDay, POLL_MS);
  } else {
    S.polls = 0;
  }
  // 추천은 보던 사람·날짜가 바뀌었거나 식사가 바뀌었을 때만 다시 묻는다(서버도 같은 답을 저장해 둔다).
  if (S.recoFor !== `${S.who}|${S.date}` || (changed && !waiting)) loadReco(false);
}

async function loadReco(refresh) {
  if (S.who === FAMILY || S.date > todayStr()) return;
  const key = `${S.who}|${S.date}`;
  if (S.recoFor !== key) S.reco = null;
  S.recoFor = key; S.recoLoading = true; render();
  try {
    const r = await api(`reco?user_id=${encodeURIComponent(S.who)}&date=${S.date}${refresh ? '&refresh=1' : ''}`);
    if (S.recoFor === key) S.reco = r;
  } catch (e) {
    if (S.recoFor === key) toast(e.message);
  } finally {
    if (S.recoFor === key) { S.recoLoading = false; render(); }
  }
}

function showError(e) {
  const msg = e.status === 401 ? '오늘우리집 앱에서 열어 주세요' : e.message;
  $app.innerHTML = `<div class="full"><div class="big">🍽️</div><p><b>${esc(msg)}</b></p>
    ${e.status === 401 ? '' : '<button class="btn primary" data-act="retry">다시 해 보기</button>'}</div>`;
}

/* ── 누르기 ────────────────────────────────────────────────────────────── */
$app.addEventListener('click', async (e) => {
  const b = e.target.closest('[data-act]');
  if (!b) return;
  const act = b.dataset.act;
  if (act === 'prev' || act === 'next') {
    S.date = addDays(S.date, act === 'prev' ? -1 : 1);
    if (S.date > todayStr()) S.date = todayStr();
    S.reco = null; S.recoFor = '';
    await loadDay();
  } else if (act === 'who') {
    S.who = b.dataset.uid; S.reco = null; S.recoFor = '';
    render(); window.scrollTo({ top: 0 }); loadReco(false);
  } else if (act === 'photo') {
    $photo.value = ''; $photo.click();
  } else if (act === 'manual') {
    openManual();
  } else if (act === 'detail') {
    const l = S.day.logs.find((x) => x.id === b.dataset.id);
    if (l && l.status === 'failed' && S.ai && S.day.editable.includes(l.id)) {
      try { await api(`logs/${encodeURIComponent(l.id)}/analyze`, { method: 'POST' }); toast('다시 살펴보고 있어요 🔍'); await loadDay(); return; } catch (err) { toast(err.message); }
    }
    openDetail(b.dataset.id);
  } else if (act === 'age-open') {
    openAgePicker();
  } else if (act === 'plan') {
    const m = S.reco && S.reco.meals[Number(b.dataset.i)];
    if (!m) return;
    b.disabled = true;
    try {
      await api('plan', { method: 'POST', body: { date: S.reco.for_date, meal_type: m.meal_type, title: m.menu, memo: m.why } });
      S.planned.add(`${S.reco.for_date}|${m.meal_type}|${m.menu}`);
      render(); toast('가족 식단표에 넣었어요 📅');
    } catch (err) { b.disabled = false; toast(err.message); }
  } else if (act === 'reco-refresh') {
    await loadReco(true);
  } else if (act === 'retry') {
    start();
  }
});

$photo.addEventListener('change', async () => {
  const file = $photo.files && $photo.files[0];
  if (!file) return;
  toast('사진을 준비하고 있어요…');
  try {
    const bmp = await loadBitmap(file);
    const photo = { full: toJpeg(bmp, PHOTO_MAX, 0.85), thumb: toJpeg(bmp, THUMB_MAX, 0.8) };
    if (bmp.close) bmp.close();
    document.querySelector('.toast')?.remove();
    await quickUpload(photo);
  } catch (e) { toast(e.message || '사진을 열지 못했어요'); }
});

// 다른 화면에 다녀오면(앱 전환 등) 새 기록이 있을 수 있으니 다시 불러온다.
document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'visible' && S.day && !document.querySelector('.sheet-bg')) loadDay();
});

async function start() {
  try {
    await loadMe();
    await loadDay();
  } catch (e) { showError(e); }
}
start();
