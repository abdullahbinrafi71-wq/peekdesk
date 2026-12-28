'use strict';
/* PeekDesk v1 - browser screen sharing, no install, no server of our own. */
const APP_VERSION = '7';
const $ = s => document.querySelector(s);
const NTFY = 'https://ntfy.sh';
const LS = { p:'pd.profile', q:'pd.quality', r:'pd.recent' };

const QUALITY = {
  low:    { label:'Low',    h:360, fps:12, kbps:300,  data:'~130 MB/hr', desc:'360p · fine on a small screen' },
  medium: { label:'Medium', h:480, fps:20, kbps:800,  data:'~350 MB/hr', desc:'480p · clear text, best balance' },
  high:   { label:'High',   h:720, fps:30, kbps:2000, data:'~900 MB/hr', desc:'720p · sharpest, use on wifi' }
};

const S = {
  profile:null, quality:'medium', role:null,
  pc:null, dc:null, stream:null, sender:null,
  topic:null, hostTopic:null, sid:null, pendingSid:null,
  mq:null, live:false, hello:false,
  statsTimer:null, lastBytes:0, lastTs:0, ptrTimer:null, installEvt:null
};

/* ---------- small helpers ---------- */
function toast(msg, ms){ const t=$('#toast'); t.textContent=msg; t.classList.add('on'); clearTimeout(t._t); t._t=setTimeout(()=>t.classList.remove('on'), ms||2600); }
function screen(id){ document.querySelectorAll('.scr').forEach(s=>s.classList.toggle('on', s.id===id)); }
function sheet(id){ document.querySelectorAll('.sheet').forEach(s=>s.classList.toggle('on', s.id===id)); $('#scrim').classList.toggle('on', !!id); }
function closeSheets(){ sheet(null); }
function openSheet(id){ sheet(id); }
function rand(n){ const a=new Uint8Array(n); crypto.getRandomValues(a); return Array.from(a,b=>b.toString(16).padStart(2,'0')).join(''); }
async function sha(s){ const d=await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s)); return Array.from(new Uint8Array(d),b=>b.toString(16).padStart(2,'0')).join(''); }
async function topicFor(u,p){ return 'peekdesk/v1/' + (await sha('pd1|' + u.trim().toLowerCase() + '|' + p.trim())).slice(0,22); }
function saveProfile(){ try{ localStorage.setItem(LS.p, JSON.stringify(S.profile)); }catch(e){} }
function saveQuality(){ try{ localStorage.setItem(LS.q, S.quality); }catch(e){} }
function recents(){ try{ return JSON.parse(localStorage.getItem(LS.r)||'[]'); }catch(e){ return []; } }
function addRecent(user, name){
  const list = recents().filter(r=>r.user!==user);
  list.unshift({ user, name: name||user, ts: Date.now() });
  try{ localStorage.setItem(LS.r, JSON.stringify(list.slice(0,4))); }catch(e){}
  renderRecents();
}
function ago(ts){ const m=Math.round((Date.now()-ts)/60000); if(m<1) return 'just now'; if(m<60) return m+' min ago'; const h=Math.round(m/60); if(h<24) return h+' hr ago'; return Math.round(h/24)+' days ago'; }

/* ---------- signalling: MQTT over WebSocket on a public broker (no account, no setup) ---------- */
const BROKER = 'wss://broker.emqx.io:8084/mqtt';

function mqOpen(handlers){
  const enc = new TextEncoder(), dec = new TextDecoder();
  let ws = null, ready = false, closed = false, pid = 1;
  const subs = new Set();
  const str = t => { const b = enc.encode(t); return [b.length >> 8, b.length & 255, ...b]; };
  const frame = (t, body) => { const out = [t]; let l = body.length; do { let d = l % 128; l = Math.floor(l / 128); if(l > 0) d |= 128; out.push(d); } while(l > 0); return new Uint8Array([...out, ...body]); };
  const connectPkt = () => frame(0x10, [...str('MQTT'), 4, 2, 0, 60, ...str('pd' + rand(6))]);
  const subPkt = t => frame(0x82, [(pid >> 8) & 255, pid++ & 255, ...str(t), 0]);
  const pubPkt = (t, m) => frame(0x30, [...str(t), ...enc.encode(m)]);

  function open(){
    try{ ws = new WebSocket(BROKER, 'mqtt'); }catch(e){ setTimeout(open, 2000); return; }
    ws.binaryType = 'arraybuffer';
    ws.onopen = () => { try{ ws.send(connectPkt()); }catch(e){} };
    ws.onclose = () => { ready = false; if(!closed) setTimeout(open, 1500); };
    ws.onerror = () => {};
    ws.onmessage = ev => {
      const u = new Uint8Array(ev.data); if(!u.length) return;
      const type = u[0] >> 4;
      if(type === 2){
        ready = true;
        subs.forEach(t => { try{ ws.send(subPkt(t)); }catch(e){} });
        if(handlers.onReady) handlers.onReady();
      } else if(type === 3){
        let i = 1, mult = 1, len = 0, b;
        do { b = u[i++]; len += (b & 127) * mult; mult *= 128; } while(b & 128);
        const tl = (u[i] << 8) | u[i + 1]; i += 2;
        const topic = dec.decode(u.slice(i, i + tl)); i += tl;
        if(handlers.onMessage) handlers.onMessage(topic, dec.decode(u.slice(i)));
      }
    };
  }
  open();
  const ping = setInterval(() => { if(ready && ws && ws.readyState === 1){ try{ ws.send(new Uint8Array([0xC0, 0])); }catch(e){} } }, 25000);
  return {
    sub(t){ subs.add(t); if(ready && ws && ws.readyState === 1){ try{ ws.send(subPkt(t)); }catch(e){} } },
    pub(t, obj){ if(ready && ws && ws.readyState === 1){ try{ ws.send(pubPkt(t, JSON.stringify(obj))); }catch(e){} } },
    ready(){ return ready; },
    close(){ closed = true; clearInterval(ping); try{ ws.close(); }catch(e){} }
  };
}
function parseMsg(txt){ try{ return JSON.parse(txt); }catch(e){ return null; } }

/* ---------- webrtc ---------- */
function newPC(){
  const pc = new RTCPeerConnection({ iceServers: [
    { urls:['stun:stun.l.google.com:19302','stun:stun1.l.google.com:19302'] },
    { urls:['turn:openrelay.metered.ca:80','turn:openrelay.metered.ca:443'], username:'openrelayproject', credential:'openrelayproject' }
  ]});
  pc.onconnectionstatechange = () => {
    const st = pc.connectionState;
    if(st === 'connected'){ setLiveSub('Connected'); if(S.role === 'host') setHostState(true); }
    if(st === 'failed'){ toast('Connection failed. Same wifi usually fixes it.', 4200); if(S.role === 'host') endSession(); else endAll(); }
    if(st === 'disconnected'){ setLiveSub('Reconnecting…'); }
  };
  return pc;
}
function iceDone(pc, ms){
  return new Promise(res=>{
    if(pc.iceGatheringState === 'complete') return res();
    const done = () => { clearTimeout(t); pc.removeEventListener('icegatheringstatechange', ch); res(); };
    const ch = () => { if(pc.iceGatheringState === 'complete') done(); };
    pc.addEventListener('icegatheringstatechange', ch);
    const t = setTimeout(done, ms || 3500);
  });
}
function setLiveSub(txt){
  const q = QUALITY[S.quality].label;
  $('#lv-sub').textContent = txt + ' · ' + q;
  $('#hs-sub').textContent = txt === 'Connected' ? '1 viewer connected · ' + q : txt;
}

/* ---------- profile / screens ---------- */
function loadState(){
  try{ S.profile = JSON.parse(localStorage.getItem(LS.p) || 'null'); }catch(e){ S.profile=null; }
  S.quality = localStorage.getItem(LS.q) || 'medium';
  if(!QUALITY[S.quality]) S.quality = 'medium';
}
function goHome(){
  if(!S.profile) return screen('scr-signin');
  screen('scr-home');
  $('#h-name').textContent = S.profile.name;
  $('#h-av').textContent = (S.profile.name[0]||'?').toUpperCase();
  $('#h-user').textContent = S.profile.username;
  $('#h-pass').textContent = S.profile.pass.replace(/(\d{3})(\d{3})/, '$1 $2');
  $('#app-version').textContent = 'Version ' + APP_VERSION;
  $('#set-user').textContent = S.profile.username;
  $('#set-pass').textContent = S.profile.pass;
  renderRecents();
  startHostListener();
  buildQualityRows();
}
function renderRecents(){
  const box = $('#h-recent'); if(!box) return;
  const list = recents();
  if(!list.length){ box.innerHTML=''; return; }
  box.innerHTML = '<div class="cardlabel">Recent</div>' + list.map(r =>
    '<button class="recentrow" data-user="'+r.user+'"><div class="ravatar">'+ (r.name[0]||'?').toUpperCase() +'</div>'+
    '<div class="rtext"><div class="rn">'+esc(r.name)+'</div><div class="rm">'+esc(r.user)+' · '+ago(r.ts)+'</div></div></button>'
  ).join('');
  box.querySelectorAll('.recentrow').forEach(b=>b.onclick=()=>{ $('#in-ruser').value=b.dataset.user; $('#in-rpass').focus(); });
}
function esc(s){ return String(s).replace(/[&<>"']/g, c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }

/* ---------- quality ---------- */
function buildQualityRows(){
  const box = $('#qrows'); if(!box) return;
  box.innerHTML = Object.keys(QUALITY).map(k=>{
    const q = QUALITY[k], on = k===S.quality;
    return '<button class="qrow'+(on?' on':'')+'" data-q="'+k+'"><div class="radio">'+(on?'<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"><path d="M4.8 12.4l4.8 4.8L19.2 6.8"/></svg>':'')+'</div>'+
      '<div class="qtext"><div class="qn">'+q.label+'</div><div class="qd">'+q.desc+'</div></div><div class="qdata">'+q.data+'</div></button>';
  }).join('');
  box.querySelectorAll('.qrow').forEach(b=>b.onclick=()=>setQuality(b.dataset.q));
}
function setQuality(k){
  if(!QUALITY[k]) return;
  S.quality = k; saveQuality(); buildQualityRows();
  if(S.role === 'host') applyQuality(k);
  if(S.role === 'viewer' && S.dc && S.dc.readyState === 'open'){ try{ S.dc.send(JSON.stringify({t:'quality', q:k})); }catch(e){} }
  setLiveSub(S.pc && S.pc.connectionState==='connected' ? 'Connected' : 'Connecting');
  toast('Quality: ' + QUALITY[k].label + ' (' + QUALITY[k].data + ')');
}
async function applyQuality(k){
  const q = QUALITY[k]; if(!q || !S.sender) return;
  try{
    const params = S.sender.getParameters();
    if(!params.encodings || !params.encodings.length) params.encodings = [{}];
    params.encodings[0].maxBitrate = q.kbps * 1000;
    params.encodings[0].maxFramerate = q.fps;
    params.degradationPreference = 'balanced';
    const tr = S.stream && S.stream.getVideoTracks()[0];
    const h = tr && tr.getSettings ? (tr.getSettings().height || 0) : 0;
    if(h && q.h) params.encodings[0].scaleResolutionDownBy = Math.max(1, Math.min(4, Math.round((h/q.h)*10)/10));
    await S.sender.setParameters(params);
  }catch(e){ console.warn('quality', e); }
  const tr = S.stream && S.stream.getVideoTracks()[0];
  if(tr && tr.applyConstraints){ try{ await tr.applyConstraints({ frameRate:{ max:q.fps } }); }catch(e){} }
}

/* ---------- host (sharing device) ---------- */
async function startHostListener(){
  if(!S.profile) return;
  const topic = await topicFor(S.profile.username, S.profile.pass);
  if(topic === S.hostTopic && S.mq) return;
  if(S.mq){ try{ S.mq.close(); }catch(e){} S.mq = null; }
  S.hostTopic = topic;
  S.mq = mqOpen({
    onMessage: (t, txt) => {
      const msg = parseMsg(txt); if(!msg) return;
      if(msg.t === 'hello'){
        const busyNow = S.pc || S._starting;
        if(busyNow && msg.sid === S.sid) return;          // retry for the session already starting
        if(S.live){                                       // already sharing: go straight in
          if(busyNow){ S.mq.pub(S.hostTopic, { t:'busy', sid: msg.sid }); return; }
          startSession(msg.sid);
          return;
        }
        S.pendingSid = msg.sid;           // ask first
        $('#inc-title').textContent = (msg.from || 'Someone') + ' wants to see your screen';
        $('#inc-sub').innerHTML = 'Only accept if you know them. Your connect password is <b class="mono">' + esc(S.profile.pass) + '</b>.';
        openSheet('sheet-incoming');
      } else if(msg.t === 'answer' && S.pc && msg.sid === S.sid){
        S.pc.setRemoteDescription({ type:'answer', sdp: msg.sdp })
          .then(() => applyQuality(S.quality))
          .catch(e => { console.warn(e); toast('Could not finish the connection'); });
      } else if(msg.t === 'bye' && msg.sid === S.sid && S.live){
        endSession('They disconnected');
      }
    }
  });
  S.mq.sub(topic);
  const st = $('#h-status');
  if(st && !S.live) st.textContent = 'Waiting for someone to connect';
}
async function startSharing(sid){
  const target = sid || S.pendingSid || null;
  closeSheets();
  if(!navigator.mediaDevices || !navigator.mediaDevices.getDisplayMedia){
    toast('This browser cannot share a screen. Use Chrome on a laptop or Android.', 5000); return;
  }
  let stream;
  try{ stream = await navigator.mediaDevices.getDisplayMedia({ video:{ frameRate:30 }, audio:false }); }
  catch(e){ toast('Screen sharing was cancelled'); return; }
  S.stream = stream; S.role = 'host'; S.live = true;
  const tr = stream.getVideoTracks()[0];
  tr.onended = () => stopSharing('You stopped sharing');
  $('#hs-user').textContent = S.profile.username;
  $('#hs-pass').textContent = S.profile.pass;
  setHostState(false);
  screen('scr-host');
  if(target) startSession(target);
  else startHostListener();
}

function setHostState(connected){
  $('#hs-title').textContent = connected ? 'Sharing this screen' : 'Sharing - waiting';
  $('#hs-sub').textContent = connected ? ('1 viewer connected · ' + QUALITY[S.quality].label) : 'Waiting for someone to connect';
  $('#hs-h').textContent = connected ? 'Someone is watching' : 'You are sharing';
  $('#hs-p').textContent = connected
    ? 'They can point at things; you will see a dot where they tap.'
    : 'Waiting for someone to connect with your username and password.';
  $('#hs-user').textContent = S.profile.username;
  $('#hs-pass').textContent = S.profile.pass;
}

async function startSession(sid){
  if(S._starting || S.pc) return;
  S._starting = true;
  S.sid = sid;
  const pc = newPC(); S.pc = pc;
  S.sender = pc.addTrack(S.stream.getVideoTracks()[0], S.stream);
  S.dc = pc.createDataChannel('ctl');
  bindDC();
  try{
    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    await iceDone(pc);
    S.mq.pub(S.hostTopic, { t:'offer', sid, sdp: pc.localDescription.sdp });
    applyQuality(S.quality);
  }catch(e){ console.warn(e); toast('Could not start sharing'); endSession(); }
  finally{ S._starting = false; }
}

function endSession(msg){
  if(S.dc){ try{ S.dc.close(); }catch(e){} }
  if(S.pc){ try{ S.pc.close(); }catch(e){} }
  S.pc = null; S.dc = null; S.sender = null; S.sid = null; S._starting = false;
  clearInterval(S.statsTimer);
  const p = $('#hostwrap') && $('#hostwrap').querySelector('.ptr'); if(p) p.remove();
  if(S.live) setHostState(false);
  if(msg) toast(msg, 3000);
}

function stopSharing(msg){
  if(S.stream){ S.stream.getTracks().forEach(t=>{ try{ t.stop(); }catch(e){} }); }
  S.stream = null;
  endSession();
  S.live = false; S.role = null;
  goHome();
  if(msg) toast(msg, 3000);
}

/* ---------- viewer ---------- */
async function connectTo(){
  const user = $('#in-ruser').value.trim();
  const pass = $('#in-rpass').value.trim();
  if(!user || !pass) return toast('Type their username and password');
  if(!navigator.onLine) return toast('No internet - connecting needs internet');
  S.role='viewer'; S.sid=rand(4); S.hello=false;
  S.topic = await topicFor(user, pass);
  $('#wait-title').textContent = 'Connecting to ' + user + '…';
  $('#wait-sub').textContent = 'Waiting for that device to accept.';
  openSheet('sheet-waiting');
  if(S.mq){ try{ S.mq.close(); }catch(e){} S.mq = null; }
  S.mq = mqOpen({
    onReady: () => { if(!S.hello && S.role === 'viewer'){ S.hello = true; S.mq.pub(S.topic, { t:'hello', sid:S.sid, from: S.profile ? S.profile.name : 'Someone' }); } },
    onMessage: (t, txt) => { const m = parseMsg(txt); if(m) onViewerMsg(m); }
  });
  S.mq.sub(S.topic);
  clearInterval(S._helloT);
  S._helloT = setInterval(()=>{
    if(S.role === 'viewer' && !S.pc && S.mq) S.mq.pub(S.topic, { t:'hello', sid:S.sid, from: S.profile ? S.profile.name : 'Someone' });
  }, 4000);
  clearTimeout(S._waitT);
  S._waitT = setTimeout(()=>{
    if(S.role==='viewer' && !S.pc){
      clearInterval(S._helloT);
      closeSheets(); toast('That device is not sharing right now. Check the username and password, and that they tapped Start sharing.', 6000);
      if(S.mq){ try{ S.mq.close(); }catch(e){} S.mq=null; }
      S.role=null;
    }
  }, 10000);
}
async function onViewerMsg(msg){
  if(!S.role || S.role!=='viewer') return;
  if(msg.t === 'offer' && msg.sid === S.sid){
    if(S.pc) return;
    clearInterval(S._helloT); clearTimeout(S._waitT); closeSheets();
    screen('scr-live');
    $('#lv-title').textContent = 'Live screen';
    setLiveSub('Connecting…');
    const pc = newPC(); S.pc = pc;
    pc.ontrack = e => { const v=$('#vid'); v.srcObject = e.streams[0]; v.play().catch(()=>{}); setLiveSub('Connected'); startStats(); };
    pc.ondatachannel = e => { S.dc = e.channel; bindDC(); };
    try{
      await pc.setRemoteDescription({ type:'offer', sdp: msg.sdp });
      const ans = await pc.createAnswer();
      await pc.setLocalDescription(ans);
      await iceDone(pc);
      S.mq.pub(S.topic, { t:'answer', sid:S.sid, sdp: pc.localDescription.sdp });
    }catch(e){ console.warn(e); toast('Could not connect'); endAll(); }
  } else if(msg.t === 'notsharing' && msg.sid === S.sid){
    closeSheets(); clearTimeout(S._waitT); clearInterval(S._helloT);
    toast('That device is not sharing right now.', 5000);
    if(S.mq){ try{ S.mq.close(); }catch(e){} S.mq=null; }
    S.role = null;
  } else if(msg.t === 'busy' && msg.sid === S.sid){
    if(S.pc) return;
    clearInterval(S._helloT);
    closeSheets(); toast('That device is already sharing with someone else.'); S.role=null;
  } else if(msg.t === 'decline' && msg.sid === S.sid){
    closeSheets(); toast('They said not now.'); S.role=null;
  }
}

/* ---------- data channel: point, text, quality, bye ---------- */
function bindDC(){
  const dc = S.dc; if(!dc) return;
  dc.onmessage = e => {
    let m; try{ m = JSON.parse(e.data); }catch(_){ return; }
    if(m.t === 'point') showHostPointer(m.x, m.y, m.from);
    else if(m.t === 'key') showHostNote(m.text);
    else if(m.t === 'quality'){ S.quality = QUALITY[m.q] ? m.q : S.quality; saveQuality(); applyQuality(S.quality); setLiveSub('Connected'); }
    else if(m.t === 'bye'){ if(S.role === 'host') endSession('They disconnected'); else endAll('They disconnected'); }
  };
  dc.onopen = () => setLiveSub('Connected');
}
function showHostPointer(x, y, from){
  const wrap = $('#hostwrap'); if(!wrap) return;
  let p = wrap.querySelector('.ptr');
  if(!p){ p = document.createElement('div'); p.className='ptr'; p.innerHTML='<b></b>'; wrap.appendChild(p); }
  p.style.left = (x*100)+'%';
  p.style.top  = (y*100)+'%';
  p.querySelector('b').textContent = from || 'Viewer';
  p.style.display='block';
  clearTimeout(S.ptrTimer);
  S.ptrTimer = setTimeout(()=>{ p.style.display='none'; }, 4000);
}
function showHostNote(text){
  const box = $('#hs-notes'); if(!box) return;
  const el = document.createElement('div');
  el.className='notecard';
  el.innerHTML = '<b>Text from viewer</b><br>' + esc(text);
  box.appendChild(el);
  if(navigator.clipboard) navigator.clipboard.writeText(text).catch(()=>{});
  setTimeout(()=>el.remove(), 20000);
}

/* ---------- viewer controls ---------- */
function videoPoint(ev){
  const v = $('#vid'); const r = v.getBoundingClientRect();
  const vw = v.videoWidth, vh = v.videoHeight;
  if(!vw || !vh) return null;
  const scale = Math.min(r.width/vw, r.height/vh);
  const dw = vw*scale, dh = vh*scale;
  const ox = r.left + (r.width-dw)/2, oy = r.top + (r.height-dh)/2;
  const x = (ev.clientX-ox)/dw, y = (ev.clientY-oy)/dh;
  if(x<0||x>1||y<0||y>1) return null;
  return {x,y};
}
function tapPoint(ev){
  const pt = videoPoint(ev); if(!pt) return;
  if(S.dc && S.dc.readyState==='open'){ try{ S.dc.send(JSON.stringify({t:'point', x:pt.x, y:pt.y, from:S.profile?S.profile.name:'Viewer'})); }catch(e){} toast('Pointed', 1200); }
  else toast('Not connected yet');
}
async function shot(){
  const v = $('#vid'); if(!v.videoWidth) return toast('Nothing to save yet');
  const c = document.createElement('canvas'); c.width=v.videoWidth; c.height=v.videoHeight;
  c.getContext('2d').drawImage(v,0,0);
  const blob = await new Promise(r=>c.toBlob(r,'image/png'));
  if(!blob) return toast('Could not save');
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = 'peekdesk-'+Date.now()+'.png';
  document.body.appendChild(a); a.click(); a.remove();
  setTimeout(()=>URL.revokeObjectURL(a.href), 4000);
  toast('Saved to your downloads');
}

/* ---------- stats ---------- */
function startStats(){
  clearInterval(S.statsTimer);
  S.lastBytes = 0; S.lastTs = 0;
  S.statsTimer = setInterval(async ()=>{
    if(!S.pc || !S.pc.getStats) return;
    let bytes=0, ts=0, rtt=null;
    try{
      const stats = await S.pc.getStats();
      stats.forEach(r=>{
        if(r.type==='inbound-rtp' && r.kind==='video'){ bytes = r.bytesReceived||0; ts = r.timestamp||0; }
        if(r.type==='candidate-pair' && (r.state==='succeeded'||r.nominated) && r.currentRoundTripTime!=null) rtt = r.currentRoundTripTime;
      });
    }catch(e){ return; }
    if(S.lastBytes && bytes>S.lastBytes && ts>S.lastTs){
      const mbps = ((bytes-S.lastBytes)*8/1000)/((ts-S.lastTs)/1000);
      const q = QUALITY[S.quality].label;
      $('#lv-sub').textContent = 'Connected · ' + q + ' · ' + (rtt!=null?Math.round(rtt*1000)+' ms · ':'') + mbps.toFixed(1) + ' Mbps';
    }
    S.lastBytes = bytes; S.lastTs = ts;
  }, 2000);
}

/* ---------- end ---------- */
function endAll(msg){
  if(S.pc && S.role==='viewer' && S.dc && S.dc.readyState==='open'){ try{ S.dc.send(JSON.stringify({t:'bye'})); }catch(e){} }
  if(S.pc && S.role==='viewer' && S.topic && S.mq) S.mq.pub(S.topic, {t:'bye', sid:S.sid});
  clearInterval(S.statsTimer); clearInterval(S._helloT);
  if(S.dc){ try{ S.dc.close(); }catch(e){} }
  if(S.pc){ try{ S.pc.close(); }catch(e){} }
  if(S.stream){ S.stream.getTracks().forEach(t=>{ try{ t.stop(); }catch(e){} }); }
  if(S.mq){ try{ S.mq.close(); }catch(e){} }
  S.pc=null; S.dc=null; S.stream=null; S.sender=null; S.mq=null; S.live=false; S.role=null; S.sid=null; S.pendingSid=null;
  const v=$('#vid'); if(v) v.srcObject=null;
  const p=$('#hostwrap') && $('#hostwrap').querySelector('.ptr'); if(p) p.remove();
  if(msg) toast(msg, 3600);
  goHome();
}

/* ---------- wiring ---------- */
function wire(){
  $('#btn-signin').onclick = () => {
    const name = $('#in-name').value.trim() || 'Me';
    const pass = $('#in-pass').value.trim();
    if(pass.length < 4) return toast('Give a password of at least 4 characters');
    const slug = name.toLowerCase().replace(/[^a-z0-9]+/g,'').slice(0,12) || 'device';
    S.profile = { name, pass, username: slug + '-' + String(Math.floor(100+Math.random()*900)) };
    saveProfile(); goHome(); toast('Signed in as ' + S.profile.username);
  };
  $('#btn-connect').onclick = connectTo;
  $('#in-rpass').addEventListener('keydown', e=>{ if(e.key==='Enter') connectTo(); });
  $('#btn-copy-user').onclick = () => { copy(S.profile.username); };
  $('#btn-new-pass').onclick = () => {
    S.profile.pass = String(Math.floor(100000+Math.random()*900000));
    saveProfile(); goHome(); toast('New password: ' + S.profile.pass, 4200);
  };
  $('#btn-share').onclick = () => startSharing(null);
  if($('#btn-allow')) $('#btn-allow').onclick = () => startSharing(S.pendingSid);
  $('#btn-decline').onclick = () => { if(S.pendingSid && S.mq) S.mq.pub(S.hostTopic, {t:'decline', sid:S.pendingSid}); S.pendingSid=null; closeSheets(); $('#h-status').textContent='Waiting for someone to connect'; };
  $('#btn-cancel').onclick = () => { if(S.topic && S.mq) S.mq.pub(S.topic,{t:'bye',sid:S.sid}); if(S.mq){try{S.mq.close()}catch(e){}S.mq=null} S.role=null; closeSheets(); };
  $('#btn-stop-share').onclick = () => stopSharing('Stopped sharing');
  $('#btn-lv-back').onclick = () => endAll('Disconnected');
  $('#tb-end').onclick = () => endAll('Disconnected');
  $('#tb-point').onclick = () => { const on=$('#tb-point').classList.toggle('on'); $('#ctlhint').style.display = on?'block':'none'; toast(on?'Point mode on':'Point mode off', 1200); };
  $('#tb-keys').onclick = () => openSheet('sheet-text');
  $('#tb-shot').onclick = shot;
  $('#tb-fit').onclick = () => { const el=$('#remote'); if(!document.fullscreenElement){ (el.requestFullscreen||el.webkitRequestFullscreen||(()=>{})).call(el); } else document.exitFullscreen(); };
  $('#tb-more').onclick = () => openSheet('sheet-quality');
  $('#btn-txt-send').onclick = () => {
    const t = $('#in-txt').value.trim(); if(!t) return;
    if(S.dc && S.dc.readyState==='open'){ S.dc.send(JSON.stringify({t:'key', text:t})); toast('Sent'); }
    else toast('Not connected');
    $('#in-txt').value=''; closeSheets();
  };
  $('#vid').addEventListener('click', e=>{ if($('#tb-point').classList.contains('on')) tapPoint(e); });
  $('#tab-quality').onclick = () => openSheet('sheet-quality');
  $('#btn-q-done').onclick = closeSheets;
  $('#tab-settings').onclick = () => { $('#set-user').textContent=S.profile.username; $('#set-pass').textContent=S.profile.pass; openSheet('sheet-settings'); };
  $('#btn-set-done').onclick = closeSheets;
  $('#btn-signout').onclick = () => {
    if(!confirm('Sign out of PeekDesk on this device?')) return;
    localStorage.removeItem(LS.p); S.profile=null;
    if(S.mq){try{S.mq.close()}catch(e){}S.mq=null}
    S.hostTopic=null;
    closeSheets(); screen('scr-signin');
  };
  $('#btn-install').onclick = async () => {
    if(S.installEvt){ S.installEvt.prompt(); S.installEvt=null; return; }
    toast('iPhone/iPad: Share > Add to Home Screen. Android Chrome: menu > Add to Home screen.', 6000);
  };
  $('#scrim').onclick = () => { if($('#sheet-incoming').classList.contains('on')) $('#btn-decline').click(); else closeSheets(); };
  window.addEventListener('online', ()=>$('#banner').classList.remove('on'));
  window.addEventListener('offline', ()=>$('#banner').classList.add('on'));
  window.addEventListener('beforeinstallprompt', e=>{ e.preventDefault(); S.installEvt=e; });
  window.addEventListener('pagehide', ()=>{ if(S.role==='viewer' && S.topic && S.mq) S.mq.pub(S.topic,{t:'bye',sid:S.sid}); });
}
function copy(txt){ if(navigator.clipboard) navigator.clipboard.writeText(txt).then(()=>toast('Copied '+txt)).catch(()=>toast(txt)); else toast(txt); }

/* ---------- boot ---------- */
loadState(); wire(); buildQualityRows();
if(!navigator.onLine) $('#banner').classList.add('on');
if(S.profile) goHome(); else screen('scr-signin');
if('serviceWorker' in navigator){
  const hadController = !!navigator.serviceWorker.controller;
  let reloaded = false;
  const reloadOnce = () => {
    if(!hadController || reloaded) return;
    if(sessionStorage.getItem('pd.reloaded') === APP_VERSION) return;
    reloaded = true;
    try{ sessionStorage.setItem('pd.reloaded', APP_VERSION); }catch(e){}
    location.reload();
  };
  navigator.serviceWorker.addEventListener('controllerchange', reloadOnce);
  window.addEventListener('load', async () => {
    try{
      const reg = await navigator.serviceWorker.register('sw.js', { updateViaCache:'none' });
      reg.addEventListener('updatefound', () => {
        const nw = reg.installing;
        if(nw) nw.addEventListener('statechange', () => { if(nw.state === 'installed') reloadOnce(); });
      });
      await reg.update();
      const r = await fetch('index.html?build=' + Date.now(), { cache:'no-store' });
      if(r.ok){
        const t = await r.text();
        const m = t.match(/APP_VERSION = '(\d+)'/);
        if(m && m[1] !== APP_VERSION) reloadOnce();
      }
    }catch(e){}
  });
}
