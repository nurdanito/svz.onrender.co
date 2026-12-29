const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
let db = { users: [], chats: [] };
if (fs.existsSync(FILE)) db = JSON.parse(fs.readFileSync(FILE, 'utf8'));
const users = new Map(db.users), chats = new Map(db.chats), tokens = new Map(), socks = new Set(), fails = new Map();
// Файл перезаписывается целиком: удалённого сообщения в нём не остаётся
function save() {
  fs.writeFileSync(FILE + '.tmp', JSON.stringify({ users: [...users], chats: [...chats] }));
  fs.renameSync(FILE + '.tmp', FILE);
}
const hash = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const key = (a, b) => (b ? 'dm:' + [a, b].sort().join('|') : 'all');
const toUser = (name, o) => socks.forEach(s => s.user === name && send(s, o));
function presence() {
  const online = [...new Set([...socks].map(s => s.user).filter(Boolean))];
  socks.forEach(s => s.user && send(s, { t: 'users', all: [...users.keys()], online }));
}
// Отправить событие всем участникам чата; peer у каждого свой
function toChat(me, peer, o) {
  if (!peer) return socks.forEach(s => s.user && send(s, { ...o, peer: '' }));
  toUser(me, { ...o, peer });
  if (peer !== me) toUser(peer, { ...o, peer: me });
}

const server = http.createServer((req, res) => {
  if (req.url.split('?')[0] !== '/') { res.writeHead(404); return res.end(); }
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' });
  fs.createReadStream(path.join(__dirname, 'public/index.html')).pipe(res);
});

new WebSocketServer({ server, maxPayload: 65536 }).on('connection', (ws, req) => {
  socks.add(ws);
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',').pop().trim();
  let last = 0;
  ws.on('error', () => {});
  ws.on('close', () => { socks.delete(ws); presence(); });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    const enter = (name, token) => { ws.user = name; send(ws, { t: 'auth', name, token }); presence(); };
    if (m.t === 'resume') {
      const name = tokens.get(m.token);
      return name ? enter(name, m.token) : send(ws, { t: 'logout' });
    }
    if (m.t === 'login' || m.t === 'register') {
      const name = String(m.name || '').trim(), pass = String(m.pass || '');
      const err = text => send(ws, { t: 'error', text });
      const f = fails.get(ip) || { n: 0, at: Date.now() };
      if (Date.now() - f.at > 600000) { f.n = 0; f.at = Date.now(); }
      if (f.n >= 20) return err('Слишком много попыток. Подождите 10 минут.');
      fails.set(ip, f);
      if (!/^[\p{L}\p{N}_-]{2,20}$/u.test(name)) return err('Имя: 2–20 букв, цифр, _ или -');
      if (pass.length < 6 || pass.length > 100) return err('Пароль: от 6 до 100 символов');
      let u = users.get(name);
      if (m.t === 'register') {
        if (u) return err('Это имя уже занято');
        f.n++;
        const salt = crypto.randomBytes(16).toString('hex');
        users.set(name, { salt, hash: hash(pass, salt) }); save();
      } else if (!u || hash(pass, u.salt) !== u.hash) { f.n++; return err('Неверное имя или пароль'); }
      const token = crypto.randomBytes(24).toString('hex');
      tokens.set(token, name);
      return enter(name, token);
    }
    const me = ws.user;
    if (!me) return;
    if (m.t === 'out') { tokens.delete(m.token); ws.user = null; return presence(); }
    const peer = String(m.peer || '');
    if (peer && !users.has(peer)) return;
    const k = key(me, peer), list = chats.get(k) || [];
    if (m.t === 'history') send(ws, { t: 'history', peer, list });
    if (m.t === 'msg') {
      const text = String(m.text || '').trim().slice(0, 2000);
      if (!text || Date.now() - last < 300) return;
      last = Date.now();
      const msg = { id: crypto.randomUUID(), from: me, text, at: last };
      chats.set(k, [...list, msg].slice(-500)); save();
      toChat(me, peer, { t: 'msg', msg });
    }
    if (m.t === 'del') {
      if (!list.some(x => x.id === m.id && x.from === me)) return;
      chats.set(k, list.filter(x => x.id !== m.id)); save();
      toChat(me, peer, { t: 'del', id: m.id });
    }
    if (m.t === 'sig' && peer && peer !== me && m.data) {
      toUser(peer, { t: 'sig', from: me, data: m.data });
      if (m.data.type === 'answer' || m.data.type === 'end')
        socks.forEach(s => s !== ws && s.user === me && send(s, { t: 'taken', id: m.data.id }));
    }
  });
});
server.listen(process.env.PORT || 3000, () => console.log('Сайт запущен'));
