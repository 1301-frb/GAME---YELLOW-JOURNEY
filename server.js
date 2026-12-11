// Corrida do Pedido 3D — servidor gratuito (página + ponto de encontro em tempo real)
// Fala o mesmo protocolo de cliente do Azure Web PubSub (json.webpubsub.azure.v1),
// então o jogo usa exatamente o mesmo SDK. Nenhum dado é gravado: tudo fica só na memória.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const SENHA = (process.env.SENHA || '').trim();          // opcional: senha da sala
const MAX_CONEXOES = +process.env.MAX_CONEXOES || 120;
const PROTO = 'json.webpubsub.azure.v1';

const HTML = fs.readFileSync(path.join(__dirname, 'index.html'));

const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://local');
  if (u.pathname === '/' || u.pathname === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff' });
    return res.end(HTML);
  }
  if (u.pathname === '/config.json') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({ relay: true, senha: !!SENHA }));
  }
  if (u.pathname === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('Não encontrado');
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: 64 * 1024,
  handleProtocols: (ps) => (ps.has(PROTO) ? PROTO : false)
});

server.on('upgrade', (req, socket, head) => {
  const u = new URL(req.url, 'http://local');
  const m = u.pathname.match(/^\/client\/hubs\/([A-Za-z][A-Za-z0-9_]{0,63})$/);
  const recusar = (code, txt) => { socket.write('HTTP/1.1 ' + code + ' ' + txt + '\r\nConnection: close\r\n\r\n'); socket.destroy(); };
  if (!m) return recusar(404, 'Not Found');
  if (SENHA && u.searchParams.get('access_token') !== SENHA) return recusar(401, 'Unauthorized');
  if (wss.clients.size >= MAX_CONEXOES) return recusar(503, 'Service Unavailable');
  wss.handleUpgrade(req, socket, head, (ws) => { ws.hub = m[1]; wss.emit('connection', ws, req); });
});

const grupos = new Map();   // "hub|grupo" -> Set(ws)
let seq = 0;

wss.on('connection', (ws) => {
  ws.id = 'c' + (++seq); ws.grupos = new Set(); ws.vivo = true; ws.janela = Date.now(); ws.msgs = 0;
  ws.on('pong', () => { ws.vivo = true; });
  ws.send(JSON.stringify({ type: 'system', event: 'connected', userId: 'jogador', connectionId: ws.id }));
  ws.on('message', (raw) => {
    // limite simples contra abuso: até 60 mensagens por segundo por conexão
    const agora = Date.now();
    if (agora - ws.janela > 1000) { ws.janela = agora; ws.msgs = 0; }
    if (++ws.msgs > 60) return;
    let msg; try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!msg || typeof msg !== 'object') return;
    const ack = (ok) => { if (msg.ackId != null) ws.send(JSON.stringify({ type: 'ack', ackId: msg.ackId, success: ok })); };
    const chave = typeof msg.group === 'string' && msg.group.length <= 128 ? ws.hub + '|' + msg.group : null;
    switch (msg.type) {
      case 'ping': return ws.send(JSON.stringify({ type: 'pong' }));
      case 'joinGroup':
        if (!chave || ws.grupos.size >= 10) return ack(false);
        if (!grupos.has(chave)) grupos.set(chave, new Set());
        grupos.get(chave).add(ws); ws.grupos.add(chave); return ack(true);
      case 'leaveGroup':
        if (chave && grupos.has(chave)) { grupos.get(chave).delete(ws); if (!grupos.get(chave).size) grupos.delete(chave); }
        if (chave) ws.grupos.delete(chave); return ack(true);
      case 'sendToGroup': {
        if (!chave) return ack(false);
        ack(true);
        const saida = JSON.stringify({ type: 'message', from: 'group', group: msg.group, dataType: msg.dataType || 'json', data: msg.data, fromUserId: 'jogador' });
        for (const c of grupos.get(chave) || []) {
          if (msg.noEcho && c === ws) continue;
          if (c.readyState === 1 && c.bufferedAmount < 1024 * 1024) c.send(saida);
        }
        return;
      }
      default: return;
    }
  });
  ws.on('close', () => {
    for (const chave of ws.grupos) { const g = grupos.get(chave); if (g) { g.delete(ws); if (!g.size) grupos.delete(chave); } }
  });
});

// derruba conexões mortas a cada 30 s
setInterval(() => {
  for (const ws of wss.clients) { if (!ws.vivo) { ws.terminate(); continue; } ws.vivo = false; try { ws.ping(); } catch (e) { } }
}, 30000);

server.listen(PORT, () => console.log('Corrida do Pedido 3D no ar na porta ' + PORT + (SENHA ? ' (com senha)' : ' (sem senha)')));
