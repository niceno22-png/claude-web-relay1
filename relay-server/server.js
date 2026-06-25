const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const http = require('http');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const AGENT_TOKEN = process.env.AGENT_TOKEN || 'change-this-secret';
const CLIENT_TOKEN = process.env.CLIENT_TOKEN || 'change-this-secret';

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));
app.get('/api/status', (req, res) => {
  res.json({ agentConnected: agentSocket?.readyState === WebSocket.OPEN, sessions: sessions.size });
});

// ── Claude Hook endpoint ─────────────────────────────────────────────────────
// Called by .claude/hooks scripts via curl
app.post('/hook', (req, res) => {
  const auth = req.headers['authorization'] || '';
  const token = auth.replace('Bearer ', '').trim();
  if (token !== AGENT_TOKEN && token !== CLIENT_TOKEN) {
    return res.status(401).json({ error: 'Unauthorized' });
  }
  const payload = { type: 'hook', ...req.body, ts: Date.now() };
  broadcast(payload);
  console.log(`[hook] ${JSON.stringify(req.body)}`);
  res.json({ ok: true });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

let agentSocket = null;
const clientSockets = new Set();
// sessions: Map<sessionId, { messages: [], createdAt, title }>
const sessions = new Map();

function broadcast(data) {
  const msg = JSON.stringify(data);
  for (const ws of clientSockets) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function sendToAgent(data) {
  if (agentSocket?.readyState === WebSocket.OPEN) {
    agentSocket.send(JSON.stringify(data));
    return true;
  }
  return false;
}

function getSessionList() {
  return Array.from(sessions.entries()).map(([id, s]) => ({
    id,
    title: s.title || 'Session ' + id.slice(0, 6),
    createdAt: s.createdAt,
    messageCount: s.messages.length
  })).sort((a, b) => b.createdAt - a.createdAt);
}

wss.on('connection', (ws) => {
  let authenticated = false;
  let role = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (!authenticated) {
      if (msg.type !== 'auth') return;
      if (msg.token === AGENT_TOKEN && msg.role === 'agent') {
        authenticated = true; role = 'agent';
        agentSocket = ws;
        broadcast({ type: 'agent_status', connected: true });
        console.log('[relay] Agent connected');
      } else if (msg.token === CLIENT_TOKEN && msg.role === 'client') {
        authenticated = true; role = 'client';
        clientSockets.add(ws);
        ws.send(JSON.stringify({ type: 'init', agentConnected: agentSocket?.readyState === WebSocket.OPEN, sessions: getSessionList() }));
        console.log('[relay] Client connected');
      } else {
        ws.close(4001, 'Unauthorized');
      }
      return;
    }

    // --- CLIENT messages ---
    if (role === 'client') {
      if (msg.type === 'send') {
        const { sessionId, content } = msg;
        const sid = sessionId || null;
        if (sid && sessions.has(sid)) {
          sessions.get(sid).messages.push({ role: 'user', content, ts: Date.now() });
        }
        const ok = sendToAgent({ type: 'execute', sessionId: sid, content });
        if (!ok) ws.send(JSON.stringify({ type: 'error', message: 'Agent ไม่ได้เชื่อมต่อ กรุณาเปิด agent.exe บนเครื่องก่อน' }));
      } else if (msg.type === 'new_session') {
        sendToAgent({ type: 'new_session' });
      } else if (msg.type === 'interrupt') {
        sendToAgent({ type: 'interrupt' });
      }
    }

    // --- AGENT messages ---
    if (role === 'agent') {
      if (msg.type === 'stream') {
        broadcast(msg);
      } else if (msg.type === 'done') {
        const { sessionId, content } = msg;
        if (sessionId) {
          if (!sessions.has(sessionId)) {
            sessions.set(sessionId, { messages: [], createdAt: Date.now(), title: null });
          }
          const s = sessions.get(sessionId);
          if (content) s.messages.push({ role: 'assistant', content, ts: Date.now() });
          // Auto-title from first user message
          if (!s.title && s.messages.length > 0) {
            const first = s.messages.find(m => m.role === 'user');
            if (first) s.title = first.content.slice(0, 40) + (first.content.length > 40 ? '…' : '');
          }
        }
        broadcast(msg);
        broadcast({ type: 'sessions', sessions: getSessionList() });
      } else if (msg.type === 'session_created') {
        const { sessionId } = msg;
        if (!sessions.has(sessionId)) sessions.set(sessionId, { messages: [], createdAt: Date.now(), title: null });
        broadcast(msg);
        broadcast({ type: 'sessions', sessions: getSessionList() });
      } else if (msg.type === 'error') {
        broadcast(msg);
      }
    }
  });

  ws.on('close', () => {
    if (role === 'agent') {
      agentSocket = null;
      broadcast({ type: 'agent_status', connected: false });
      console.log('[relay] Agent disconnected');
    } else if (role === 'client') {
      clientSockets.delete(ws);
    }
  });

  ws.on('error', (err) => console.error('[relay] ws error:', err.message));
});

server.listen(PORT, () => console.log(`[relay] Running on port ${PORT}`));
