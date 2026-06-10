const http = require('http');
const { WebSocketServer } = require('ws');
const url = require('url');
const jwt = require('jsonwebtoken');

const PORT = 3001;
const JWT_SECRET = process.env.JWT_SECRET || 'task-manager-default-super-secret-key-123456';

// Store userId mapped to a Set of their active WebSocket connections
const userConnections = new Map();

// 1. Create HTTP server to handle CORS-enabled internal broadcast updates from Next.js REST APIs
const server = http.createServer((req, res) => {
  // Set CORS headers for local API communication
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(200);
    res.end();
    return;
  }

  // Handle broadcast trigger from Next.js API Routes
  if (req.method === 'POST' && req.url === '/broadcast') {
    let body = '';
    req.on('data', chunk => {
      body += chunk.toString();
    });

    req.on('end', () => {
      try {
        const { userId, action, data } = JSON.parse(body);

        if (!userId || !action) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Missing userId or action' }));
          return;
        }

        // Find all active socket connections belonging to this user
        const activeSockets = userConnections.get(userId);
        if (activeSockets && activeSockets.size > 0) {
          const payload = JSON.stringify({ action, data });
          
          activeSockets.forEach(socket => {
            if (socket.readyState === 1 /* WebSocket.OPEN */) {
              socket.send(payload);
            }
          });
        }

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: true }));
      } catch (err) {
        console.error('Error handling broadcast payload:', err);
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Failed to process broadcast event' }));
      }
    });
  } else {
    res.writeHead(404);
    res.end();
  }
});

// 2. Create WebSocket server (managed manually so we can intercept handshakes and authenticate)
const wss = new WebSocketServer({ noServer: true });

// Intercept upgrade request, verify cookie/token before upgrading to websocket protocol
server.on('upgrade', (request, socket, head) => {
  const parsedUrl = url.parse(request.url, true);
  const token = parsedUrl.query.token;

  if (!token) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
    socket.destroy();
    return;
  }

  try {
    // Authenticate the connecting websocket client using the shared JWT secret
    const decoded = jwt.verify(token, JWT_SECRET);
    const userId = decoded.userId;

    wss.handleUpgrade(request, socket, head, (ws) => {
      ws.userId = userId;
      wss.emit('connection', ws, request);
    });
  } catch (err) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
    socket.destroy();
  }
});

// 3. Set up connection events
wss.on('connection', (ws) => {
  const userId = ws.userId;
  
  if (!userConnections.has(userId)) {
    userConnections.set(userId, new Set());
  }
  userConnections.get(userId).add(ws);

  // Clean up references when client disconnects
  ws.on('close', () => {
    const activeSockets = userConnections.get(userId);
    if (activeSockets) {
      activeSockets.delete(ws);
      if (activeSockets.size === 0) {
        userConnections.delete(userId);
      }
    }
  });

  ws.on('error', (err) => {
    console.error(`WebSocket error for userId ${userId}:`, err);
  });
});

server.listen(PORT, () => {
  console.log(`WebSocket server running on http://localhost:${PORT}`);
});
