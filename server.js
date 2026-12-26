const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');
const { createInitialBoard, isValidMove, applyMove } = require('./mancalaRules');

const PORT = process.env.PORT || 8080;
const DISCONNECT_GRACE_MS = 20000;
const HEARTBEAT_INTERVAL_MS = 10000;
const STALE_WAITING_MS = 15000;

const server = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Mancala server is running');
});

const wss = new WebSocketServer({ server });

// Quản lý phiên chơi & phòng đấu
const players = new Map(); // playerId -> { playerId, clientId, ws, roomId, playerNumber, captureOnlyOnOwnSide, disconnectTimer, lastSeenAt }
const rooms = new Map();   // roomId -> { roomId, board, currentPlayer, p1Id, p2Id, captureOnlyOnOwnSide, isGameOver, winner, rematchVotes }
let waitingPlayerId = null;

function send(ws, payload) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(payload));
    }
}

function sendToPlayer(playerId, payload) {
    const p = players.get(playerId);
    if (p && p.ws) send(p.ws, payload);
}

function broadcastRoom(room, payload) {
    sendToPlayer(room.p1Id, payload);
    sendToPlayer(room.p2Id, payload);
}

function getOpponentId(room, playerId) {
    return room.p1Id === playerId ? room.p2Id : room.p1Id;
}

function cleanupRoom(roomId) {
    const room = rooms.get(roomId);
    if (!room) return;

    [room.p1Id, room.p2Id].forEach((pid) => {
        const p = players.get(pid);
        if (p) {
            if (p.disconnectTimer) clearTimeout(p.disconnectTimer);
            p.disconnectTimer = null;
            p.roomId = null;
            p.playerNumber = 0;
        }
    });
    rooms.delete(roomId);
}

function evictGhostPlayer(p) {
    if (!p) return;
    if (waitingPlayerId === p.playerId) waitingPlayerId = null;
    if (p.disconnectTimer) {
        clearTimeout(p.disconnectTimer);
        p.disconnectTimer = null;
    }
    const oldWs = p.ws;
    p.ws = null;
    players.delete(p.playerId);
    if (oldWs && oldWs.readyState !== WebSocket.CLOSED) {
        try { oldWs.terminate(); } catch {}
    }
}

function evictOldSessionsByClientId(clientId, excludePlayerId, includeActiveRoom = false) {
    if (!clientId) return;

    const duplicates = [];
    for (const [pid, p] of players.entries()) {
        if (pid === excludePlayerId) continue;
        if (p.clientId === clientId) {
            duplicates.push(p);
        }
    }

    for (const oldPlayer of duplicates) {
        if (!oldPlayer.roomId) {
            console.log(`[Match] Dọn phiên chờ cũ cùng clientId (${oldPlayer.playerId})`);
            evictGhostPlayer(oldPlayer);
        } else if (includeActiveRoom) {
            console.log(`[Match] Người chơi tìm trận mới -> rời phòng cũ (${oldPlayer.roomId})`);
            handleLeaveRoom(oldPlayer);
            evictGhostPlayer(oldPlayer);
        }
    }
}

function handleFindMatch(player, msg = {}) {
    if (player.roomId) {
        const existingRoom = rooms.get(player.roomId);
        send(player.ws, {
            type: 'error',
            code: 'already_in_room',
            message: 'Bạn đang ở trong một phòng đấu.',
            board: existingRoom ? existingRoom.board : null,
            currentPlayer: existingRoom ? existingRoom.currentPlayer : 0
        });
        return;
    }

    const payloadClientId = typeof msg.clientId === 'string' ? msg.clientId.trim() : '';
    if (payloadClientId) {
        player.clientId = payloadClientId;
    }

    // Dọn mọi phiên cũ cùng clientId (kể cả socket ma treo từ lần rớt mạng trước)
    if (player.clientId) {
        evictOldSessionsByClientId(player.clientId, player.playerId, true);
    }

    player.captureOnlyOnOwnSide = Boolean(msg.captureOnlyOnOwnSide);

    if (waitingPlayerId && waitingPlayerId !== player.playerId) {
        const waitingPlayer = players.get(waitingPlayerId);
        const isSameClient = Boolean(
            waitingPlayer &&
            waitingPlayer.clientId &&
            player.clientId &&
            waitingPlayer.clientId === player.clientId
        );
        const isAliveSocket = Boolean(
            waitingPlayer &&
            waitingPlayer.ws &&
            waitingPlayer.ws.readyState === WebSocket.OPEN &&
            !waitingPlayer.roomId
        );
        const isFresh = Boolean(
            waitingPlayer &&
            (Date.now() - waitingPlayer.lastSeenAt <= STALE_WAITING_MS)
        );

        if (!waitingPlayer || isSameClient || !isAliveSocket || !isFresh) {
            if (waitingPlayer && (isSameClient || !isFresh) && !waitingPlayer.roomId) {
                console.log(`[Match] Loại bỏ người chờ lỗi/trùng/mất tín hiệu (${waitingPlayer.playerId})`);
                evictGhostPlayer(waitingPlayer);
            } else {
                waitingPlayerId = null;
            }
        } else {
            waitingPlayerId = null;

            const roomId = crypto.randomUUID().slice(0, 8);
            const roomCaptureRule = Boolean(waitingPlayer.captureOnlyOnOwnSide);
            const room = {
                roomId,
                board: createInitialBoard(4),
                currentPlayer: 1,
                p1Id: waitingPlayer.playerId,
                p2Id: player.playerId,
                captureOnlyOnOwnSide: roomCaptureRule,
                isGameOver: false,
                winner: null,
                rematchVotes: new Set()
            };
            rooms.set(roomId, room);

            waitingPlayer.roomId = roomId;
            waitingPlayer.playerNumber = 1;
            player.roomId = roomId;
            player.playerNumber = 2;

            sendToPlayer(room.p1Id, {
                type: 'match_found',
                roomId,
                playerNumber: 1,
                board: room.board,
                currentPlayer: room.currentPlayer,
                captureOnlyOnOwnSide: room.captureOnlyOnOwnSide
            });
            sendToPlayer(room.p2Id, {
                type: 'match_found',
                roomId,
                playerNumber: 2,
                board: room.board,
                currentPlayer: room.currentPlayer,
                captureOnlyOnOwnSide: room.captureOnlyOnOwnSide
            });
            return;
        }
    }

    waitingPlayerId = player.playerId;
    send(player.ws, { type: 'waiting' });
}

function handleMakeMove(player, msg) {
    const room = rooms.get(player.roomId);
    if (!room || room.isGameOver) {
        send(player.ws, {
            type: 'error',
            code: 'room_closed',
            message: 'Phòng không tồn tại hoặc ván đấu đã kết thúc.'
        });
        return;
    }

    if (room.currentPlayer !== player.playerNumber) {
        send(player.ws, {
            type: 'error',
            code: 'not_your_turn',
            message: 'Chưa tới lượt của bạn.',
            board: room.board,
            currentPlayer: room.currentPlayer
        });
        return;
    }

    const { pitIndex, stepDirection } = msg;
    if (!isValidMove(room.board, player.playerNumber, pitIndex, stepDirection)) {
        send(player.ws, {
            type: 'error',
            code: 'invalid_move',
            message: 'Nước đi không hợp lệ (đã đồng bộ lại bàn cờ).',
            board: room.board,
            currentPlayer: room.currentPlayer
        });
        return;
    }

    const result = applyMove(
        room.board,
        player.playerNumber,
        pitIndex,
        stepDirection,
        room.captureOnlyOnOwnSide
    );

    room.board = result.board;
    room.isGameOver = result.isGameOver;
    room.winner = result.winner;
    if (!result.extraTurn && !result.isGameOver) {
        room.currentPlayer = room.currentPlayer === 1 ? 2 : 1;
    }

    broadcastRoom(room, {
        type: 'move_result',
        actorPlayer: player.playerNumber,
        pitIndex,
        stepDirection,
        board: room.board,
        nextPlayer: room.currentPlayer,
        extraTurn: result.extraTurn,
        isGameOver: room.isGameOver,
        winner: room.winner
    });
}

function handleRematch(player) {
    const room = rooms.get(player.roomId);
    if (!room || !room.isGameOver) return;

    room.rematchVotes.add(player.playerId);
    if (room.rematchVotes.size === 2) {
        room.board = createInitialBoard(4);
        room.currentPlayer = 1;
        room.isGameOver = false;
        room.winner = null;
        room.rematchVotes.clear();

        broadcastRoom(room, {
            type: 'rematch_start',
            board: room.board,
            currentPlayer: room.currentPlayer,
            captureOnlyOnOwnSide: room.captureOnlyOnOwnSide
        });
    } else {
        const oppId = getOpponentId(room, player.playerId);
        sendToPlayer(oppId, { type: 'opponent_status', status: 'wants_rematch' });
    }
}

function handleLeaveRoom(player) {
    if (waitingPlayerId === player.playerId) waitingPlayerId = null;

    const room = rooms.get(player.roomId);
    if (!room) return;

    const oppId = getOpponentId(room, player.playerId);
    sendToPlayer(oppId, { type: 'opponent_status', status: 'left' });
    cleanupRoom(room.roomId);
}

function handleReconnect(newWs, msg) {
    const existing = players.get(msg.playerId);
    const room = rooms.get(msg.roomId);
    if (!existing || !room || existing.roomId !== msg.roomId) {
        send(newWs, {
            type: 'error',
            code: 'session_expired',
            message: 'Phiên đấu cũ đã hết hạn hoặc phòng đã đóng.'
        });
        return null;
    }

    if (existing.disconnectTimer) {
        clearTimeout(existing.disconnectTimer);
        existing.disconnectTimer = null;
    }

    const oldWs = existing.ws;
    existing.ws = newWs;
    existing.lastSeenAt = Date.now();
    newWs.isAlive = true;

    if (oldWs && oldWs !== newWs && oldWs.readyState !== WebSocket.CLOSED) {
        try { oldWs.terminate(); } catch {}
    }

    send(newWs, {
        type: 'reconnected',
        roomId: room.roomId,
        playerNumber: existing.playerNumber,
        board: room.board,
        currentPlayer: room.currentPlayer,
        captureOnlyOnOwnSide: room.captureOnlyOnOwnSide,
        isGameOver: room.isGameOver,
        winner: room.winner
    });

    const oppId = getOpponentId(room, existing.playerId);
    sendToPlayer(oppId, { type: 'opponent_status', status: 'reconnected' });
    return existing;
}

wss.on('connection', (ws, req) => {
    let handshakeClientId = '';
    try {
        const reqUrl = new URL(req && req.url ? req.url : '/', 'http://localhost');
        handshakeClientId = (reqUrl.searchParams.get('clientId') || '').trim();
    } catch {
        handshakeClientId = '';
    }

    ws.isAlive = true;
    let currentPlayer = {
        playerId: crypto.randomUUID(),
        clientId: handshakeClientId,
        ws,
        roomId: null,
        playerNumber: 0,
        captureOnlyOnOwnSide: true,
        disconnectTimer: null,
        lastSeenAt: Date.now()
    };

    // Chỉ dọn phiên chờ cũ (chưa vào phòng) để không làm hỏng luồng reconnect khi đang đánh dở
    if (handshakeClientId) {
        evictOldSessionsByClientId(handshakeClientId, currentPlayer.playerId, false);
    }

    players.set(currentPlayer.playerId, currentPlayer);
    send(ws, { type: 'connected', playerId: currentPlayer.playerId });

    ws.on('pong', () => {
        ws.isAlive = true;
        currentPlayer.lastSeenAt = Date.now();
    });

    ws.on('error', (err) => {
        console.warn('[WS Error]', err.message);
    });

    ws.on('message', (raw) => {
        ws.isAlive = true;
        currentPlayer.lastSeenAt = Date.now();

        let msg;
        try {
            msg = JSON.parse(raw.toString());
        } catch {
            send(ws, { type: 'error', code: 'bad_json', message: 'JSON không hợp lệ.' });
            return;
        }

        switch (msg.type) {
            case 'ping':
                send(ws, { type: 'pong', ts: msg.ts });
                break;

            case 'reconnect': {
                const restored = handleReconnect(ws, msg);
                if (restored) {
                    if (waitingPlayerId === currentPlayer.playerId) {
                        waitingPlayerId = null;
                    }
                    if (currentPlayer.playerId !== restored.playerId) {
                        players.delete(currentPlayer.playerId);
                    }
                    currentPlayer = restored;
                }
                break;
            }
            case 'find_match':
                handleFindMatch(currentPlayer, msg);
                break;
            case 'cancel_match':
                if (waitingPlayerId === currentPlayer.playerId) waitingPlayerId = null;
                break;
            case 'make_move':
                handleMakeMove(currentPlayer, msg);
                break;
            case 'rematch_request':
                handleRematch(currentPlayer);
                break;
            case 'leave_room':
                handleLeaveRoom(currentPlayer);
                break;
            default:
                send(ws, { type: 'error', code: 'unknown_type', message: `Không hỗ trợ loại gói tin: ${msg.type}` });
        }
    });

    ws.on('close', () => {
        if (currentPlayer.ws !== ws) return;
        if (waitingPlayerId === currentPlayer.playerId) waitingPlayerId = null;

        const room = rooms.get(currentPlayer.roomId);
        if (!room) {
            players.delete(currentPlayer.playerId);
            return;
        }

        const oppId = getOpponentId(room, currentPlayer.playerId);
        sendToPlayer(oppId, { type: 'opponent_status', status: 'reconnecting' });

        currentPlayer.disconnectTimer = setTimeout(() => {
            if (!rooms.has(room.roomId)) {
                players.delete(currentPlayer.playerId);
                return;
            }
            sendToPlayer(oppId, { type: 'opponent_status', status: 'left' });
            cleanupRoom(room.roomId);
            players.delete(currentPlayer.playerId);
        }, DISCONNECT_GRACE_MS);
    });
});

// Ping định kỳ tầng WebSocket để phát hiện máy rớt mạng đột ngột
const heartbeat = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (!ws.isAlive) return ws.terminate();
        ws.isAlive = false;
        ws.ping();
    });
}, HEARTBEAT_INTERVAL_MS);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => {
    console.log(`Mancala WebSocket Server đang chạy tại port ${PORT}`);
});
