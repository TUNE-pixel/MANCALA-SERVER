const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');
const { createInitialBoard, isValidMove, applyMove } = require('./mancalaRules');

const PORT = process.env.PORT || 8080;
const DISCONNECT_GRACE_MS = 20000;
const HEARTBEAT_INTERVAL_MS = 15000;

const wss = new WebSocketServer({ port: PORT });

// Quản lý phiên chơi & phòng đấu
const players = new Map(); // playerId -> { playerId, ws, roomId, playerNumber, disconnectTimer }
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

function handleFindMatch(player, captureOnlyOnOwnSide = true) {
    if (player.roomId) {
        send(player.ws, { type: 'error', message: 'Bạn đang ở trong một phòng đấu.' });
        return;
    }

    // Nếu đã có người chờ (và vẫn còn online)
    if (waitingPlayerId && waitingPlayerId !== player.playerId) {
        const waitingPlayer = players.get(waitingPlayerId);
        if (waitingPlayer && waitingPlayer.ws && waitingPlayer.ws.readyState === WebSocket.OPEN && !waitingPlayer.roomId) {
            waitingPlayerId = null;

            const roomId = crypto.randomUUID().slice(0, 8);
            const room = {
                roomId,
                board: createInitialBoard(4),
                currentPlayer: 1,
                p1Id: waitingPlayer.playerId,
                p2Id: player.playerId,
                captureOnlyOnOwnSide: Boolean(captureOnlyOnOwnSide),
                isGameOver: false,
                winner: null,
                rematchVotes: new Set()
            };
            rooms.set(roomId, room);

            waitingPlayer.roomId = roomId;
            waitingPlayer.playerNumber = 1;
            player.roomId = roomId;
            player.playerNumber = 2;

            console.log(`[MATCH] Phòng ${roomId} | P1: ${waitingPlayer.playerId.slice(0, 8)} vs P2: ${player.playerId.slice(0, 8)}`);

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
    console.log(`[QUEUE] Player ${player.playerId.slice(0, 8)} đang tìm trận...`);
    send(player.ws, { type: 'waiting' });
}

function handleMakeMove(player, msg) {
    const room = rooms.get(player.roomId);
    if (!room || room.isGameOver) {
        send(player.ws, { type: 'error', message: 'Phòng không tồn tại hoặc ván đấu đã kết thúc.' });
        return;
    }

    if (room.currentPlayer !== player.playerNumber) {
        send(player.ws, { type: 'error', message: 'Chưa tới lượt của bạn.' });
        return;
    }

    const { pitIndex, stepDirection } = msg;
    if (!isValidMove(room.board, player.playerNumber, pitIndex, stepDirection)) {
        send(player.ws, { type: 'error', message: 'Nước đi không hợp lệ.' });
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
            currentPlayer: room.currentPlayer
        });
