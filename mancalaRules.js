const P1_STORE = 6;
const P2_STORE = 13;

function createInitialBoard(stonesPerPit = 4) {
    const board = new Array(14).fill(stonesPerPit);
    board[P1_STORE] = 0;
    board[P2_STORE] = 0;
    return board;
}

function isValidMove(board, player, pitIndex, stepDirection) {
    if (stepDirection !== 1 && stepDirection !== -1) return false;
    if (!Number.isInteger(pitIndex)) return false;

    const minPit = player === 1 ? 0 : 7;
    const maxPit = player === 1 ? 5 : 12;
    if (pitIndex < minPit || pitIndex > maxPit) return false;

    return board[pitIndex] > 0;
}

/**
 * Thực thi nước đi trên bản sao bàn cờ.
 * Trả về { board, extraTurn, isGameOver, winner }
 */
function applyMove(currentBoard, player, pitIndex, stepDirection, captureOnlyOnOwnSide = true) {
    const board = [...currentBoard];
    const myStore = player === 1 ? P1_STORE : P2_STORE;
    const opponentStore = player === 1 ? P2_STORE : P1_STORE;

    let stones = board[pitIndex];
    board[pitIndex] = 0;

    let currentIndex = pitIndex;
    while (stones > 0) {
        currentIndex = (currentIndex + stepDirection + 14) % 14;
        if (currentIndex === opponentStore) {
            currentIndex = (currentIndex + stepDirection + 14) % 14;
        }
        board[currentIndex]++;
        stones--;
    }

    let extraTurn = false;
    if (currentIndex === myStore) {
        extraTurn = true;
    } else {
        // 1. Luật ăn ô trống + ô đối diện
        const landedInEmpty = board[currentIndex] === 1;
        const validSide = !captureOnlyOnOwnSide ||
            (player === 1 ? (currentIndex >= 0 && currentIndex <= 5) : (currentIndex >= 7 && currentIndex <= 12));

        if (landedInEmpty && validSide) {
            const oppositeIndex = 12 - currentIndex;
            if (board[oppositeIndex] > 0) {
                board[myStore] += board[currentIndex] + board[oppositeIndex];
                board[currentIndex] = 0;
                board[oppositeIndex] = 0;
            }
        }

        // 2. Luật cướp 1 đá từ kho đối thủ khi đi ngược chiều kim đồng hồ (-1)
        if (stepDirection === -1) {
            const prev1 = (currentIndex - 1 + 14) % 14;
            const prev2 = (currentIndex - 2 + 14) % 14;
            if (prev2 === opponentStore && board[prev1] === 0 && board[opponentStore] > 0) {
                board[opponentStore] -= 1;
                board[myStore] += 1;
            }
        }
    }

    const isGameOver = applyEndgameSweepIfNeeded(board);
    let winner = null;
    if (isGameOver) {
        if (board[P1_STORE] > board[P2_STORE]) winner = 1;
        else if (board[P2_STORE] > board[P1_STORE]) winner = 2;
        else winner = 0; // Hòa
    }

    return { board, extraTurn, isGameOver, winner };
}

function applyEndgameSweepIfNeeded(board) {
    let p1 = 0, p2 = 0;
    for (let i = 0; i <= 5; i++) p1 += board[i];
    for (let i = 7; i <= 12; i++) p2 += board[i];

    if (p1 === 0 || p2 === 0) {
        for (let i = 0; i <= 5; i++) { board[P1_STORE] += board[i]; board[i] = 0; }
        for (let i = 7; i <= 12; i++) { board[P2_STORE] += board[i]; board[i] = 0; }
        return true;
    }
    return false;
}

module.exports = {
    P1_STORE,
    P2_STORE,
    createInitialBoard,
    isValidMove,
    applyMove
};
