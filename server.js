const WebSocket = require('ws');
const PORT = process.env.PORT || 8080;

// Create a WebSocket server instance
const wss = new WebSocket.Server({ port: PORT });

console.log(`UniDrop Signaling server running on port ${PORT}`);

// Map to hold connected WebSocket clients, keyed by their unique user ID.
const clients = new Map();
// Object to track rooms, keyed by room name (e.g., "PARTY-123").
const rooms = {};

wss.on('connection', (ws) => {
    let clientId = null;
    let roomName = null;

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);

            if (data.type === 'join') {
                // Client attempts to join a room.
                clientId = data.id;
                roomName = data.room.toUpperCase(); 
                clients.set(clientId, ws);

                if (!rooms[roomName]) {
                    rooms[roomName] = new Set();
                    console.log(`Room created: ${roomName}`);
                }
                rooms[roomName].add(clientId);
                console.log(`Client ${clientId} joined room ${roomName}. Total clients: ${rooms[roomName].size}`);

                // Notify all peers already in the room that a new client has arrived.
                rooms[roomName].forEach(id => {
                    if (id !== clientId) {
                        clients.get(id).send(JSON.stringify({
                            type: 'peer_joined',
                            id: clientId
                        }));
                    }
                });

            } else if (roomName && (data.type === 'offer' || data.type === 'answer' || data.type === 'ice_candidate')) {
                // Relay signaling messages (Offer, Answer, ICE Candidates) to the intended recipient.
                const recipientId = data.recipientId;
                const recipientWs = clients.get(recipientId);

                if (recipientWs && recipientWs.readyState === WebSocket.OPEN) {
                    recipientWs.send(JSON.stringify(data));
                }
            }
        } catch (e) {
            console.error('Error processing message:', e);
        }
    });

    ws.on('close', () => {
        if (clientId && roomName) {
            // Clean up clients and rooms when a connection closes.
            clients.delete(clientId);
            if (rooms[roomName]) {
                rooms[roomName].delete(clientId);
                
                if (rooms[roomName].size === 0) {
                    delete rooms[roomName];
                }
            }
        }
    });
});