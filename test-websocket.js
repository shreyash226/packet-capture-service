#!/usr/bin/env node

const WebSocket = require('ws');

const ws = new WebSocket('ws://localhost:8080/query', 'graphql-ws');

ws.on('open', function open() {
    console.log('Connected to WebSocket');
    
    // Send connection init
    ws.send(JSON.stringify({
        type: 'connection_init'
    }));
});

ws.on('message', function message(data) {
    const msg = JSON.parse(data);
    console.log('Received:', JSON.stringify(msg, null, 2));
    
    if (msg.type === 'connection_ack') {
        console.log('Connection acknowledged, sending test capture request...');
        
        // Send test capture request
        const testRequest = {
            id: '1',
            type: 'start',
            payload: {
                query: 'subscription CaptureData($request: CaptureRequestInput!) { captureData(request: $request) { cid sessionId action error { code message } } }',
                variables: {
                    request: {
                        cid: 'test-customer-123',
                        sessionId: 'test-session-' + Date.now(),
                        startTimestamp: Math.floor(Date.now() / 1000),
                        deviceType: 'WIFI',
                        action: 'START',
                        clientMac: '00:11:22:33:44:55',
                        context: 'MANAGED'
                    }
                }
            }
        };
        
        ws.send(JSON.stringify(testRequest));
    }
});

ws.on('error', function error(err) {
    console.error('WebSocket error:', err);
});

ws.on('close', function close(code, reason) {
    console.log('Connection closed:', code, reason.toString());
});

// Close after 30 seconds
setTimeout(() => {
    ws.close();
    process.exit(0);
}, 30000);
