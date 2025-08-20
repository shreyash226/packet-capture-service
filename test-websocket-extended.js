#!/usr/bin/env node

const WebSocket = require('ws');

const ws = new WebSocket('ws://localhost:8080/query', 'graphql-ws');

let messageCount = 0;
const startTime = Date.now();

ws.on('open', function open() {
    console.log('Connected to WebSocket');
    
    // Send connection init
    ws.send(JSON.stringify({
        type: 'connection_init'
    }));
});

ws.on('message', function message(data) {
    messageCount++;
    const msg = JSON.parse(data);
    const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
    
    console.log(`[${elapsed}s] Message ${messageCount}:`, JSON.stringify(msg, null, 2));
    
    if (msg.type === 'connection_ack') {
        console.log('Connection acknowledged, sending test capture request...');
        
        // Send test capture request
        const testRequest = {
            id: '1',
            type: 'start',
            payload: {
                query: 'subscription CaptureData($request: CaptureRequestInput!) { captureData(request: $request) { cid sessionId action error { code message } results { deviceSerial status details } packetStreamingData { no time accessPoint source protocol } } }',
                variables: {
                    request: {
                        cid: 'test-customer-456',
                        sessionId: 'test-session-' + Date.now(),
                        startTimestamp: Math.floor(Date.now() / 1000),
                        deviceType: 'WIFI',
                        action: 'START',
                        clientMac: '00:11:22:33:44:66',
                        context: 'MANAGED'
                    }
                }
            }
        };
        
        ws.send(JSON.stringify(testRequest));
    }
    
    if (msg.type === 'complete') {
        console.log('*** SUBSCRIPTION COMPLETED - This should not happen if staged responses are working ***');
    }
});

ws.on('error', function error(err) {
    console.error('WebSocket error:', err);
});

ws.on('close', function close(code, reason) {
    console.log('Connection closed:', code, reason.toString());
    console.log(`Total messages received: ${messageCount}`);
    console.log(`Total duration: ${((Date.now() - startTime) / 1000).toFixed(1)}s`);
});

// Stay connected for 60 seconds to see staged responses
console.log('Starting test - will run for 60 seconds to capture staged responses...');
setTimeout(() => {
    console.log('Test timeout reached, closing connection');
    ws.close();
    process.exit(0);
}, 60000);
