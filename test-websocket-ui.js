// Simple WebSocket test for GraphQL-WS protocol
const WebSocket = require('ws');

function testWebSocketConnection() {
    console.log('Testing WebSocket connection to GraphQL service...');
    
    const ws = new WebSocket('ws://localhost:8080/query', 'graphql-ws');
    
    ws.on('open', () => {
        console.log('✅ WebSocket connected successfully');
        
        // Send connection_init
        const initMessage = {
            type: 'connection_init'
        };
        ws.send(JSON.stringify(initMessage));
        console.log('📤 Sent connection_init');
    });
    
    ws.on('message', (data) => {
        const message = JSON.parse(data.toString());
        console.log('📥 Received:', message);
        
        if (message.type === 'connection_ack') {
            console.log('✅ Connection acknowledged');
            
            // Send test subscription
            const subscription = {
                id: '1',
                type: 'start',
                payload: {
                    query: `
                        subscription CaptureData($request: CaptureRequestInput!) {
                            captureData(request: $request) {
                                cid
                                sessionId
                                action
                            }
                        }
                    `,
                    variables: {
                        request: {
                            cid: "test-customer",
                            sessionId: "test-session-" + Date.now(),
                            startTimestamp: Math.floor(Date.now() / 1000),
                            deviceType: "IAP",
                            action: "START",
                            clientMac: "AA:BB:CC:DD:EE:FF",
                            context: "SITE_CONTEXT"
                        }
                    }
                }
            };
            
            ws.send(JSON.stringify(subscription));
            console.log('📤 Sent test subscription');
            
            // Close after 10 seconds to see some responses
            setTimeout(() => {
                ws.close();
            }, 10000);
        }
    });
    
    ws.on('error', (error) => {
        console.log('❌ WebSocket error:', error);
    });
    
    ws.on('close', () => {
        console.log('🔒 WebSocket connection closed');
    });
}

testWebSocketConnection();
