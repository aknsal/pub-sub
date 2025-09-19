#!/usr/bin/env python3
"""
Simple WebSocket client for testing the pub/sub system
Usage: python3 test-websocket.py
"""

import asyncio
import websockets
import json
import uuid

async def test_websocket():
    uri = "ws://localhost:8080/ws"
    
    print("🔌 Connecting to WebSocket server...")
    
    try:
        async with websockets.connect(uri) as websocket:
            print("✅ Connected to server!")
            
            # Test 1: Subscribe to topic
            subscribe_msg = {
                "type": "subscribe",
                "topic": "orders",
                "client_id": "test-client-python",
                "last_n": 5,
                "request_id": f"req-{uuid.uuid4()}"
            }
            
            print(f"📤 Sending subscribe message...")
            await websocket.send(json.dumps(subscribe_msg))
            
            # Wait for acknowledgment
            response = await websocket.recv()
            print(f"📥 Received: {json.loads(response)}")
            
            # Test 2: Publish a message
            publish_msg = {
                "type": "publish",
                "topic": "orders",
                "message": {
                    "id": str(uuid.uuid4()),
                    "payload": {
                        "order_id": "ORD-PYTHON-001",
                        "amount": 150.75,
                        "currency": "USD",
                        "customer": "test-customer"
                    }
                },
                "request_id": f"req-{uuid.uuid4()}"
            }
            
            print(f"📤 Publishing message...")
            await websocket.send(json.dumps(publish_msg))
            
            # Wait for responses (ack + event)
            for i in range(2):
                response = await websocket.recv()
                parsed_response = json.loads(response)
                print(f"📥 Received: {parsed_response}")
                
                if parsed_response.get('type') == 'event':
                    print("🎉 Message successfully received by subscriber!")
            
            # Test 3: Ping
            ping_msg = {
                "type": "ping",
                "request_id": f"ping-{uuid.uuid4()}"
            }
            
            print(f"📤 Sending ping...")
            await websocket.send(json.dumps(ping_msg))
            
            response = await websocket.recv()
            print(f"📥 Pong: {json.loads(response)}")
            
            print("\n✅ All tests completed successfully!")
            
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    print("🧪 Testing WebSocket Pub/Sub System")
    print("=" * 40)
    asyncio.run(test_websocket())
