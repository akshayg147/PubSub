#!/usr/bin/env python3
"""
Test Client for Pub/Sub System
Demonstrates WebSocket and REST API usage.
"""

import asyncio
import json
import time
import aiohttp
import uuid

class PubSubTestClient:
    """Test client for the Pub/Sub system."""
    
    def __init__(self, base_url: str = "http://0.0.0.0:8080"):
        self.base_url = base_url
        self.ws_url = base_url.replace("http", "ws") + "/ws"
        self.session = None
    
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    async def create_topic(self, name: str) -> dict:
        """Create a topic via REST API."""
        async with self.session.post(
            f"{self.base_url}/topics",
            json={"name": name}
        ) as response:
            return await response.json(), response.status
    
    async def delete_topic(self, name: str) -> dict:
        """Delete a topic via REST API."""
        async with self.session.delete(f"{self.base_url}/topics/{name}") as response:
            return await response.json(), response.status
    
    async def list_topics(self) -> dict:
        """List all topics via REST API."""
        async with self.session.get(f"{self.base_url}/topics") as response:
            return await response.json(), response.status
    
    async def get_health(self) -> dict:
        """Get health status via REST API."""
        async with self.session.get(f"{self.base_url}/health") as response:
            return await response.json(), response.status
    
    async def get_stats(self) -> dict:
        """Get statistics via REST API."""
        async with self.session.get(f"{self.base_url}/stats") as response:
            return await response.json(), response.status
    
    async def test_websocket_connection(self, client_id: str = None):
        """Test WebSocket connection and basic operations."""
        if client_id is None:
            client_id = f"test_client_{uuid.uuid4().hex[:8]}"
        
        print(f"🔌 Connecting to WebSocket as client: {client_id}")
        
        try:
            async with self.session.ws_connect(self.ws_url) as websocket:
                print("✅ WebSocket connected successfully")
                
                # Test 1: Subscribe to a topic
                print("\n📡 Testing subscription...")
                subscribe_msg = {
                    "type": "subscribe",
                    "topic": "test_topic",
                    "client_id": client_id,
                    "last_n": 3,
                    "request_id": "sub-1"
                }
                await websocket.send_str(json.dumps(subscribe_msg))
                
                # Wait for acknowledgment
                response = await websocket.receive_str()
                data = json.loads(response)
                print(f"📨 Received: {data}")
                
                if data.get("type") == "ack":
                    print("✅ Subscription successful")
                    
                    # Test 2: Publish a message
                    print("\n📤 Testing message publishing...")
                    publish_msg = {
                        "type": "publish",
                        "topic": "test_topic",
                        "message": {
                            "text": "Hello from test client!",
                            "timestamp": time.time(),
                            "client_id": client_id
                        },
                        "request_id": "pub-1"
                    }
                    await websocket.send_str(json.dumps(publish_msg))
                    
                    # Wait for acknowledgment
                    response = await websocket.receive_str()
                    data = json.loads(response)
                    print(f"📨 Received: {data}")
                    
                    if data.get("type") == "ack":
                        print("✅ Message published successfully")
                        
                        # Test 3: Wait for the published message
                        print("\n📥 Waiting for published message...")
                        response = await websocket.receive_str()
                        data = json.loads(response)
                        print(f"📨 Received: {data}")
                        
                        if data.get("type") == "event":
                            print("✅ Message received successfully")
                        else:
                            print(f"❌ Unexpected message type: {data.get('type')}")
                    else:
                        print(f"❌ Failed to publish message: {data}")
                        
                else:
                    print(f"❌ Subscription failed: {data}")
                
                # Test 4: Ping/Pong
                print("\n🏓 Testing ping/pong...")
                ping_msg = {
                    "type": "ping",
                    "request_id": "ping-1"
                }
                await websocket.send_str(json.dumps(ping_msg))
                
                response = await websocket.receive_str()
                data = json.loads(response)
                print(f"📨 Received: {data}")
                
                if data.get("type") == "pong":
                    print("✅ Ping/Pong successful")
                else:
                    print(f"❌ Ping/Pong failed: {data}")
                
                # Test 5: Unsubscribe
                print("\n📡 Testing unsubscription...")
                unsubscribe_msg = {
                    "type": "unsubscribe",
                    "topic": "test_topic",
                    "client_id": client_id,
                    "request_id": "unsub-1"
                }
                await websocket.send_str(json.dumps(unsubscribe_msg))
                
                response = await websocket.receive_str()
                data = json.loads(response)
                print(f"📨 Received: {data}")
                
                if data.get("type") == "ack":
                    print("✅ Unsubscription successful")
                else:
                    print(f"❌ Unsubscription failed: {data}")
                
        except Exception as e:
            print(f"❌ WebSocket error: {e}")
    
    async def run_comprehensive_test(self):
        """Run a comprehensive test of the Pub/Sub system."""
        print("🚀 Starting comprehensive Pub/Sub system test...\n")
        
        # Test REST API endpoints
        print("📋 Testing REST API endpoints...")
        
        # Health check
        print("\n🏥 Health check...")
        health_data, status = await self.get_health()
        print(f"Status: {status}")
        print(f"Response: {json.dumps(health_data, indent=2)}")
        
        # Create topic
        print("\n➕ Creating test topic...")
        topic_data, status = await self.create_topic("test_topic")
        print(f"Status: {status}")
        print(f"Response: {json.dumps(topic_data, indent=2)}")
        
        # List topics
        print("\n📋 Listing topics...")
        topics_data, status = await self.list_topics()
        print(f"Status: {status}")
        print(f"Response: {json.dumps(topics_data, indent=2)}")
        
        # Get stats
        print("\n📊 Getting statistics...")
        stats_data, status = await self.get_stats()
        print(f"Status: {status}")
        print(f"Response: {json.dumps(stats_data, indent=2)}")
        
        # Test WebSocket
        print("\n🔌 Testing WebSocket functionality...")
        await self.test_websocket_connection()
        
        # Get updated stats
        print("\n📊 Getting updated statistics...")
        stats_data, status = await self.get_stats()
        print(f"Status: {status}")
        print(f"Response: {json.dumps(stats_data, indent=2)}")
        
        # Delete topic
        print("\n🗑️ Deleting test topic...")
        delete_data, status = await self.delete_topic("test_topic")
        print(f"Status: {status}")
        print(f"Response: {json.dumps(delete_data, indent=2)}")
        
        # Final health check
        print("\n🏥 Final health check...")
        health_data, status = await self.get_health()
        print(f"Status: {status}")
        print(f"Response: {json.dumps(health_data, indent=2)}")
        
        print("\n✅ Comprehensive test completed!")

async def main():
    """Main test function."""
    print("🧪 Pub/Sub System Test Client")
    print("=" * 40)
    
    async with PubSubTestClient() as client:
        await client.run_comprehensive_test()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n⏹️ Test interrupted by user")
    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        import traceback
        traceback.print_exc()
