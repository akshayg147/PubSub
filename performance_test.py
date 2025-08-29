#!/usr/bin/env python3
"""
Performance Test for Pub/Sub System
Tests throughput, latency, and concurrent connections.
"""

import asyncio
import json
import time
import aiohttp
import statistics
from typing import List, Dict
import uuid

class PerformanceTest:
    """Performance testing for the Pub/Sub system."""
    
    def __init__(self, base_url: str = "http://0.0.0.0:8080"):
        self.base_url = base_url
        self.ws_url = base_url.replace("http", "ws") + "/ws"
        self.session = None
        self.results = {}
    
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    async def create_topic(self, name: str):
        """Create a topic for testing."""
        async with self.session.post(
            f"{self.base_url}/topics",
            json={"name": name}
        ) as response:
            return await response.json()
    
    async def delete_topic(self, name: str):
        """Delete a test topic."""
        async with self.session.delete(f"{self.base_url}/topics/{name}") as response:
            return await response.json()
    
    async def test_single_client_throughput(self, topic_name: str, message_count: int = 1000):
        """Test throughput with a single client."""
        print(f"🚀 Testing single client throughput: {message_count} messages")
        
        start_time = time.time()
        received_count = 0
        latencies = []
        
        try:
            async with self.session.ws_connect(self.ws_url) as websocket:
                # Subscribe to topic
                subscribe_msg = {
                    "type": "subscribe",
                    "topic": topic_name,
                    "client_id": "perf_test_client",
                    "request_id": "perf_sub"
                }
                await websocket.send_str(json.dumps(subscribe_msg))
                
                # Wait for subscription confirmation
                response = await websocket.receive_str()
                data = json.loads(response)
                if data.get("type") != "ack":
                    print(f"❌ Subscription failed: {data}")
                    return
                
                print("✅ Subscribed successfully, starting performance test...")
                
                # Start receiving messages
                receive_task = asyncio.create_task(self._receive_messages(
                    websocket, message_count, latencies, received_count
                ))
                
                # Send messages
                send_start = time.time()
                for i in range(message_count):
                    message = {
                        "type": "publish",
                        "topic": topic_name,
                        "message": {
                            "sequence": i,
                            "timestamp": time.time(),
                            "data": f"Performance test message {i}"
                        },
                        "request_id": f"perf_pub_{i}"
                    }
                    await websocket.send_str(json.dumps(message))
                    
                    # Small delay to prevent overwhelming
                    if i % 100 == 0:
                        await asyncio.sleep(0.01)
                
                send_end = time.time()
                
                # Wait for all messages to be received
                await receive_task
                
                end_time = time.time()
                
                # Calculate metrics
                total_time = end_time - start_time
                send_time = send_end - send_start
                throughput = message_count / total_time
                send_throughput = message_count / send_time
                
                if latencies:
                    avg_latency = statistics.mean(latencies)
                    min_latency = min(latencies)
                    max_latency = max(latencies)
                    p95_latency = statistics.quantiles(latencies, n=20)[18] if len(latencies) >= 20 else None
                else:
                    avg_latency = min_latency = max_latency = p95_latency = 0
                
                self.results['single_client'] = {
                    'message_count': message_count,
                    'total_time': total_time,
                    'send_time': send_time,
                    'throughput': throughput,
                    'send_throughput': send_throughput,
                    'avg_latency': avg_latency,
                    'min_latency': min_latency,
                    'max_latency': max_latency,
                    'p95_latency': p95_latency,
                    'received_count': received_count
                }
                
                print(f"✅ Single client test completed:")
                print(f"   Messages: {message_count}")
                print(f"   Total time: {total_time:.2f}s")
                print(f"   Send time: {send_time:.2f}s")
                print(f"   Throughput: {throughput:.2f} msg/s")
                print(f"   Send throughput: {send_throughput:.2f} msg/s")
                print(f"   Received: {received_count}")
                if latencies:
                    print(f"   Avg latency: {avg_latency*1000:.2f}ms")
                    print(f"   Min latency: {min_latency*1000:.2f}ms")
                    print(f"   Max latency: {max_latency*1000:.2f}ms")
                    if p95_latency:
                        print(f"   P95 latency: {p95_latency*1000:.2f}ms")
                
        except Exception as e:
            print(f"❌ Single client test failed: {e}")
    
    async def _receive_messages(self, websocket, expected_count: int, latencies: List[float], received_count: int):
        """Receive messages and measure latency."""
        try:
            while received_count < expected_count:
                message = await websocket.receive_str()
                data = json.loads(message)
                
                if data.get("type") == "event":
                    received_count += 1
                    # Calculate latency if we have the original timestamp
                    if "timestamp" in data.get("message", {}).get("payload", {}):
                        latency = time.time() - data["message"]["payload"]["timestamp"]
                        latencies.append(latency)
                    
                    if received_count % 100 == 0:
                        print(f"   📥 Received {received_count}/{expected_count} messages")
                        
                elif data.get("type") == "ack":
                    # Ignore acknowledgments
                    pass
                else:
                    print(f"   📨 Unexpected message: {data.get('type')}")
                    
        except Exception as e:
            print(f"   ❌ Error receiving messages: {e}")
    
    async def test_concurrent_clients(self, topic_name: str, client_count: int = 10, messages_per_client: int = 100):
        """Test with multiple concurrent clients."""
        print(f"🚀 Testing concurrent clients: {client_count} clients, {messages_per_client} messages each")
        
        start_time = time.time()
        tasks = []
        
        # Create concurrent client tasks
        for i in range(client_count):
            client_id = f"concurrent_client_{i}"
            task = asyncio.create_task(
                self._concurrent_client_test(topic_name, client_id, messages_per_client)
            )
            tasks.append(task)
        
        # Wait for all clients to complete
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        end_time = time.time()
        total_time = end_time - start_time
        total_messages = client_count * messages_per_client
        
        # Calculate aggregate metrics
        successful_clients = sum(1 for r in results if not isinstance(r, Exception))
        failed_clients = client_count - successful_clients
        
        throughput = total_messages / total_time if total_time > 0 else 0
        
        self.results['concurrent_clients'] = {
            'client_count': client_count,
            'messages_per_client': messages_per_client,
            'total_messages': total_messages,
            'total_time': total_time,
            'throughput': throughput,
            'successful_clients': successful_clients,
            'failed_clients': failed_clients
        }
        
        print(f"✅ Concurrent clients test completed:")
        print(f"   Clients: {client_count}")
        print(f"   Messages per client: {messages_per_client}")
        print(f"   Total messages: {total_messages}")
        print(f"   Total time: {total_time:.2f}s")
        print(f"   Throughput: {throughput:.2f} msg/s")
        print(f"   Successful clients: {successful_clients}")
        print(f"   Failed clients: {failed_clients}")
    
    async def _concurrent_client_test(self, topic_name: str, client_id: str, message_count: int):
        """Test a single concurrent client."""
        try:
            async with self.session.ws_connect(self.ws_url) as websocket:
                # Subscribe
                subscribe_msg = {
                    "type": "subscribe",
                    "topic": topic_name,
                    "client_id": client_id,
                    "request_id": f"concurrent_sub_{client_id}"
                }
                await websocket.send_str(json.dumps(subscribe_msg))
                
                # Wait for subscription confirmation
                response = await websocket.receive_str()
                data = json.loads(response)
                if data.get("type") != "ack":
                    return False
                
                # Send messages
                for i in range(message_count):
                    message = {
                        "type": "publish",
                        "topic": topic_name,
                        "message": {
                            "client_id": client_id,
                            "sequence": i,
                            "timestamp": time.time()
                        },
                        "request_id": f"concurrent_pub_{client_id}_{i}"
                    }
                    await websocket.send_str(json.dumps(message))
                    
                    # Small delay
                    if i % 50 == 0:
                        await asyncio.sleep(0.01)
                
                return True
                
        except Exception as e:
            print(f"   ❌ Client {client_id} failed: {e}")
            return False
    
    async def run_performance_suite(self):
        """Run the complete performance test suite."""
        print("🧪 Pub/Sub System Performance Test Suite")
        print("=" * 50)
        
        # Create test topic
        topic_name = f"perf_test_{uuid.uuid4().hex[:8]}"
        print(f"📝 Creating test topic: {topic_name}")
        await self.create_topic(topic_name)
        
        try:
            # Test 1: Single client throughput
            await self.test_single_client_throughput(topic_name, 1000)
            
            print("\n" + "="*50 + "\n")
            
            # Test 2: Concurrent clients
            await self.test_concurrent_clients(topic_name, 10, 100)
            
            # Print summary
            print("\n" + "="*50)
            print("📊 PERFORMANCE TEST SUMMARY")
            print("="*50)
            
            if 'single_client' in self.results:
                sc = self.results['single_client']
                print(f"Single Client Performance:")
                print(f"  Throughput: {sc['throughput']:.2f} msg/s")
                print(f"  Send Throughput: {sc['send_throughput']:.2f} msg/s")
                print(f"  Avg Latency: {sc['avg_latency']*1000:.2f}ms")
                print(f"  P95 Latency: {sc['p95_latency']*1000:.2f}ms" if sc['p95_latency'] else "  P95 Latency: N/A")
            
            if 'concurrent_clients' in self.results:
                cc = self.results['concurrent_clients']
                print(f"\nConcurrent Clients Performance:")
                print(f"  Total Throughput: {cc['throughput']:.2f} msg/s")
                print(f"  Successful Clients: {cc['successful_clients']}/{cc['client_count']}")
                print(f"  Total Messages: {cc['total_messages']}")
            
        finally:
            # Clean up
            print(f"\n🧹 Cleaning up test topic: {topic_name}")
            await self.delete_topic(topic_name)

async def main():
    """Main performance test function."""
    async with PerformanceTest() as tester:
        await tester.run_performance_suite()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n⏹️ Performance test interrupted by user")
    except Exception as e:
        print(f"\n❌ Performance test failed: {e}")
        import traceback
        traceback.print_exc()
