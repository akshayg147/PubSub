#!/usr/bin/env python3
"""
In-Memory Pub/Sub System
A Python-based WebSocket and REST API server for real-time messaging.
"""

import asyncio
import json
import logging
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set
import websockets
from aiohttp import web, WSMsgType
import signal
import sys

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class Topic:
    """Represents a topic with subscribers and message history."""
    
    def __init__(self, name: str, max_history: int = 100):
        self.name = name
        self.subscribers: Set[str] = set()
        self.message_history = deque(maxlen=max_history)
        self.message_count = 0
        self.created_at = time.time()
    
    def add_subscriber(self, client_id: str):
        """Add a subscriber to this topic."""
        self.subscribers.add(client_id)
    
    def remove_subscriber(self, client_id: str):
        """Remove a subscriber from this topic."""
        self.subscribers.discard(client_id)
    
    def add_message(self, message: dict):
        """Add a message to the topic's history."""
        self.message_history.append(message)
        self.message_count += 1
    
    def get_last_n_messages(self, n: int) -> List[dict]:
        """Get the last N messages from history."""
        return list(self.message_history)[-n:] if n > 0 else []

class Client:
    """Represents a WebSocket client connection."""
    
    def __init__(self, client_id: str, websocket: web.WebSocketResponse):
        self.client_id = client_id
        self.websocket = websocket
        self.subscribed_topics: Set[str] = set()
        self.message_queue = deque(maxlen=100)  # Backpressure: bounded queue
        self.connected_at = time.time()
        self.last_ping = time.time()
    
    def subscribe_to_topic(self, topic_name: str):
        """Subscribe client to a topic."""
        self.subscribed_topics.add(topic_name)
    
    def unsubscribe_from_topic(self, topic_name: str):
        """Unsubscribe client from a topic."""
        self.subscribed_topics.discard(topic_name)
    
    def add_message_to_queue(self, message: dict) -> bool:
        """Add message to client's queue. Returns True if added, False if dropped."""
        if len(self.message_queue) >= 100:  # Queue is full
            # Drop oldest message (backpressure policy)
            self.message_queue.popleft()
            return False
        self.message_queue.append(message)
        return True
    
    def get_queued_messages(self) -> List[dict]:
        """Get all queued messages and clear the queue."""
        messages = list(self.message_queue)
        self.message_queue.clear()
        return messages

class PubSubServer:
    """Main Pub/Sub server implementation."""
    
    def __init__(self):
        self.topics: Dict[str, Topic] = {}
        self.clients: Dict[str, Client] = {}
        self.start_time = time.time()
        self.shutdown_event = asyncio.Event()
        
        # Statistics
        self.total_messages_published = 0
        self.total_subscriptions = 0
        
        # Graceful shutdown
        self.new_connections_allowed = True
    
    async def start(self, host: str = '0.0.0.0', port: int = 8080):
        """Start the Pub/Sub server."""
        logger.info(f"Starting Pub/Sub server on {host}:{port}")
        
        # Setup graceful shutdown
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda s, f: asyncio.create_task(self.shutdown()))
        
        # Create aiohttp app
        app = web.Application()
        
        # Add routes
        app.router.add_post('/topics', self.create_topic)
        app.router.add_delete('/topics/{name}', self.delete_topic)
        app.router.add_get('/topics', self.list_topics)
        app.router.add_get('/health', self.health_check)
        app.router.add_get('/stats', self.get_stats)
        app.router.add_get('/ws', self.websocket_handler)
        
        # Start server
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, host, port)
        await site.start()
        
        logger.info(f"Server started successfully on {host}:{port}")
        
        # Wait for shutdown signal
        await self.shutdown_event.wait()
        
        # Graceful shutdown
        await self.graceful_shutdown()
        await runner.cleanup()
        logger.info("Server shutdown complete")
    
    async def shutdown(self):
        """Initiate graceful shutdown."""
        logger.info("Shutdown signal received, initiating graceful shutdown...")
        self.shutdown_event.set()
    
    async def graceful_shutdown(self):
        """Perform graceful shutdown operations."""
        logger.info("Starting graceful shutdown...")
        
        # Stop accepting new connections
        self.new_connections_allowed = False
        
        # Send info message to all clients about shutdown
        shutdown_message = {
            "type": "info",
            "msg": "server_shutdown",
            "ts": datetime.now(timezone.utc).isoformat()
        }
        
        # Send shutdown message to all clients
        for client in list(self.clients.values()):
            try:
                await client.websocket.send(json.dumps(shutdown_message))
            except Exception as e:
                logger.warning(f"Failed to send shutdown message to {client.client_id}: {e}")
        
        # Close all WebSocket connections
        for client in list(self.clients.values()):
            try:
                await client.websocket.close()
            except Exception as e:
                logger.warning(f"Failed to close connection for {client.client_id}: {e}")
        
        # Clear all data
        self.clients.clear()
        self.topics.clear()
        
        logger.info("Graceful shutdown completed")
    
    # REST API endpoints
    
    async def create_topic(self, request: web.Request) -> web.Response:
        """Create a new topic."""
        try:
            data = await request.json()
            topic_name = data.get('name')
            
            if not topic_name:
                return web.json_response(
                    {"error": "Topic name is required"}, 
                    status=400
                )
            
            if topic_name in self.topics:
                return web.json_response(
                    {"error": "Topic already exists"}, 
                    status=409
                )
            
            self.topics[topic_name] = Topic(topic_name)
            logger.info(f"Topic '{topic_name}' created")
            
            return web.json_response(
                {"status": "created", "topic": topic_name}, 
                status=201
            )
            
        except Exception as e:
            logger.error(f"Error creating topic: {e}")
            return web.json_response(
                {"error": "Internal server error"}, 
                status=500
            )
    
    async def delete_topic(self, request: web.Request) -> web.Response:
        """Delete a topic and unsubscribe all clients."""
        try:
            topic_name = request.match_info['name']
            
            if topic_name not in self.topics:
                return web.json_response(
                    {"error": "Topic not found"}, 
                    status=404
                )
            
            topic = self.topics[topic_name]
            
            # Unsubscribe all clients from this topic
            for client_id in list(topic.subscribers):
                if client_id in self.clients:
                    client = self.clients[client_id]
                    client.unsubscribe_from_topic(topic_name)
                    
                    # Send info message about topic deletion
                    info_message = {
                        "type": "info",
                        "topic": topic_name,
                        "msg": "topic_deleted",
                        "ts": datetime.now(timezone.utc).isoformat()
                    }
                    
                    try:
                        await client.websocket.send(json.dumps(info_message))
                    except Exception as e:
                        logger.warning(f"Failed to send topic deletion message to {client_id}: {e}")
            
            # Delete the topic
            del self.topics[topic_name]
            logger.info(f"Topic '{topic_name}' deleted")
            
            return web.json_response(
                {"status": "deleted", "topic": topic_name}
            )
            
        except Exception as e:
            logger.error(f"Error deleting topic: {e}")
            return web.json_response(
                {"error": "Internal server error"}, 
                status=500
            )
    
    async def list_topics(self, request: web.Request) -> web.Response:
        """List all topics with subscriber counts."""
        try:
            topics_list = []
            for topic_name, topic in self.topics.items():
                topics_list.append({
                    "name": topic_name,
                    "subscribers": len(topic.subscribers)
                })
            
            return web.json_response({"topics": topics_list})
            
        except Exception as e:
            logger.error(f"Error listing topics: {e}")
            return web.json_response(
                {"error": "Internal server error"}, 
                status=500
            )
    
    async def health_check(self, request: web.Request) -> web.Response:
        """Get basic health information."""
        try:
            uptime = int(time.time() - self.start_time)
            total_subscribers = sum(len(topic.subscribers) for topic in self.topics.values())
            
            return web.json_response({
                "uptime_sec": uptime,
                "topics": len(self.topics),
                "subscribers": total_subscribers
            })
            
        except Exception as e:
            logger.error(f"Error in health check: {e}")
            return web.json_response(
                {"error": "Internal server error"}, 
                status=500
            )
    
    async def get_stats(self, request: web.Request) -> web.Response:
        """Get detailed statistics per topic."""
        try:
            stats = {"topics": {}}
            
            for topic_name, topic in self.topics.items():
                stats["topics"][topic_name] = {
                    "messages": topic.message_count,
                    "subscribers": len(topic.subscribers)
                }
            
            return web.json_response(stats)
            
        except Exception as e:
            logger.error(f"Error getting stats: {e}")
            return web.json_response(
                {"error": "Internal server error"}, 
                status=500
            )
    
    # WebSocket handling
    
    async def websocket_handler(self, request: web.Request) -> web.WebSocketResponse:
        """Handle WebSocket connections."""
        if not self.new_connections_allowed:
            return web.Response(status=503, text="Server is shutting down")
        
        ws = web.WebSocketResponse(heartbeat=30)
        await ws.prepare(request)
        
        client_id = None
        
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                        # Extract client_id from the first message for cleanup
                        if client_id is None and data.get('client_id'):
                            client_id = data.get('client_id')
                        response = await self.handle_websocket_message(data, ws)
                        if response:
                            await ws.send_str(json.dumps(response))
                    except json.JSONDecodeError:
                        error_response = {
                            "type": "error",
                            "error": {
                                "code": "BAD_REQUEST",
                                "message": "Invalid JSON format"
                            },
                            "ts": datetime.now(timezone.utc).isoformat()
                        }
                        await ws.send_str(json.dumps(error_response))
                elif msg.type == WSMsgType.ERROR:
                    logger.error(f"WebSocket error: {ws.exception()}")
                    break
        except Exception as e:
            logger.error(f"WebSocket error: {e}")
        finally:
            # Clean up client
            if client_id and client_id in self.clients:
                await self.remove_client(client_id)
            await ws.close()
        
        return ws
    
    async def handle_websocket_message(self, data: dict, websocket: web.WebSocketResponse) -> Optional[dict]:
        """Handle incoming WebSocket messages."""
        message_type = data.get('type')
        request_id = data.get('request_id')
        
        if message_type == 'subscribe':
            return await self.handle_subscribe(data, websocket)
        elif message_type == 'unsubscribe':
            return await self.handle_unsubscribe(data, websocket)
        elif message_type == 'publish':
            return await self.handle_publish(data, websocket)
        elif message_type == 'ping':
            return await self.handle_ping(data, websocket)
        else:
            return {
                "type": "error",
                "request_id": request_id,
                "error": {
                    "code": "BAD_REQUEST",
                    "message": f"Unknown message type: {message_type}"
                },
                "ts": datetime.now(timezone.utc).isoformat()
            }
    
    async def handle_subscribe(self, data: dict, websocket: web.WebSocketResponse) -> dict:
        """Handle subscribe message."""
        topic_name = data.get('topic')
        client_id = data.get('client_id')
        last_n = data.get('last_n', 0)
        request_id = data.get('request_id')
        
        if not topic_name or not client_id:
            return {
                "type": "error",
                "request_id": request_id,
                "error": {
                    "code": "BAD_REQUEST",
                    "message": "Topic and client_id are required"
                },
                "ts": datetime.now(timezone.utc).isoformat()
            }
        
        # Create topic if it doesn't exist
        if topic_name not in self.topics:
            self.topics[topic_name] = Topic(topic_name)
        
        # Create or get client
        if client_id not in self.clients:
            self.clients[client_id] = Client(client_id, websocket)
        
        client = self.clients[client_id]
        topic = self.topics[topic_name]
        
        # Subscribe client to topic
        client.subscribe_to_topic(topic_name)
        topic.add_subscriber(client_id)
        self.total_subscriptions += 1
        
        # Send acknowledgment
        ack_response = {
            "type": "ack",
            "request_id": request_id,
            "topic": topic_name,
            "status": "ok",
            "ts": datetime.now(timezone.utc).isoformat()
        }
        
        # Send historical messages if requested
        if last_n > 0:
            historical_messages = topic.get_last_n_messages(last_n)
            for msg in historical_messages:
                event_message = {
                    "type": "event",
                    "topic": topic_name,
                    "message": msg,
                    "ts": datetime.now(timezone.utc).isoformat()
                }
                try:
                    await websocket.send_str(json.dumps(event_message))
                except Exception as e:
                    logger.warning(f"Failed to send historical message to {client_id}: {e}")
        
        logger.info(f"Client {client_id} subscribed to topic {topic_name}")
        return ack_response
    
    async def handle_unsubscribe(self, data: dict, websocket: web.WebSocketResponse) -> dict:
        """Handle unsubscribe message."""
        topic_name = data.get('topic')
        client_id = data.get('client_id')
        request_id = data.get('request_id')
        
        if not topic_name or not client_id:
            return {
                "type": "error",
                "request_id": request_id,
                "error": {
                    "code": "BAD_REQUEST",
                    "message": "Topic and client_id are required"
                },
                "ts": datetime.now(timezone.utc).isoformat()
            }
        
        if client_id in self.clients and topic_name in self.topics:
            client = self.clients[client_id]
            topic = self.topics[topic_name]
            
            client.unsubscribe_from_topic(topic_name)
            topic.remove_subscriber(client_id)
            
            logger.info(f"Client {client_id} unsubscribed from topic {topic_name}")
        
        return {
            "type": "ack",
            "request_id": request_id,
            "topic": topic_name,
            "status": "ok",
            "ts": datetime.now(timezone.utc).isoformat()
        }
    
    async def handle_publish(self, data: dict, websocket: web.WebSocketResponse) -> dict:
        """Handle publish message."""
        topic_name = data.get('topic')
        message_data = data.get('message', {})
        request_id = data.get('request_id')
        
        if not topic_name or not message_data:
            return {
                "type": "error",
                "request_id": request_id,
                "error": {
                    "code": "BAD_REQUEST",
                    "message": "Topic and message are required"
                },
                "ts": datetime.now(timezone.utc).isoformat()
            }
        
        if topic_name not in self.topics:
            return {
                "type": "error",
                "request_id": request_id,
                "error": {
                    "code": "TOPIC_NOT_FOUND",
                    "message": f"Topic '{topic_name}' not found"
                },
                "ts": datetime.now(timezone.utc).isoformat()
            }
        
        topic = self.topics[topic_name]
        
        # Create message with ID and timestamp
        message = {
            "id": str(uuid.uuid4()),
            "payload": message_data,
            "ts": datetime.now(timezone.utc).isoformat()
        }
        
        # Add to topic history
        topic.add_message(message)
        self.total_messages_published += 1
        
        # Fan-out: send to all subscribers
        event_message = {
            "type": "event",
            "topic": topic_name,
            "message": message,
            "ts": datetime.now(timezone.utc).isoformat()
        }
        
        # Send to all subscribers
        await self.broadcast_to_topic(topic_name, event_message)
        
        logger.info(f"Message published to topic {topic_name} with ID {message['id']}")
        
        return {
            "type": "ack",
            "request_id": request_id,
            "topic": topic_name,
            "status": "ok",
            "ts": datetime.now(timezone.utc).isoformat()
        }
    
    async def handle_ping(self, data: dict, websocket: web.WebSocketResponse) -> dict:
        """Handle ping message."""
        request_id = data.get('request_id')
        
        return {
            "type": "pong",
            "request_id": request_id,
            "ts": datetime.now(timezone.utc).isoformat()
        }
    
    async def broadcast_to_topic(self, topic_name: str, message: dict):
        """Broadcast message to all subscribers of a topic."""
        if topic_name not in self.topics:
            return
        
        topic = self.topics[topic_name]
        disconnected_clients = []
        
        for client_id in topic.subscribers:
            if client_id not in self.clients:
                disconnected_clients.append(client_id)
                continue
            
            client = self.clients[client_id]
            
            # Add message to client's queue
            message_added = client.add_message_to_queue(message)
            
            if not message_added:
                # Queue overflow - send SLOW_CONSUMER error
                error_message = {
                    "type": "error",
                    "topic": topic_name,
                    "error": {
                        "code": "SLOW_CONSUMER",
                        "message": "Message queue overflow, oldest message dropped"
                    },
                    "ts": datetime.now(timezone.utc).isoformat()
                }
                
                try:
                    await client.websocket.send_str(json.dumps(error_message))
                except Exception as e:
                    logger.warning(f"Failed to send SLOW_CONSUMER error to {client_id}: {e}")
                    disconnected_clients.append(client_id)
        
        # Remove disconnected clients
        for client_id in disconnected_clients:
            topic.remove_subscriber(client_id)
            if client_id in self.clients:
                await self.remove_client(client_id)
    
    async def remove_client(self, client_id: str):
        """Remove a client and clean up all subscriptions."""
        if client_id not in self.clients:
            return
        
        client = self.clients[client_id]
        
        # Unsubscribe from all topics
        for topic_name in list(client.subscribed_topics):
            if topic_name in self.topics:
                self.topics[topic_name].remove_subscriber(client_id)
        
        # Remove client
        del self.clients[client_id]
        logger.info(f"Client {client_id} disconnected")

async def main():
    """Main entry point."""
    server = PubSubServer()
    await server.start()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Server interrupted by user")
    except Exception as e:
        logger.error(f"Server error: {e}")
        sys.exit(1)
