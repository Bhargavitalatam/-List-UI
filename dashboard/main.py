import os
import json
import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from aiokafka import AIOKafkaConsumer
import logging

app = FastAPI()

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
FEATURE_STORE_TOPIC = os.getenv('FEATURE_STORE_TOPIC', 'feature-store')

# In-memory store for the latest features (simulating the state)
latest_features = {}
latest_metrics = {}
METRICS_TOPIC = os.getenv('METRICS_TOPIC', 'pipeline-metrics')

class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except:
                pass

manager = ConnectionManager()

async def consume_data(topic, storage, msg_type):
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"dashboard-{topic}-group",
        auto_offset_reset='earliest',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    await consumer.start()
    try:
        async for msg in consumer:
            data = msg.value
            data['msg_type'] = msg_type
            
            if msg_type == 'feature':
                key = f"{data.get('entity_id')}:{data.get('feature_name')}"
            else:
                key = data.get('metric_name', 'unknown')
            
            storage[key] = data
            await manager.broadcast(json.dumps(data))
    finally:
        await consumer.stop()

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(consume_data(FEATURE_STORE_TOPIC, latest_features, 'feature'))
    asyncio.create_task(consume_data(METRICS_TOPIC, latest_metrics, 'metric'))

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    # Send current state on connect
    for feature in latest_features.values():
        await websocket.send_text(json.dumps(feature))
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

app.mount("/", StaticFiles(directory="static", html=True), name="static")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8050)
