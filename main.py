import asyncio
import json
import os

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware


from app import tracking

from app.utils.logger import logger
from app.utils.globals import connected_clients

KAFKA_URL = os.getenv("KAFKA_URL")
app = FastAPI(docs_url="/!hidden_docs", redoc_url="/!hidden_redoc")

origins = [
    "http://localhost:3000",
    "http://localhost:3001"
]

# Middleware to handle CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=['GET', 'POST', 'PUT', 'DELETE'],
    allow_headers=["*"]
)


@app.on_event("startup")
async def startup():
    """ Called on application startup """
    # Run Kafka consumer in background (don’t await!)
    asyncio.create_task(consume_and_broadcast())


@app.on_event("shutdown")
async def shutdown():
    """ Clean up """
    # Close all client websockets on shutdown
    for oid, ws in list(connected_clients):
        try:
            await ws.close()
        except Exception:
            pass
        connected_clients.discard((oid, ws))


@app.websocket("/ws/track/{tracking_id}")
async def websocket_endpoint(websocket: WebSocket, tracking_id: str):
    await websocket.accept()
    connected_clients.add((tracking_id, websocket))
    logger.info(f"✅ Client subscribed to order {tracking_id}")
    try:
        while True:
            await asyncio.sleep(10)  # keep alive ping
    except WebSocketDisconnect:
        logger.info(f"❌ Client disconnected from order {tracking_id}")
        connected_clients.discard((tracking_id, websocket))
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        connected_clients.discard((tracking_id, websocket))
        await websocket.close()


async def consume_and_broadcast():
    """Background Kafka consumer that broadcasts to WebSocket clients"""
    while True:
        try:
            consumer = AIOKafkaConsumer(
                "driver-location",
                bootstrap_servers=KAFKA_URL,
                auto_offset_reset="latest",
                enable_auto_commit=True,
                group_id="location-group",
                value_deserializer=lambda x: json.loads(x.decode("utf-8"))
            )

            await consumer.start()
            logger.info("[x] Kafka consumer started. Waiting for location updates...")
            try:
                async for message in consumer:
                    data = message.value
                    logger.debug(f"[x] Kafka received: {data}")

                    dead = []
                    for oid, ws in list(connected_clients):
                        if str(oid) == str(data.get("tracking_id")):
                            try:
                                await ws.send_json(data)
                            except Exception as e:
                                logger.error(f"[x] Failed to send WS msg: {e}")
                                dead.append((oid, ws))

                    for entry in dead:
                        connected_clients.discard(entry)

            finally:
                await consumer.stop()
        except Exception as e:
            logger.error(f"[x] Kafka consumer error: {e}, retrying in 5s...")
            await asyncio.sleep(5)

@app.get("/")
async def root():
    return {"message": "Location Tracking with Kafka"}

app.include_router(tracking.router, prefix="/tracking", tags=["tracking"])
