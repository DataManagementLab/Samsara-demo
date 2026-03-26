import asyncio
import json
import ujson
import sys
import os
from fastapi import FastAPI, WebSocket
from aiokafka import AIOKafkaConsumer
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from job_redeployment import jobReset 
app = FastAPI()

#Paths of Flink, queries to submit and extra files to send to Flink relative to the directory of this file (/Page/server.py)
FLINK_PATH = "../environment/flink-1.20.3/bin/flink"
CODE_DIR = "../topics/car_color/"
# -----------------------------
# Connection manager
# -----------------------------

class ConnectionManager:
    def __init__(self):
        self.connections: set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.connections.add(ws)

    def disconnect(self, ws: WebSocket):
        self.connections.discard(ws)

    async def broadcast(self, message: dict):
        dead = set()
        for ws in self.connections:
            try:
                await ws.send_text(json.dumps(message))
            except Exception:
                dead.add(ws)

        for ws in dead:
            self.disconnect(ws)


naive_manager = ConnectionManager()
opt_manager = ConnectionManager()

# -----------------------------
# Kafka consumers
# -----------------------------

async def consume_topic(
    topic: str,
    manager: ConnectionManager,
):
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers="localhost:9092",
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )

    await consumer.start()
    t = 0

    try:
        async for msg in consumer:
            decoded = ujson.loads(msg.value.decode("utf-8"))

            payload = {
                "time": t,
                "value": decoded["Frame Latency"],
            }
            t += 1

            await manager.broadcast(payload)

    finally:
        await consumer.stop()

# -----------------------------
# App lifecycle
# -----------------------------

@app.on_event("startup")
async def startup():
    app.state.naive_task = asyncio.create_task(
        consume_topic("dfki_car_color_naive", naive_manager)
    )
    app.state.opt_task = asyncio.create_task(
        consume_topic("dfki_car_color_opt", opt_manager)
    )


@app.on_event("shutdown")
async def shutdown():
    app.state.naive_task.cancel()
    app.state.opt_task.cancel()

# -----------------------------
# WebSocket endpoints
# -----------------------------

@app.websocket("/ws-naive")
async def ws_naive(ws: WebSocket):
    await naive_manager.connect(ws)
    try:
        while True:
            await ws.receive_text()  # keepalive
    except Exception:
        naive_manager.disconnect(ws)


@app.websocket("/ws-optimised")
async def ws_optimised(ws: WebSocket):
    await opt_manager.connect(ws)
    try:
        while True:
            await ws.receive_text()
    except Exception:
        opt_manager.disconnect(ws)

@app.websocket("/job-reset")
async def ws_job_reset(ws: WebSocket):
    await ws.accept()
    loop = asyncio.get_running_loop()
    try:
        while True:
            message = await ws.receive_text()
            if message:
            #    jobReset(message, FLINK_PATH, CODE_DIR) 
                await loop.run_in_executor(
                                    None,  # default thread pool
                                    jobReset,
                                    message,
                                    FLINK_PATH,
                                    CODE_DIR,
                                )
    except Exception:
        pass

