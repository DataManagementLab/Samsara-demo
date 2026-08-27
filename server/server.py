import asyncio
import base64
import hmac
import time
import ujson
import sys
import os
from pathlib import Path
from fastapi import FastAPI, WebSocket, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from aiokafka import AIOKafkaConsumer

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from job_redeployment import jobReset 
from configs import (
    ADMIN_PASSWORD,
    ADMIN_TOKEN_SECRET,
    ADMIN_TOKEN_TTL_SECONDS,
    CORS_ORIGINS,
    FLINK_BIN,
    FLINK_JOB_DIR,
    KAFKA_BOOTSTRAP_SERVERS,
    OPENAI_API_KEY,
    OPENAI_GEN_ENABLED,
    OPENAI_GEN_MAX_DESCRIPTION_CHARS,
    OPENAI_GEN_MIN_DESCRIPTION_CHARS,
    OPENAI_GEN_MODEL,
    OPENAI_GEN_TIMEOUT_SECONDS,
    QUERY_DELAY_SECONDS,
)


KAFKA_BROKERS = KAFKA_BOOTSTRAP_SERVERS

from query_queue import QueryQueueService, ManualQueryGenerationError
from manual_query_generation import OpenAIManualQueryGenerator, ManualPromptGenerationError

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)

FLINK_PATH = FLINK_BIN
CODE_DIR = FLINK_JOB_DIR
PROMPT_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "prompts.json"))
PRESET_PROMPTS = ujson.loads(Path(PROMPT_PATH).read_text())

manual_query_generator = OpenAIManualQueryGenerator(
    api_key=OPENAI_API_KEY,
    model=OPENAI_GEN_MODEL,
    timeout_seconds=OPENAI_GEN_TIMEOUT_SECONDS,
    preset_prompts=PRESET_PROMPTS,
)


async def generate_manual_payload(description: str):
    if not OPENAI_GEN_ENABLED:
        raise ManualQueryGenerationError(
            "openai_unavailable",
            "Manual query generation is disabled on this server",
        )

    try:
        # OpenAI call runs in a worker thread to avoid blocking the event loop.
        return await asyncio.to_thread(manual_query_generator.generate, description)
    except ManualPromptGenerationError as exc:
        raise ManualQueryGenerationError(exc.code, exc.message) from exc

def create_admin_token():
    expires_at = str(int(time.time() + ADMIN_TOKEN_TTL_SECONDS))
    signature = hmac.digest(ADMIN_TOKEN_SECRET.encode(), expires_at.encode(), "sha256").hex()
    return base64.urlsafe_b64encode(f"{expires_at}:{signature}".encode()).decode()

def verify_admin_token(token: str | None):
    if not token:
        return False
    try:
        decoded = base64.urlsafe_b64decode(token.encode()).decode()
        expires_at, signature = decoded.split(":", 1)
        if int(expires_at) < time.time():
            return False
        expected = hmac.digest(ADMIN_TOKEN_SECRET.encode(), expires_at.encode(), "sha256").hex()
        return hmac.compare_digest(signature, expected)
    except Exception:
        return False

class ConnectionManager:
    def __init__(self):
        self.connections: set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.connections.add(ws)

    def disconnect(self, ws: WebSocket):
        self.connections.discard(ws)

    async def broadcast(self, message: dict):
        if not self.connections:
            return

        payload_str = ujson.dumps(message)
        tasks = []
        ws_list = list(self.connections)
        
        for ws in ws_list:
            tasks.append(ws.send_text(payload_str))
            
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        for ws, result in zip(ws_list, results):
            if isinstance(result, Exception):
                self.disconnect(ws)

naive_manager = ConnectionManager()
opt_manager = ConnectionManager()
log_manager = ConnectionManager()
queue_manager = ConnectionManager()
active_query_manager = ConnectionManager()

query_queue = QueryQueueService(
    queue_manager=queue_manager,
    active_manager=active_query_manager,
    prompt_path=PROMPT_PATH,
    delay_seconds=QUERY_DELAY_SECONDS,
    manual_prompt_generator=generate_manual_payload,
    min_manual_description_length=OPENAI_GEN_MIN_DESCRIPTION_CHARS,
    max_manual_description_length=OPENAI_GEN_MAX_DESCRIPTION_CHARS,
)


frame_lag_manager = ConnectionManager()

state = {
    "original_frame": 0,
    "naive_frame": 0,
    "opt_frame": 0,

    # "naive_llm_cumulative": 0,
    # "opt_llm_cumulative": 0,
}

def get_frame_id(decoded, fallback):
    return (
        decoded.get("frame_id")
        or decoded.get("Frame id")
        or fallback
    )


# -----------------------------
# Kafka consumers
# -----------------------------

async def consume_topic(
    topic: str,
    manager: ConnectionManager,
    kind: str,
):
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BROKERS,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )

    await consumer.start()
    t = 0

    try:
        async for msg in consumer:
            decoded = ujson.loads(msg.value.decode("utf-8"))

            frame_id = get_frame_id(decoded, t)
            latency = decoded.get("Frame Latency", 0)
            llm_called = decoded.get("llm_called", False)

            if kind == "naive":
                state["naive_frame"] = frame_id

            elif kind == "opt":
                state["opt_frame"] = frame_id

            payload = {
                "time": frame_id,
                "frame_id": frame_id,
                "value": latency,
                "llm_called": bool(llm_called),
            }

            t += 1

            await manager.broadcast(payload)

    finally:
        await consumer.stop()

async def consume_original(topic: str):
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BROKERS,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )

    await consumer.start()
    t = 0

    try:
        async for msg in consumer:
            decoded = ujson.loads(msg.value.decode("utf-8"))
            frame_id = get_frame_id(decoded, t)

            state["original_frame"] = frame_id
            t += 1

    finally:
        await consumer.stop()



async def broadcast_frame_lag():
    latest=0
    while True:
        original = state["original_frame"]
        opt = state["opt_frame"]
        naive = state["naive_frame"]
        if original>latest:
            # print(f"Original value is : {original}")
            latest=original
            payload = {
                "time": original,
                "original": original,
                "opt_lag": max(0, original - opt),
                "naive_lag": max(0, original - naive),
            }

            await frame_lag_manager.broadcast(payload)

        await asyncio.sleep(0.3)


@app.on_event("startup")
async def startup():
    query_queue.start()
    app.state.original_task = asyncio.create_task(
        consume_original("input")
    )

    app.state.naive_task = asyncio.create_task(
        consume_topic("naive", naive_manager, "naive")
    )

    app.state.opt_task = asyncio.create_task(
        consume_topic("optimized", opt_manager, "opt")
    )

    app.state.frame_lag_task = asyncio.create_task(
        broadcast_frame_lag()
    )

@app.on_event("shutdown")
async def shutdown():
    query_queue.stop()
    app.state.original_task.cancel()
    app.state.naive_task.cancel()
    app.state.opt_task.cancel()
    # app.state.llm_100_task.cancel()
    app.state.frame_lag_task.cancel()
    # app.state.bp_task.cancel()

@app.post("/admin-login")
async def admin_login(payload: dict):
    if payload.get("password") != ADMIN_PASSWORD:
        raise HTTPException(status_code=401, detail="Invalid password")
    return {"token": create_admin_token(), "expiresIn": ADMIN_TOKEN_TTL_SECONDS}

@app.websocket("/submit-query")
async def ws_submit_query(ws: WebSocket):
    await query_queue.ws_submit_query(ws)

@app.websocket("/ws-queue")
async def ws_queue(ws: WebSocket):
    await query_queue.ws_queue(ws)

@app.websocket("/ws-queue-admin")
async def ws_queue_admin(ws: WebSocket):
    if not verify_admin_token(ws.query_params.get("token")):
        await ws.close(code=1008)
        return
    await query_queue.ws_queue_admin(ws)

@app.websocket("/ws-active-query")
async def ws_active_query(ws: WebSocket):
    await query_queue.ws_active_query(ws)

@app.websocket("/send-video")
async def ws_send_video(ws: WebSocket):
    if not verify_admin_token(ws.query_params.get("token")):
        await ws.close(code=1008)
        return

    await ws.accept()
    try:
        while True:
            message = await ws.receive_text()
            await query_queue.broadcast_send_video(message == "True")
    except Exception:
        pass

@app.websocket("/ws-naive")
async def ws_naive(ws: WebSocket):
    await naive_manager.connect(ws)
    try:
        while True:
            await ws.receive_text()  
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

@app.websocket("/ws-logs")
async def ws_logs(ws: WebSocket):
    if not verify_admin_token(ws.query_params.get("token")):
        await ws.close(code=1008)
        return

    await log_manager.connect(ws)
    try:
        # Greet the client so it can confirm the stream is live.
        await ws.send_text(ujson.dumps({
            "time": time.strftime("%H:%M:%S"),
            "level": "info",
            "message": "Connected to server log stream",
        }))
        while True:
            await ws.receive_text()
    except Exception:
        log_manager.disconnect(ws)

@app.websocket("/job-reset")
async def ws_job_reset(ws: WebSocket):
    if not verify_admin_token(ws.query_params.get("token")):
        await ws.close(code=1008)
        return

    await ws.accept()
    loop = asyncio.get_running_loop()

    def log_fn(message: str, level: str = "info"):
        # Called from the executor thread running jobReset; schedule the
        # async broadcast back onto the event loop in a thread-safe way.
        payload = {
            "time": time.strftime("%H:%M:%S"),
            "level": level,
            "message": message,
        }
        asyncio.run_coroutine_threadsafe(log_manager.broadcast(payload), loop)

    print("WebSocket connection established for job reset.")
    try:
        while True:
            message = await ws.receive_text()
            if message:
                log_fn(f"Resubmit requested: {message}")
                try:
                    await loop.run_in_executor(
                        None,
                        jobReset,
                        message,
                        FLINK_PATH,
                        CODE_DIR,
                        log_fn,
                    )
                except Exception as e:
                    log_fn(f"Resubmit failed: {e}", "error")
    except Exception:
        pass

@app.websocket("/ws-frame-lag")
async def ws_frame_lag(ws: WebSocket):
    await frame_lag_manager.connect(ws)
    try:
        while True:
            await ws.receive_text()
    except Exception:
        frame_lag_manager.disconnect(ws)

# ---------------------------------------------------------------
# Frontend
# ---------------------------------------------------------------
#
# Serves the built React app from the same port as the API, so guests only
# need one URL and the browser treats the page and its websockets as one
# origin -- which is also why CORS_ORIGINS stops mattering for them.
#
# This mount MUST stay at the end of the file. Starlette matches routes in
# definition order and a mount at "/" matches everything, so moving it above
# the @app.websocket handlers would shadow every one of them and leave the
# dashboard connecting to a 404.
#
# The path is derived from __file__ rather than the cwd: uvicorn is started
# from server/ but the Flink jobs run from elsewhere, and that difference
# is what already forced a second copy of config.json into this directory.
_DIST_DIR = Path(__file__).resolve().parent.parent / "frontend" / "dist"

if _DIST_DIR.is_dir():
    app.mount("/", StaticFiles(directory=_DIST_DIR, html=True), name="frontend")
    print(f"[server] serving frontend from {_DIST_DIR}")
else:
    # Not fatal: the API is useful on its own, and a fresh clone has no build
    # yet. Only the page is missing, so say so instead of dying at import.
    print(
        f"[server] no frontend build at {_DIST_DIR} -- API only.\n"
        f"[server] run 'npm run build' in frontend/ to serve the dashboard."
    )
