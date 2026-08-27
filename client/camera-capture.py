import cv2 as cv
import os
import threading
import base64
import sys
import time
import ujson
import json
import asyncio
import signal
import websockets
from kafka import KafkaProducer
import argparse
from queue import Queue

# configs.py and prompts.json are shared with the server and stay at the
# repository root, one level up from this file. Running `python
# client/camera-capture.py` puts client/ on sys.path, not the root, so the
# import below needs this. Same idiom as server/queries/*.py.
_HERE = os.path.dirname(os.path.abspath(__file__))
_REPO_ROOT = os.path.abspath(os.path.join(_HERE, '..'))
sys.path.append(_REPO_ROOT)

from configs import ACTIVE_QUERY_WS_URL, DEFAULT_QUERY, kafka_client_config


source = ""
# Anchored to this file rather than the working directory. Both used to be
# bare relative paths, which only resolved when you happened to launch from
# the repository root; from anywhere else prompts.json raised FileNotFoundError
# and the video silently opened nothing.
video_path = os.path.join(_HERE, "red-car-sample")

prompt_dic = {}
with open(os.path.join(_REPO_ROOT, 'prompts.json')) as f:
    prompt_dic = json.load(f)

def signal_handler(signal, frame):
    print("Process terminated")
    cap.release()
    cv.destroyAllWindows()
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)

topic = "input"
active_query_ws_url = ACTIVE_QUERY_WS_URL
#Lower target frame rate to reduce VM CPU load ---
fps = 30  

producer = KafkaProducer(**kafka_client_config())
def send_message(key, value):
    producer.send(
        topic=topic, 
        key=str(key).encode(), 
        value=value
    )

cap = cv.VideoCapture(f"{video_path}.mp4")

if source == "camera":
    print("Enter the index of your camera device: ")
    camera_index = int(input())
    assert(isinstance(camera_index, int))

    if not camera_index:
        print("camera_index environment variable not defined")
        exit(1)
    cap = cv.VideoCapture(int(camera_index))

if not cap.isOpened():
    print("Camera not detected")
    exit()

# Two prompts per query, one per pipeline. They differ in what they ask for
# when there is nothing to report: the optimized prompt answers 'skip', which
# MapLLMSkip uses to arm its frame-skip counter, while the naive prompt answers
# 'empty' and never says 'skip' at all. Sharing a single prompt was what made
# the naive pipeline emit 'skip' -- and, because MapLLM blanks the frame on
# that answer, made the naive video drop frames it had actually processed.
def prompts_for(query_id):
    entry = prompt_dic[query_id]

    # Tolerates the old flat {query: "prompt"} shape, so a prompts.json that
    # predates the split still starts rather than dying on a str index.
    if isinstance(entry, str):
        return entry, entry

    return entry["naive"], entry["optimized"]


query = DEFAULT_QUERY
if query not in prompt_dic:
    query = "color-detect"
prompt_naive, prompt_opt = prompts_for(query)
send = False

async def subscribe_active_query():
    global query
    global prompt_naive
    global prompt_opt
    global send

    while True:
        try:
            async with websockets.connect(active_query_ws_url, ping_interval=20, ping_timeout=20) as ws:
                print(f"Connected to active query stream: {active_query_ws_url}")
                async for message in ws:
                    data = ujson.loads(message)
                    if data.get("type") == "send-video":
                        send = bool(data.get("send"))
                        print(f"Send video updated: {send}")
                        continue

                    next_query = data.get("query")

                    # Manual queries arrive with their prompts inline, since
                    # they were generated on the fly and are not in
                    # prompts.json. "prompt" is the pre-split field name and is
                    # accepted as a fallback for both.
                    next_naive = data.get("promptNaive") or data.get("prompt")
                    next_opt = data.get("promptOptimized") or data.get("prompt")

                    if (
                        isinstance(next_naive, str) and next_naive.strip()
                        and isinstance(next_opt, str) and next_opt.strip()
                    ):
                        query = str(next_query or "manual-query").strip()
                        prompt_naive = next_naive.strip()
                        prompt_opt = next_opt.strip()
                        print(f"Active query updated: {query}")
                    elif next_query in prompt_dic:
                        query = next_query
                        prompt_naive, prompt_opt = prompts_for(next_query)
                        print(f"Active query updated: {query}")
                    else:
                        print(f"Ignoring unknown active query: {next_query}")
        except Exception as exc:
            print(f"Active query stream disconnected: {exc}. Retrying in 2s...")
            await asyncio.sleep(2)

async def send_image_async():
    global query
    global prompt_naive
    global prompt_opt
    global send

    frame_id = 0

    loop = asyncio.get_running_loop()

    while cap.isOpened():
        if prompt_naive == "" or prompt_opt == "" or query == "" or not send:
            await asyncio.sleep(0.1)
            continue
            
        ret, frame = await loop.run_in_executor(None, cap.read)
        if not ret:
            print(
                "Video ended or stuttered. "
                "Rewinding back to the beginning..."
            )

            cap.set(cv.CAP_PROP_POS_FRAMES, 0)
            ret, frame = cap.read()

            if not ret:
                print(
                    "Critical Error: Unable to restart "
                    "video stream. Exiting."
                )
                break

        #Downscale frame resolution ---
        # Reduces Base64 string payload size significantly, preventing VM out-of-memory crashes
        frame = cv.resize(frame, (640, 640))

        _, buffer = cv.imencode('.jpg', frame)
        image_encoded = base64.b64encode(buffer).decode('utf-8')
        
        payload = ujson.dumps({    
            "frame_id": frame_id,
            "frame" : image_encoded,
            "sent" : time.time(),
            "timestamp" : time.time_ns() // 1_000_000,
            # One prompt per pipeline. MapLLM reads prompt-naive, MapLLMSkip
            # reads prompt-opt; neither should ever see the other's wording.
            "prompt-naive": prompt_naive,
            "prompt-opt": prompt_opt,
            "query": query
        })
        
        await loop.run_in_executor(None, send_message, frame_id, payload.encode())
        
        frame_id += 1
        await asyncio.sleep(1 / fps)


async def main():
    await asyncio.gather(
        subscribe_active_query(),
        send_image_async(),
    )


if __name__ == "__main__":
    asyncio.run(main())
