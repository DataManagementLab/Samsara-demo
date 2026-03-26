import cv2 as cv
import os
import threading
import base64
import sys
import time
import ujson
import json
import signal
from kafka import KafkaProducer
from fastapi import FastAPI, WebSocket

app = FastAPI()
prompt_dic = {}
with open('prompts.json') as f:
    prompt_dic=json.load(f)

def signal_handler(signal, frame):
    print("Process terminated")
    cap.release()
    cv.destroyAllWindows()
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)

topic = "input"
fps = 30

producer = KafkaProducer(bootstrap_servers=['10.0.2.51:9092'])
def send_message(key, value):
    producer.send(
        topic=topic, 
        key=str(key).encode(), 
        value=value
    )


camera_index = os.getenv("camera_index")
if not camera_index:
    print("camera_index environment variable not defined")
    exit(1)
cap = cv.VideoCapture(int(camera_index))

if not cap.isOpened():
    print("Camera not detected")
    exit()

prompt = ""
query = ""
send = False

@app.on_event("startup")
def startup():
    threading.Thread(target=send_image, daemon=True).start()

@app.websocket("/change-query")
async def ws_change_query(ws:WebSocket):
    global query
    global prompt
    await ws.accept()
    try:
        while True:
            message = await ws.receive_text()  # keepalive
            if message:
                query = message
                if message in prompt_dic:
                    prompt = prompt_dic[message] 
                else:
                    print("key: "+message+" not found. Loading default query (Car Color)")
                    query = "color-detect"
                    prompt = prompt_dic[query]

    except Exception:
        pass

@app.websocket("/send-video")
async def ws_send_video(ws:WebSocket):
    global send
    await ws.accept()
    try:
        while True:
            message = await ws.receive_text()  # keepalive
            if message:
                if message == "True":
                    send = True
                else:
                    send = False

    except Exception:
        pass


def send_image():
    global query
    global prompt
    global send
    frame_id = 0
    while True: 
        if prompt == "" or query == "" or send == False:
            time.sleep(0.5)
            continue
        ret, frame = cap.read()
        if not ret:
            print("Frame not correctly captured. Exiting.")
            break

        _, buffer = cv.imencode('.jpg', frame)
        image_encoded = base64.b64encode(buffer)
        send_message(
            frame_id,
            ujson.dumps({    
                "frame_id": frame_id,
                "frame" : image_encoded.decode(),
                "sent" : time.time(),
                "timestamp" : time.time_ns() // 1_000_000, 
                "prompt": prompt,
                "query": query

            }).encode()
        )
        frame_id += 1
        time.sleep(1/fps)

        
