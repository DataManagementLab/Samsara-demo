import cv2 as cv
import numpy as np
import time
import ujson
import argparse
import base64
import threading
import signal
from kafka import KafkaConsumer


query_names = {
"stolen-red": "Looking for Stolen Red Car", 
"color-detect": "Car Color Detection",
"stolen-num": "Looking for Car Number 2",
"num-detect": "Car Number Detection",
"multi-cars": "Multiple Cars in Frame", 
"obstacle": "Obstacle on Street",
}
def signal_handler(signal, frame):
    print("Process terminated")
    print("Killing receiver threads")
    exit(1)

signal.signal(signal.SIGINT, signal_handler)

parser=argparse.ArgumentParser()
parser.add_argument("--query_name")
parser.add_argument("--save_path")
args=parser.parse_args()

query_name = args.query_name
save_path = args.save_path

# Start polling messages
idle_timeout = 60
last_message_time = time.time()
received_messages = 0

red_frame_threshold = 600 
orange_frame_threshold = 300 
green_frame_threshold = 60 
curr_frame = 0

background = cv.imread("Background_Videos.png")
background = cv.resize(background, (2160, 3840))
background_lock = threading.Lock()


shutdown_event = threading.Event()


def consume_video():
    global curr_frame 

    consumer = KafkaConsumer(
        "input",
        bootstrap_servers="10.0.2.51:9092",  # Kafka broker address
        auto_offset_reset="latest",  # Start reading from the beginning
        group_id=None,  # Consumer group ID
        enable_auto_commit=True  # Auto commit offsets
    )
    
    for message in consumer:

        if shutdown_event.is_set():
            break

        # Decode image
        decoded_data = ujson.loads(message.value.decode('utf-8'))
        
        # Decode the image  
        decoded_image = base64.b64decode(decoded_data["frame"])
        np_data = np.fromstring(decoded_image,np.uint8)
        frame = cv.imdecode(np_data, cv.IMREAD_UNCHANGED)

        frame_id = int(decoded_data["frame_id"])
        curr_frame = frame_id

        if frame is None:
            continue

        with background_lock:
            out = background

        resized_frame = cv.resize(frame, (1947, 1097))
        resized_frame = cv.putText(resized_frame, query_names[decoded_data["query"]], (40, 100), cv.FONT_HERSHEY_SIMPLEX, 3, (255, 255, 255), 4)
        resized_frame = cv.putText(resized_frame, str(frame_id).zfill(6), (1540, 100), cv.FONT_HERSHEY_SIMPLEX, 3, (255, 255, 255), 4)
        
        out[135:(135+1097), 107:(107+1947), :] = resized_frame 

        cv.namedWindow("window", cv.WND_PROP_FULLSCREEN)
        cv.setWindowProperty("window",cv.WND_PROP_FULLSCREEN,cv.WINDOW_FULLSCREEN)
        cv.imshow("window", out)

        #cv.imshow("Output", out)

        if cv.waitKey(1) & 0xFF == ord("q"):
            shutdown_event.set()
            break

    consumer.close()
    cv.destroyAllWindows()

def consume_video_optimised():

    global background
    global query
    global curr_frame

    consumer = KafkaConsumer(
        "dfki_car_color_opt", #Change this!
        bootstrap_servers="10.0.2.51:9092",  # Kafka broker address
        auto_offset_reset="latest",  # Start reading from the beginning
        group_id=None,  # Consumer group ID
        enable_auto_commit=True  # Auto commit offsets
    )
    #start with black frame, then override it 
    frame = np.zeros((500, 500, 3))
    color = (255, 255, 255)
    answer = ""
    for message in consumer:

        if shutdown_event.is_set():
            break

        # Decode image
        decoded_data = ujson.loads(message.value.decode('utf-8'))

        if decoded_data["image"] != "":
            decoded_image = base64.b64decode(decoded_data["image"])
            np_data = np.fromstring(decoded_image,np.uint8)
            frame = cv.imdecode(np_data, cv.IMREAD_UNCHANGED)
            answer = decoded_data["Answer"]
        if answer == "BLACK":
            answer = "car not detected"
        frame_id = int(decoded_data["Frame id"])
        difference = curr_frame - frame_id
        if difference >= red_frame_threshold:
            color = (0, 0, 204)   
        elif difference >= orange_frame_threshold: 
            color = (0, 128, 255)
        else:
            color = (0, 204, 0)


        resized_frame = cv.resize(frame, (1947, 1097))
        resized_frame = cv.putText(resized_frame, str(frame_id).zfill(6), (1540, 100), cv.FONT_HERSHEY_SIMPLEX, 3, color , 4)
        
        resized_frame = cv.putText(resized_frame, answer, (40, 100), cv.FONT_HERSHEY_SIMPLEX, 3, (255, 255, 255), 4)

        background[1408:(1408+1097), 107:(107+1947), :] = resized_frame


def consume_video_naive():

    global background
    global query
    global curr_frame

    consumer = KafkaConsumer(
        "dfki_car_color_naive", #Change this!
        bootstrap_servers="10.0.2.51:9092",  # Kafka broker address
        auto_offset_reset="latest",  # Start reading from the beginning
        group_id=None,  # Consumer group ID
        enable_auto_commit=True  # Auto commit offsets
    )
    
    frame = np.zeros((500, 500, 3))
    color = (255, 255, 255)
    answer = ""
    for message in consumer:

        if shutdown_event.is_set():
            break

        # Decode image
        decoded_data = ujson.loads(message.value.decode('utf-8'))
        if decoded_data["image"] != "":
            # Decode the image  
            decoded_image = base64.b64decode(decoded_data["image"])
            np_data = np.fromstring(decoded_image,np.uint8)
            frame = cv.imdecode(np_data, cv.IMREAD_UNCHANGED)
            answer = decoded_data["Answer"]
            if answer == "BLACK":
                answer = "car not detected"
        frame_id = int(decoded_data["Frame id"])
        difference = curr_frame - frame_id
        if difference >= red_frame_threshold:
            color = (0, 0, 204)   
        elif difference >= orange_frame_threshold: 
            color = (0, 128, 255)
        else:
            color = (0, 204, 0)
 
        resized_frame = cv.resize(frame, (1947, 1097))
        
        resized_frame = cv.putText(resized_frame, str(frame_id).zfill(6), (1540, 100), cv.FONT_HERSHEY_SIMPLEX, 3, color , 4)
        resized_frame = cv.putText(resized_frame, answer, (40, 100), cv.FONT_HERSHEY_SIMPLEX, 3, (255, 255, 255), 4)
        
       # with background_lock:
        background[2680:(2680+1097), 107:(107+1947), :] = resized_frame


t1 = threading.Thread(target=consume_video, args=(), daemon=True)
t2 = threading.Thread(target=consume_video_optimised, args=(), daemon=True)
t3 = threading.Thread(target=consume_video_naive, args=(), daemon=True)


t1.start()
t2.start()
t3.start()


t1.join()
t2.join()
t3.join()
