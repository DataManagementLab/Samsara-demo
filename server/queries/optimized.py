import sys
import os

# Underscore-prefixed so the `from helper_functions import *` below cannot
# shadow it -- import * skips names starting with an underscore.
# One level up is server/, which holds helper_functions.py, llm_call.py and
# config.json. Two levels up is the repository root, which holds configs.py
# and prompts.json -- shared with the client, which is why they did not move
# into server/. Both have to be importable.
_SERVER_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
_REPO_ROOT = os.path.abspath(os.path.join(_SERVER_DIR, '..'))
sys.path.append(_SERVER_DIR)
sys.path.append(_REPO_ROOT)
import glob
import logging
import time
import base64
import requests
import random
import datetime
import ujson

import numpy as np
import cv2 as cv

from pyflink.common import Types, WatermarkStrategy, Configuration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner

from pyflink.util.java_utils import get_j_env_configuration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSink, KafkaRecordSerializationSchema, KafkaSource,KafkaOffsetsInitializer
from helper_functions import * 
from dotenv import load_dotenv
from pyflink.common.configuration import Configuration
from configs import KAFKA_BOOTSTRAP_SERVERS, LLM_BASE_URL

load_dotenv()


# This runs on the CLIENT, not on a TaskManager: `flink run -py` executes this
# whole file to build the JobGraph, and only env.execute() at the bottom
# submits anything. So './' here was the cwd of whoever invoked flink --
# run-flink.sh cds to the repo root and found config.json, while the UI button
# runs under uvicorn from server/ and did not. That is the only reason a
# second copy of config.json used to live alongside server.py.
#
# --pyFiles does not help: it extends PYTHONPATH, which governs `import`, not
# open(). That is why `from helper_functions import *` above resolves fine
# while this line did not -- sys.path was already made cwd-independent by the
# _REPO_ROOT line at the top, and this one never was.
#
# The cwd is still tried first, for the PyFlink worker process, whose cwd is
# the extracted --pyFiles directory holding its own copy of config.json.
for _candidate in ('config.json', os.path.join(_SERVER_DIR, 'config.json')):
    if os.path.isfile(_candidate):
        with open(_candidate) as f:
            config = ujson.load(f)
        break
else:
    raise FileNotFoundError(
        'config.json not found in the working directory ({}) or at {}'.format(
            os.getcwd(), _SERVER_DIR
        )
    )

flink_config = Configuration()
flink_config.set_string("python.fn-execution.bundle.size", "1")
# flink_config.set_string("python.fn-execution.bundle.time", "1000")
env = StreamExecutionEnvironment.get_execution_environment(flink_config)
#env.add_jars("file:///opt/flink/lib/flink-connector-kafka-3.4.0-1.20.jar", "file:///opt/flink/lib/kafka-clients-3.4.0.jar")

# DEAD CODE -- kept only as documentation of intent. Nothing reads this.
# MapLLMSkip is constructed with (skip_amount, llm, LLM_BASE_URL) and no prompt;
# the prompt it actually sends is data["prompt-opt"], which arrives per frame
# from camera-capture.py and originates in prompts.json under the active query.
# Editing the string below changes nothing. Edit prompts.json instead.
prompt_extraction = """
Analyze the image and follow these rules: If no car is visible, return the string "skip" and stop. If a car is visible, determine its color: if clearly identifiable, return a string containing the exact color name in lowercase (e.g., "red", "black"). Stick to simple colors such as red, black, blue, gray, yellow etc.. If not identifiable, return the string "color". Output exactly a single final string with the result from the color analysis and no punctuation. Do not add any extra text or explanation. Examples of valid outputs (do not copy, take as an example): red; color; black.
"""
car_color = "RED"

kafka_source = KafkaSource.builder()\
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)\
    .set_group_id("dfki")\
    .set_topics("input")\
    .set_value_only_deserializer(SimpleStringSchema())\
    .set_starting_offsets(KafkaOffsetsInitializer.latest())\
    .build()

watermark_strategy = WatermarkStrategy.for_monotonous_timestamps().with_timestamp_assigner(lambda event, _ : ujson.loads(event)["timestamp"])

video_stream = env.from_source(kafka_source, watermark_strategy, "Kafka Source")

# DECODE STREAM ###
decoded_video_stream = video_stream.map(MapDecodeStream())

# CV PREPROCESSING #
downsampled = decoded_video_stream.map(MapResizeImage(640, 640))

cropped = downsampled.map(MapCropImage(120, 525, 80, 540)) #semantic cropping: we know the cars will always pass in a given square: crop around that part.
# SEND FRAME TO LLM ###

llm_answer_extract = cropped.map(
    MapLLMSkip(config["system"]["skip_amount"], config["LLM"], LLM_BASE_URL)
)

#filtered_stream = llm_answer_extract.filter(ColorFilter(car_color))
result_stream = llm_answer_extract.map(MapAddMetrics("Car Color Recognition"))
#result_stream = filtered_stream.map(MapAddMetrics())

kafka_sink = KafkaSink.builder() \
                      .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS) \
                      .set_record_serializer(KafkaRecordSerializationSchema.builder()
                                                                           .set_topic("optimized")
                                                                           .set_value_serialization_schema(SimpleStringSchema())
                                                                           .build()) \
                                                                           .build()

result_stream.map(lambda x : ujson.dumps(x)).map(lambda x: x, Types.STRING()).sink_to(kafka_sink)

env.execute("optimized")
