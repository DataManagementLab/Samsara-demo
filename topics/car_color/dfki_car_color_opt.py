import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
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

with open('./config.json') as f:
    config = ujson.load(f)


env = StreamExecutionEnvironment.get_execution_environment()
#env.add_jars("file:///opt/flink/lib/flink-connector-kafka-3.4.0-1.20.jar", "file:///opt/flink/lib/kafka-clients-3.4.0.jar")

prompt_extraction = """
Analyze the image and follow these rules: If no car is visible, return the string "skip" and stop. If a car is visible, determine its color: if clearly identifiable, return a string containing the exact color name in lowercase (e.g., "red", "black"). Stick to simple colors such as red, black, blue, gray, yellow etc.. If not identifiable, return the string "color". Output exactly a single final string with the result from the color analysis and no punctuation. Do not add any extra text or explanation. Examples of valid outputs (do not copy, take as an example): red; color; black.
"""
car_color = "RED"

kafka_source = KafkaSource.builder()\
    .set_bootstrap_servers("localhost:9092")\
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

llm_answer_extract = cropped.map(MapLLMSkip(config["system"]["skip_amount"], config["LLM"]))

#filtered_stream = llm_answer_extract.filter(ColorFilter(car_color))
result_stream = llm_answer_extract.map(MapAddMetrics("Car Color Recognition"))
#result_stream = filtered_stream.map(MapAddMetrics())

kafka_sink = KafkaSink.builder() \
                      .set_bootstrap_servers("localhost:9092") \
                      .set_record_serializer(KafkaRecordSerializationSchema.builder()
                                                                           .set_topic("dfki_car_color_opt")
                                                                           .set_value_serialization_schema(SimpleStringSchema())
                                                                           .build()) \
                                                                           .build()

result_stream.map(lambda x : ujson.dumps(x)).map(lambda x: x, Types.STRING()).sink_to(kafka_sink)

env.execute("dfki_car_color_opt")
