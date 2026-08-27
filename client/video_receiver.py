import argparse
import base64
import signal
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

import cv2 as cv
import numpy as np
# from panel import state
import ujson
from dotenv import load_dotenv
from kafka import KafkaConsumer

# configs.py is shared with the server and stays at the repository root, one
# level up. Running `python client/video_receiver.py` puts client/ on sys.path,
# not the root, so the import below needs this.
import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from configs import kafka_client_config


# ============================================================
# Configuration
# ============================================================

load_dotenv()

INPUT_TOPIC = "input"
OPT_TOPIC = "optimized"
NAIVE_TOPIC = "naive"

WINDOW_NAME = "Samsara Streaming AI Demo"

DEFAULT_WIDTH = 1800
DEFAULT_HEIGHT = 900

QUERY_NAMES = {
    "red-detect": "Red Cars Detection",
    "color-detect": "Car Color Detection",
    "num2-detect": "Car Number 2 Detection",
    "num-detect": "Car Number Detection",
    "multi-cars": "Multiple Cars in Frame",
    "obstacle": "Obstacle on Street",
}


# ============================================================
# Theme
# OpenCV uses BGR
# ============================================================

COLOR_BACKGROUND = (24, 27, 34)

COLOR_CARD = (34, 39, 48)
COLOR_CARD_ALT = (40, 45, 55)
COLOR_BORDER = (68, 76, 90)

COLOR_TEXT = (245, 247, 250)
COLOR_MUTED = (164, 174, 190)

COLOR_ORIGINAL = (180, 180, 180)
COLOR_OPT = (255, 155, 55)
COLOR_NAIVE = (80, 95, 240)

COLOR_GOOD = (90, 205, 105)
COLOR_WARNING = (60, 175, 245)
COLOR_BAD = (75, 75, 235)

COLOR_SKIPPED = (220, 170, 65)
COLOR_LLM_CALL = (90, 205, 105)

COLOR_BLACK = (0, 0, 0)


# ============================================================
# Shared state
# ============================================================

@dataclass
class OriginalState:
    frame_id: int = 0
    query: str = ""
    image: Optional[np.ndarray] = None
    last_message_time: float = 0.0

    lock: threading.Lock = field(
        default_factory=threading.Lock,
        repr=False,
    )


@dataclass
class PipelineState:
    name: str
    topic: str

    frame_id: int = 0
    answer: str = "Waiting for result"
    query: str = ""

    latency_seconds: float = 0.0
    llm_called: bool = False

    image: Optional[np.ndarray] = None
    last_message_time: float = 0.0

    lock: threading.Lock = field(
        default_factory=threading.Lock,
        repr=False,
    )


original_state = OriginalState()

opt_state = PipelineState(
    name="OPTIMIZED",
    topic=OPT_TOPIC,
)

naive_state = PipelineState(
    name="NAIVE",
    topic=NAIVE_TOPIC,
)

shutdown_event = threading.Event()


# ============================================================
# Utility
# ============================================================

def decode_image(encoded: str) -> Optional[np.ndarray]:
    if not encoded:
        return None

    try:
        raw = base64.b64decode(encoded)
        array = np.frombuffer(raw, dtype=np.uint8)

        return cv.imdecode(
            array,
            cv.IMREAD_COLOR,
        )

    except Exception as exc:
        print(f"Image decode failed: {exc}")
        return None


def query_name(query: str) -> str:
    if not query:
        return "Waiting"

    return QUERY_NAMES.get(
        query,
        query.replace("-", " ").title(),
    )


def truncate(text, length):
    text = str(text)

    if len(text) <= length:
        return text

    return text[:length - 3] + "..."


def latency_text(seconds):
    if seconds <= 0:
        return "--"

    if seconds < 1:
        return f"{seconds * 1000:.2f} ms"

    return f"{seconds:.2f} s"


def connection_status(last_message_time):
    if last_message_time == 0:
        return "WAITING", COLOR_WARNING

    age = time.time() - last_message_time

    if age < 3:
        return "LIVE", COLOR_GOOD

    if age < 10:
        return "DELAYED", COLOR_WARNING

    return "DISCONNECTED", COLOR_BAD


# ============================================================
# Kafka
# ============================================================

def create_consumer(topic):
    config = kafka_client_config()

    config.update(
        {
            "auto_offset_reset": "latest",
            "group_id": None,
            "enable_auto_commit": False,
            "consumer_timeout_ms": 1000,
            "max_poll_records": 200,
        }
    )

    return KafkaConsumer(
        topic,
        **config,
    )


def latest_message(consumer):
    records = consumer.poll(
        timeout_ms=100,
        max_records=200,
    )

    messages = [
        message
        for batch in records.values()
        for message in batch
    ]

    return messages[-1] if messages else None


def consume_original():
    consumer = create_consumer(INPUT_TOPIC)

    try:
        while not shutdown_event.is_set():
            message = latest_message(consumer)

            if message is None:
                continue

            try:
                data = ujson.loads(
                    message.value.decode("utf-8")
                )

                image = decode_image(
                    data["frame"]
                )

                with original_state.lock:
                    original_state.frame_id = int(
                        data["frame_id"]
                    )

                    original_state.query = data["query"]

                    original_state.last_message_time = (
                        time.time()
                    )

                    if image is not None:
                        image = image_resize(image, 600, 450)
                        original_state.image = image

            except Exception as exc:
                print(
                    f"Original consumer error: {exc}"
                )

    finally:
        consumer.close()


def consume_pipeline(state):
    consumer = create_consumer(state.topic)

    try:
        while not shutdown_event.is_set():
            message = latest_message(consumer)

            if message is None:
                continue

            try:
                data = ujson.loads(
                    message.value.decode("utf-8")
                )

                image = decode_image(
                    data["image"]
                )

                llm_called = bool(
                    data["llm_called"]
                )

                # Two different strings mean "nothing to report", and only one
                # of them is uppercase: MapLLMSkip's counter emits 'SKIPPED' on
                # later frames, while the first frame of a run carries the
                # model's own answer verbatim -- lowercase 'skip', exactly as
                # prompts.json asks for it.
                #
                # Computed once because both the answer text and the video frame
                # below key off it. Writing the comparison twice by hand is what
                # let the lowercase case slip through and draw that first frame.
                answer_is_skip = str(
                    data["Answer"]
                ).strip().upper() in {"SKIP", "SKIPPED"}

                with state.lock:
                    state.frame_id = int(
                        data["Frame id"]
                    )

                    state.query = data["Query"]

                    state.latency_seconds = float(
                        data["Frame Latency"]
                    )

                    state.llm_called = llm_called

                    state.last_message_time = (
                        time.time()
                    )

                    if not (
                        state.name == "OPTIMIZED"
                        and answer_is_skip
                    ):
                        state.answer = str(
                            data["Answer"]
                        ).strip()
                    if image is not None and state.name == "NAIVE":
                        image = image_resize(image,600 ,450)  
                        state.image = image

                    # The frame is shipped even when skipped, so that the opt
                    # result messages stay the same weight class as the original
                    # and naive ones -- a 250-byte message would arrive sooner
                    # than a 96 KB frame purely because of transport, and the
                    # frame counters would stop being comparable. It is received
                    # and then deliberately not drawn.
                    if (
                        state.name == "OPTIMIZED"
                        and image is not None
                        and not answer_is_skip
                    ):
                        image = cv.copyMakeBorder(
                            image,
                            50, 50,    # top, bottom
                            50, 50,   # left, right
                            cv.BORDER_CONSTANT,
                            value=(25, 25, 25),
                        )

                        image = cv.copyMakeBorder(
                            image,
                            4, 4, 20, 20,
                            cv.BORDER_CONSTANT,
                            value=(0, 0, 0),  # Black in BGR
                        )
                        image = image_resize(image,600 ,500)

                        state.image = image

            except Exception as exc:
                print(
                    f"{state.name} consumer error: {exc}"
                )

    finally:
        consumer.close()


def image_resize(image, width, height):
    # Scale to fit inside width x height instead of filling it exactly.
    # camera-capture.py emits 640x360 (16:9) frames while the boxes below are
    # roughly 4:3, so resizing to the exact box stretched the video vertically.
    # fit_image() letterboxes the result into its card anyway, so fitting is
    # enough and keeps the three panels comparable.
    if image is None or image.size == 0:
        return None

    source_h, source_w = image.shape[:2]

    scale = min(
        width / source_w,
        height / source_h,
    )

    return cv.resize(
        image,
        (
            max(1, int(source_w * scale)),
            max(1, int(source_h * scale)),
        ),
        interpolation=cv.INTER_AREA,
    )
# ============================================================
# Snapshot
# ============================================================

def snapshot_original():
    with original_state.lock:
        return OriginalState(
            frame_id=original_state.frame_id,
            query=original_state.query,
            image=(
                original_state.image.copy()
                if original_state.image is not None
                else None
            ),
            last_message_time=(
                original_state.last_message_time
            ),
        )


def snapshot_pipeline(state):
    with state.lock:
        return PipelineState(
            name=state.name,
            topic=state.topic,

            frame_id=state.frame_id,
            answer=state.answer,
            query=state.query,

            latency_seconds=state.latency_seconds,
            llm_called=state.llm_called,

            image=(
                state.image.copy()
                if state.image is not None
                else None
            ),

            last_message_time=state.last_message_time,
        )


# ============================================================
# Drawing helpers
# ============================================================

def draw_text(
    image,
    text,
    x,
    y,
    scale=0.6,
    color=COLOR_TEXT,
    thickness=1,
):
    cv.putText(
        image,
        str(text),
        (int(x), int(y)),
        cv.FONT_HERSHEY_DUPLEX,
        scale,
        color,
        thickness,
        cv.LINE_AA,
    )


def rounded_rect(
    image,
    x1,
    y1,
    x2,
    y2,
    color,
    radius=16,
):
    radius = max(
        1,
        min(
            radius,
            (x2 - x1) // 2,
            (y2 - y1) // 2,
        ),
    )

    cv.rectangle(
        image,
        (x1 + radius, y1),
        (x2 - radius, y2),
        color,
        -1,
    )

    cv.rectangle(
        image,
        (x1, y1 + radius),
        (x2, y2 - radius),
        color,
        -1,
    )

    for center in (
        (x1 + radius, y1 + radius),
        (x2 - radius, y1 + radius),
        (x1 + radius, y2 - radius),
        (x2 - radius, y2 - radius),
    ):
        cv.circle(
            image,
            center,
            radius,
            color,
            -1,
        )


def draw_badge(
    image,
    text,
    x,
    y,
    background,
    scale=0.45,
):
    pad_x = 11
    pad_y = 7

    size, _ = cv.getTextSize(
        text,
        cv.FONT_HERSHEY_DUPLEX,
        scale,
        1,
    )

    width = size[0] + pad_x * 2
    height = size[1] + pad_y * 2

    rounded_rect(
        image,
        x,
        y,
        x + width,
        y + height,
        background,
        height // 2,
    )

    draw_text(
        image,
        text,
        x + pad_x,
        y + pad_y + size[1],
        scale,
        COLOR_TEXT,
        1,
    )

    return width


def fit_image(
    image,
    width,
    height,
):
    canvas = np.full(
        (height, width, 3),
        COLOR_BLACK,
        dtype=np.uint8,
    )

    if image is None or image.size == 0:
        text = "Waiting for video..."

        size, _ = cv.getTextSize(
            text,
            cv.FONT_HERSHEY_DUPLEX,
            0.65,
            1,
        )

        draw_text(
            canvas,
            text,
            (width - size[0]) // 2,
            height // 2,
            0.65,
            COLOR_MUTED,
        )

        return canvas

    source_h, source_w = image.shape[:2]

    scale = min(
        width / source_w,
        height / source_h,
    )

    target_w = max(
        1,
        int(source_w * scale),
    )

    target_h = max(
        1,
        int(source_h * scale),
    )

    interpolation = (
        cv.INTER_AREA
        if scale < 1
        else cv.INTER_CUBIC
    )

    resized = cv.resize(
        image,
        (target_w, target_h),
        interpolation=interpolation,
    )

    x = (width - target_w) // 2
    y = (height - target_h) // 2

    canvas[
        y:y + target_h,
        x:x + target_w,
    ] = resized

    return canvas


# ============================================================
# Header
# ============================================================

def draw_header(
    dashboard,
    original,
    width,
):
    header_height = 120

    cv.rectangle(
        dashboard,
        (0, 0),
        (width, header_height),
        COLOR_CARD,
        -1,
    )

    draw_text(
        dashboard,
        "SAMSARA",
        40,
        43,
        1.0,
        COLOR_OPT,
        2,
    )

    draw_text(
        dashboard,
        "Real-Time Vision Pipeline",
        40,
        81,
        0.68,
    )

    center_x = width // 2

    draw_text(
        dashboard,
        "ACTIVE QUERY",
        center_x - 150,
        37,
        0.42,
        COLOR_MUTED,
    )

    draw_text(
        dashboard,
        truncate(
            query_name(original.query),
            40,
        ),
        center_x - 150,
        76,
        0.78,
        COLOR_TEXT,
        2,
    )

    status, color = connection_status(
        original.last_message_time
    )

    draw_text(
        dashboard,
        "INPUT STREAM",
        width - 285,
        45,
        0.42,
        COLOR_MUTED,
    )

    draw_badge(
        dashboard,
        status,
        width - 150,
        68,
        color,
    )

    cv.line(
        dashboard,
        (0, header_height - 1),
        (width, header_height - 1),
        COLOR_BORDER,
        1,
    )


# ============================================================
# Metric
# ============================================================



def draw_metric(
    image,
    x,
    y,
    width,
    label,
    value,
    color=COLOR_TEXT,
):
    height = 66

    rounded_rect(
        image,
        x,
        y,
        x + width,
        y + height,
        COLOR_CARD_ALT,
        12,
    )

    draw_text(
        image,
        label.upper(),
        x + 12,
        y + 21,
        0.33,
        COLOR_MUTED,
    )

    draw_text(
        image,
        truncate(value, 18),
        x + 12,
        y + 49,
        0.50,
        color,
    )


# ============================================================
# Shared card shell
# ============================================================

def card_base(
    dashboard,
    title,
    subtitle,
    status_time,
    accent,
    x,
    y,
    width,
    height,
):
    rounded_rect(
        dashboard,
        x,
        y,
        x + width,
        y + height,
        COLOR_CARD,
        20,
    )

    cv.rectangle(
        dashboard,
        (x, y),
        (x + 7, y + height),
        accent,
        -1,
    )

    padding = 20

    draw_text(
        dashboard,
        title,
        x + padding,
        y + 34,
        0.75,
        accent,
        2,
    )

    draw_text(
        dashboard,
        subtitle,
        x + padding,
        y + 60,
        0.38,
        COLOR_MUTED,
    )

    status, status_color = connection_status(
        status_time
    )

    size, _ = cv.getTextSize(
        status,
        cv.FONT_HERSHEY_DUPLEX,
        0.45,
        1,
    )

    draw_badge(
        dashboard,
        status,
        x + width - size[0] - 44,
        y + 20,
        status_color,
    )

    return padding


# ============================================================
# Original card
# ============================================================

def draw_original_card(
    dashboard,
    original,
    x,
    y,
    width,
    height,
):
    padding = card_base(
        dashboard,
        "ORIGINAL",
        "Incoming camera stream",
        original.last_message_time,
        COLOR_ORIGINAL,
        x,
        y,
        width,
        height,
    )

    header_height = 82

    image_x = x + padding
    image_y = y + header_height

    image_width = width - padding * 2

    image_height = max(
        200,
        int(height * 0.55),
    )

    dashboard[
        image_y:image_y + image_height,
        image_x:image_x + image_width,
    ] = fit_image(
        original.image,
        image_width,
        image_height,
    )

    cv.rectangle(
        dashboard,
        (image_x, image_y),
        (
            image_x + image_width,
            image_y + image_height,
        ),
        COLOR_BORDER,
        1,
    )

    draw_badge(
        dashboard,
        f"FRAME {original.frame_id:06d}",
        image_x + 12,
        image_y + 12,
        COLOR_CARD_ALT,
    )

    details_y = (
        image_y
        + image_height
        + 26
    )

    draw_text(
        dashboard,
        "ACTIVE QUERY",
        x + padding,
        details_y,
        0.35,
        COLOR_MUTED,
    )

    draw_text(
        dashboard,
        truncate(
            query_name(original.query),
            34,
        ),
        x + padding,
        details_y + 38,
        0.62,
        COLOR_TEXT,
        2,
    )

    draw_text(
        dashboard,
        "SOURCE",
        x + padding,
        details_y + 88,
        0.35,
        COLOR_MUTED,
    )

    draw_text(
        dashboard,
        "Raw incoming video",
        x + padding,
        details_y + 122,
        0.53,
    )


# ============================================================
# Pipeline card
# ============================================================

def draw_pipeline_card(
    dashboard,
    state,
    original,
    x,
    y,
    width,
    height,
    accent,
):
    subtitle = (
        "Adaptive frame skipping"
        if state.name == "OPTIMIZED"
        else "LLM inference on every frame"
    )

    padding = card_base(
        dashboard,
        state.name,
        subtitle,
        state.last_message_time,
        accent,
        x,
        y,
        width,
        height,
    )

    header_height = 82

    image_x = x + padding
    image_y = y + header_height

    image_width = width - padding * 2

    image_height = max(
        200,
        int(height * 0.55),
    )

    video_panel = fit_image(
            state.image,
            image_width,
            image_height,
        )

    dashboard[
        image_y:image_y + image_height,
        image_x:image_x + image_width,
    ] = video_panel

    cv.rectangle(
        dashboard,
        (image_x, image_y),
        (
            image_x + image_width,
            image_y + image_height,
        ),
        COLOR_BORDER,
        1,
    )

    draw_badge(
        dashboard,
        f"FRAME {state.frame_id:06d}",
        image_x + 12,
        image_y + 12,
        COLOR_CARD_ALT,
    )

    llm_text = (
        "LLM CALLED"
        if state.llm_called
        else "LLM SKIPPED"
    )

    llm_color = (
        COLOR_LLM_CALL
        if state.llm_called
        else COLOR_SKIPPED
    )

    size, _ = cv.getTextSize(
        llm_text,
        cv.FONT_HERSHEY_DUPLEX,
        0.45,
        1,
    )

    draw_badge(
        dashboard,
        llm_text,
        (
            image_x
            + image_width
            - size[0]
            - 40
        ),
        image_y + 12,
        llm_color,
    )

    details_y = (
        image_y
        + image_height
        + 22
    )

    draw_text(
        dashboard,
        "RESULT",
        x + padding,
        details_y,
        0.35,
        COLOR_MUTED,
    )

    draw_text(
        dashboard,
        truncate(
            state.answer,
            42,
        ),
        x + padding,
        details_y + 36,
        0.62,
        COLOR_TEXT,
        2,
    )

    metrics_y = details_y + 58

    gap = 8

    metric_width = (
        width
        - padding * 2
        - gap * 2
    ) // 3

    lag = max(
        0,
        original.frame_id - state.frame_id,
    )

    lag_color = (
        COLOR_GOOD
        if lag < 60
        else COLOR_WARNING
        if lag < 300
        else COLOR_BAD
    )

    draw_metric(
        dashboard,
        x + padding,
        metrics_y,
        metric_width,
        "Frame lag",
        f"{lag} frames",
        lag_color,
    )

    draw_metric(
        dashboard,
        x + padding + metric_width + gap,
        metrics_y,
        metric_width,
        "Latency",
        latency_text(
            state.latency_seconds
        ),
    )

    draw_metric(
        dashboard,
        x + padding + (metric_width + gap) * 2,
        metrics_y,
        metric_width,
        "LLM",
        (
            "Called"
            if state.llm_called
            else "Skipped"
        ),
        llm_color,
    )

    draw_text(
        dashboard,
        (
            "Query: "
            + truncate(
                query_name(
                    state.query
                    or original.query
                ),
                34,
            )
        ),
        x + padding,
        metrics_y + 89,
        0.40,
        COLOR_MUTED,
    )


# ============================================================
# Dashboard
# ============================================================

def build_dashboard(
    width,
    height,
    vertical=False,
):
    original = snapshot_original()
    optimized = snapshot_pipeline(opt_state)
    naive = snapshot_pipeline(naive_state)

    outer = 22
    gap = 16
    top = 142
    bottom = 22

    if vertical:
        width = max(width, 850)
        height = max(height, 1800)

    else:
        width = max(width, 1200)
        height = max(height, 650)

    dashboard = np.full(
        (height, width, 3),
        COLOR_BACKGROUND,
        dtype=np.uint8,
    )

    draw_header(
        dashboard,
        original,
        width,
    )

    if vertical:
        card_width = (
            width
            - outer * 2
        )

        card_height = (
            height
            - top
            - bottom
            - gap * 2
        ) // 3

        positions = [
            top,
            top + card_height + gap,
            top + (card_height + gap) * 2,
        ]

        draw_original_card(
            dashboard,
            original,
            outer,
            positions[0],
            card_width,
            card_height,
        )

        draw_pipeline_card(
            dashboard,
            optimized,
            original,
            outer,
            positions[1],
            card_width,
            card_height,
            COLOR_OPT,
        )

        draw_pipeline_card(
            dashboard,
            naive,
            original,
            outer,
            positions[2],
            card_width,
            card_height,
            COLOR_NAIVE,
        )

    else:
        card_height = (
            height
            - top
            - bottom
        )

        card_width = (
            width
            - outer * 2
            - gap * 2
        ) // 3

        positions = [
            outer,
            outer + card_width + gap,
            outer + (card_width + gap) * 2,
        ]

        draw_original_card(
            dashboard,
            original,
            positions[0],
            top,
            card_width,
            card_height,
        )

        draw_pipeline_card(
            dashboard,
            optimized,
            original,
            positions[1],
            top,
            card_width,
            card_height,
            COLOR_OPT,
        )

        draw_pipeline_card(
            dashboard,
            naive,
            original,
            positions[2],
            top,
            card_width,
            card_height,
            COLOR_NAIVE,
        )

    return dashboard


# ============================================================
# Shutdown
# ============================================================

def stop_handler(
    _signal,
    _frame,
):
    shutdown_event.set()


signal.signal(
    signal.SIGINT,
    stop_handler,
)

signal.signal(
    signal.SIGTERM,
    stop_handler,
)


# ============================================================
# Main
# ============================================================

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--width",
        type=int,
        default=DEFAULT_WIDTH,
    )

    parser.add_argument(
        "--height",
        type=int,
        default=DEFAULT_HEIGHT,
    )

    parser.add_argument(
        "--vertical",
        action="store_true",
    )

    args = parser.parse_args()

    print(
        "Kafka:",
        kafka_client_config()[
            "bootstrap_servers"
        ],
    )

    print(
        "Layout:",
        "vertical"
        if args.vertical
        else "horizontal",
    )

    threads = [
        threading.Thread(
            target=consume_original,
            daemon=True,
        ),

        threading.Thread(
            target=consume_pipeline,
            args=(opt_state,),
            daemon=True,
        ),

        threading.Thread(
            target=consume_pipeline,
            args=(naive_state,),
            daemon=True,
        ),
    ]

    for thread in threads:
        thread.start()

    # Careful: WINDOW_KEEPRATIO and WINDOW_GUI_EXPANDED are both 0, so they are
    # what you get by default and dropping them from the flags does nothing.
    # FREERATIO (0x100) is what stops the Qt backend letterboxing the dashboard
    # and painting the leftover in the palette background (the white bands).
    # GUI_NORMAL (0x10) drops the Qt toolbar/status bar.
    cv.namedWindow(
        WINDOW_NAME,
        cv.WINDOW_NORMAL
        | cv.WINDOW_FREERATIO
        | cv.WINDOW_GUI_NORMAL,
    )

    if args.vertical:
        cv.resizeWindow(
            WINDOW_NAME,
            900,
            1200,
        )
    else:
        cv.resizeWindow(
            WINDOW_NAME,
            args.width,
            args.height,
        )

    try:
        while not shutdown_event.is_set():
            render_width = (
                900
                if args.vertical
                else args.width
            )

            render_height = (
                1800
                if args.vertical
                else args.height
            )

            try:
                (
                    _,
                    _,
                    window_width,
                    window_height,
                ) = cv.getWindowImageRect(
                    WINDOW_NAME
                )

                if (
                    window_width > 100
                    and window_height > 100
                ):
                    # Pass the real window size through; build_dashboard()
                    # applies its own minimum sizes. Forcing 1800 here made the
                    # rendered image taller than the window it was measured
                    # from, guaranteeing an aspect mismatch in vertical mode.
                    render_width = window_width
                    render_height = window_height

            except cv.error:
                pass

            dashboard = build_dashboard(
                render_width,
                render_height,
                args.vertical,
            )

            cv.imshow(
                WINDOW_NAME,
                dashboard,
            )

            key = cv.waitKey(16) & 0xFF

            if key in {
                ord("q"),
                ord("Q"),
                27,
            }:
                break

            try:
                if (
                    cv.getWindowProperty(
                        WINDOW_NAME,
                        cv.WND_PROP_VISIBLE,
                    )
                    < 1
                ):
                    break

            except cv.error:
                pass

    finally:
        shutdown_event.set()
        for thread in threads:
            thread.join(timeout=2)

        cv.destroyAllWindows()

if __name__ == "__main__":
    main()
