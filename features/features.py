import os
import time
from datetime import datetime

import numpy as np
import pandas as pd

import json
import os
import time
import pika

def get_amqp_url() -> str:
    host = os.getenv("RABBITMQ_HOST", "rabbitmq")
    port = int(os.getenv("RABBITMQ_PORT", "5672"))
    user = os.getenv("RABBITMQ_USER", "user")
    password = os.getenv("RABBITMQ_PASSWORD", "password")
    vhost = os.getenv("RABBITMQ_VHOST", "/")
    return f"amqp://{user}:{password}@{host}:{port}{vhost}"

def connect_with_retry(max_sleep: int = 30) -> pika.BlockingConnection:
    url = get_amqp_url()
    params = pika.URLParameters(url)
    params.heartbeat = int(os.getenv("RABBITMQ_HEARTBEAT", "60"))
    params.blocked_connection_timeout = int(os.getenv("RABBITMQ_BLOCKED_TIMEOUT", "60"))

    delay = 1
    while True:
        try:
            return pika.BlockingConnection(params)
        except Exception as e:
            print(f"[amqp] Connection failed: {e}. Retry in {delay}s", flush=True)
            time.sleep(delay)
            delay = min(max_sleep, delay * 2)

def declare_queues(channel: pika.adapters.blocking_connection.BlockingChannel, queues: list[str]) -> None:
    for q in queues:
        channel.queue_declare(queue=q, durable=True)

def publish_json(channel, queue: str, message: dict) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=json.dumps(message).encode("utf-8"),
        properties=pika.BasicProperties(
            delivery_mode=2,  # persistent
            content_type="application/json",
        ),
    )

FEATURES_QUEUE = os.getenv("FEATURES_QUEUE", "X")
YTRUE_QUEUE = os.getenv("YTRUE_QUEUE", "y_true")
SLEEP_SECONDS = float(os.getenv("SLEEP_SECONDS", "10"))

DATA_PATH = os.getenv("DATA_PATH", "data/data.csv")

def main() -> None:
    df = pd.read_csv(DATA_PATH)
    feature_cols = [c for c in df.columns if c != "y"]
    if not feature_cols:
        raise RuntimeError("No feature columns found in dataset.")

    conn = connect_with_retry()
    ch = conn.channel()
    declare_queues(ch, [FEATURES_QUEUE, YTRUE_QUEUE])

    print(f"[features] Started. Dataset rows={len(df)}, sleep={SLEEP_SECONDS}s", flush=True)

    while True:
        idx = int(np.random.randint(0, len(df)))
        row = df.iloc[idx]
        x = [float(row[c]) for c in feature_cols]
        y_true = float(row["y"])

        message_id = datetime.timestamp(datetime.now())

        msg_features = {"id": message_id, "body": x}
        msg_y_true = {"id": message_id, "body": y_true}

        publish_json(ch, FEATURES_QUEUE, msg_features)
        publish_json(ch, YTRUE_QUEUE, msg_y_true)

        print(f"[features] sent id={message_id} y_true={y_true}", flush=True)
        time.sleep(SLEEP_SECONDS)

if __name__ == "__main__":
    main()