import os
import json
import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression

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
YPRED_QUEUE = os.getenv("YPRED_QUEUE", "y_pred")
DATA_PATH = os.getenv("DATA_PATH", "data/data.csv")

def train_model() -> tuple[LinearRegression, list[str]]:
    df = pd.read_csv(DATA_PATH)
    feature_cols = [c for c in df.columns if c != "y"]
    X = df[feature_cols].to_numpy(dtype=float)
    y = df["y"].to_numpy(dtype=float)
    model = LinearRegression()
    model.fit(X, y)
    return model, feature_cols

def main() -> None:
    model, feature_cols = train_model()
    print(f"[model] Trained LinearRegression on {len(feature_cols)} features.", flush=True)

    conn = connect_with_retry()
    ch = conn.channel()
    declare_queues(ch, [FEATURES_QUEUE, YPRED_QUEUE])

    def on_features(ch, method, properties, body: bytes):
        try:
            msg = json.loads(body.decode("utf-8"))
            msg_id = msg["id"]
            x = msg["body"]
            # Prediction
            x_arr = np.array(x, dtype=float).reshape(1, -1)
            y_pred = float(model.predict(x_arr)[0])

            out_msg = {"id": msg_id, "body": y_pred}
            publish_json(ch, YPRED_QUEUE, out_msg)
            print(f"[model] id={msg_id} y_pred={y_pred:.3f}", flush=True)
        except Exception as e:
            print(f"[model] ERROR processing message: {e}", flush=True)
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    ch.basic_qos(prefetch_count=50)
    ch.basic_consume(queue=FEATURES_QUEUE, on_message_callback=on_features, auto_ack=False)

    print("[model] Consuming features...", flush=True)
    ch.start_consuming()

if __name__ == "__main__":
    main()