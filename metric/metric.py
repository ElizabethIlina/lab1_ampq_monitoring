import csv
import json
import os
import time
from pathlib import Path
from typing import Any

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
            delivery_mode=2,
            content_type="application/json",
        ),
    )

YTRUE_QUEUE = os.getenv("YTRUE_QUEUE", "y_true")
YPRED_QUEUE = os.getenv("YPRED_QUEUE", "y_pred")
LOG_PATH = Path(os.getenv("LOG_PATH", "logs/metric_log.csv"))

# buffer[id] = {"y_true": float|None, "y_pred": float|None, "ts": time.time()}
buffer: dict[str, dict[str, Any]] = {}

def ensure_log_header() -> None:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    if not LOG_PATH.exists() or LOG_PATH.stat().st_size == 0:
        with LOG_PATH.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["id", "y_true", "y_pred", "absolute_error"])
        print(f"[metric] Initialized log file at {LOG_PATH}", flush=True)

def write_row(msg_id: str, y_true: float, y_pred: float) -> None:
    abs_err = abs(y_true - y_pred)
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([msg_id, y_true, y_pred, abs_err])
        f.flush()
        os.fsync(f.fileno())
    print(f"[metric] id={msg_id} y_true={y_true} y_pred={y_pred} abs_err={abs_err}", flush=True)

def process_if_ready(msg_id: str) -> None:
    item = buffer.get(msg_id)
    if not item:
        return
    if item.get("y_true") is None or item.get("y_pred") is None:
        return
    write_row(msg_id, float(item["y_true"]), float(item["y_pred"]))
    del buffer[msg_id]

def cleanup_stale(ttl_seconds: int = 600) -> None:
    now = time.time()
    stale = [k for k, v in buffer.items() if (now - float(v.get("ts", now))) > ttl_seconds]
    for k in stale:
        del buffer[k]
    if stale:
        print(f"[metric] Cleaned {len(stale)} stale buffer entries", flush=True)

def main() -> None:
    ensure_log_header()

    conn = connect_with_retry()
    ch = conn.channel()
    declare_queues(ch, [YTRUE_QUEUE, YPRED_QUEUE])

    def on_y_true(ch, method, properties, body: bytes):
        try:
            msg = json.loads(body.decode("utf-8"))
            msg_id = str(msg["id"])
            y_true = float(msg["body"])
            item = buffer.setdefault(msg_id, {"y_true": None, "y_pred": None, "ts": time.time()})
            item["y_true"] = y_true
            item["ts"] = time.time()
            process_if_ready(msg_id)
        except Exception as e:
            print(f"[metric] ERROR y_true: {e}", flush=True)
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    def on_y_pred(ch, method, properties, body: bytes):
        try:
            msg = json.loads(body.decode("utf-8"))
            msg_id = str(msg["id"])
            y_pred = float(msg["body"])
            item = buffer.setdefault(msg_id, {"y_true": None, "y_pred": None, "ts": time.time()})
            item["y_pred"] = y_pred
            item["ts"] = time.time()
            process_if_ready(msg_id)
        except Exception as e:
            print(f"[metric] ERROR y_pred: {e}", flush=True)
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    ch.basic_qos(prefetch_count=200)
    ch.basic_consume(queue=YTRUE_QUEUE, on_message_callback=on_y_true, auto_ack=False)
    ch.basic_consume(queue=YPRED_QUEUE, on_message_callback=on_y_pred, auto_ack=False)

    print("[metric] Consuming y_true and y_pred...", flush=True)

    import threading
    def cleanup_loop():
        while True:
            time.sleep(30)
            cleanup_stale()
    threading.Thread(target=cleanup_loop, daemon=True).start()

    ch.start_consuming()

if __name__ == "__main__":
    main()