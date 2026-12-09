import json
import os
import threading
import time
from collections import deque

from confluent_kafka import Consumer, KafkaError
from flask import Flask, Response, jsonify

# Всё, что может меняться, берём из переменных окружения
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
GROUP = os.getenv("KAFKA_GROUP_ID", "pickers")
INSTANCE = os.getenv("INSTANCE_NAME", "picker-1")
PICK_SECONDS = float(os.getenv("PICK_SECONDS", "2"))          # сколько «собираем» заказ
OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "earliest")     # с чего начинать, если у группы нет offset'а
PORT = int(os.getenv("PORT", "8001"))

lock = threading.Lock()
processed = deque(maxlen=100)
state = {"assigned": [], "status": "запускается"}


def on_assign(consumer, partitions):
    with lock:
        state["assigned"] = sorted(p.partition for p in partitions)
        state["status"] = "работает"
    print(json.dumps({"event": "assigned", "instance": INSTANCE, "partitions": state["assigned"]}), flush=True)


def on_revoke(consumer, partitions):
    with lock:
        state["assigned"] = []
        state["status"] = "ребалансировка"
    print(json.dumps({"event": "revoked", "instance": INSTANCE}), flush=True)


def consume_loop():
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP,
            "client.id": INSTANCE,
            "auto.offset.reset": OFFSET_RESET,
            # offset фиксируем сами, только после того как заказ «собран»
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC], on_assign=on_assign, on_revoke=on_revoke)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                with lock:
                    state["status"] = f"ошибка: {msg.error()}"
                print(json.dumps({"event": "error", "error": str(msg.error())}), flush=True)
            continue

        try:
            order = json.loads(msg.value())
        except Exception:
            order = {"order_id": None, "items": []}

        time.sleep(PICK_SECONDS)  # «собираем» заказ

        record = {
            "time": time.strftime("%H:%M:%S"),
            "order_id": order.get("order_id"),
            "items": order.get("items", []),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "instance": INSTANCE,
        }
        with lock:
            processed.appendleft(record)
        print(json.dumps({"event": "order_picked", **record}, ensure_ascii=False), flush=True)

        consumer.commit(message=msg, asynchronous=False)


app = Flask(__name__)

PAGE = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><title>picker-service</title>
<style>
 body{font-family:sans-serif;max-width:760px;margin:40px auto;padding:0 12px}
 table{border-collapse:collapse;width:100%;margin-top:20px}
 td,th{border:1px solid #ccc;padding:6px 10px;text-align:left;font-size:14px}
</style></head><body>
<h1>picker-service</h1>
<p>Экземпляр: <b id="inst"></b> · группа: <b id="group"></b> · топик: <b id="topic"></b></p>
<p>Статус: <b id="status"></b> · партиции экземпляра: <b id="assigned"></b></p>
<table><thead><tr><th>Время</th><th>order_id</th><th>Товары</th><th>Партиция</th><th>Offset</th><th>Экземпляр</th></tr></thead>
<tbody id="rows"></tbody></table>
<script>
async function refresh(){
  try{
    const d = await (await fetch('/api/state')).json();
    document.getElementById('inst').textContent = d.instance;
    document.getElementById('group').textContent = d.group;
    document.getElementById('topic').textContent = d.topic;
    document.getElementById('status').textContent = d.status;
    document.getElementById('assigned').textContent = d.assigned.length ? d.assigned.join(', ') : '—';
    const body = document.getElementById('rows');
    body.replaceChildren();
    d.processed.forEach(r => {
      const tr = document.createElement('tr');
      [r.time, r.order_id, r.items.join(', '), r.partition, r.offset, r.instance].forEach(v => {
        const td = document.createElement('td'); td.textContent = v; tr.appendChild(td);
      });
      body.appendChild(tr);
    });
  }catch(e){}
}
refresh(); setInterval(refresh, 1000);
</script></body></html>"""


@app.route("/")
def index():
    return Response(PAGE, mimetype="text/html")


@app.route("/api/state")
def api_state():
    with lock:
        return jsonify(
            instance=INSTANCE,
            group=GROUP,
            topic=TOPIC,
            status=state["status"],
            assigned=state["assigned"],
            processed=list(processed),
        )


if __name__ == "__main__":
    threading.Thread(target=consume_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=PORT, threaded=True)
