import json
import os
import random
import time
import uuid

from confluent_kafka import Producer
from flask import Flask, Response, jsonify

# Всё, что может меняться, берём из переменных окружения
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
INSTANCE = os.getenv("INSTANCE_NAME", "user-service")
PORT = int(os.getenv("PORT", "8000"))

ITEMS = ["велосипед", "шлем", "насос", "фонарь", "звонок", "замок", "перчатки", "фляга"]

producer = Producer(
    {
        "bootstrap.servers": BOOTSTRAP,
        "client.id": INSTANCE,
        "acks": "all",
        # если Kafka недоступна, не висим 5 минут, а быстро сообщаем об ошибке
        "message.timeout.ms": 10000,
    }
)

app = Flask(__name__)

PAGE = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><title>user-service</title>
<style>
 body{font-family:sans-serif;max-width:720px;margin:40px auto;padding:0 12px}
 button{padding:14px 24px;font-size:16px;cursor:pointer}
 table{border-collapse:collapse;width:100%;margin-top:20px}
 td,th{border:1px solid #ccc;padding:6px 10px;text-align:left;font-size:14px}
 .err{color:#b00020}
</style></head><body>
<h1>user-service</h1>
<p>Топик: <b id="topic"></b></p>
<button onclick="createOrder()">Создать заказ</button>
<div id="msg"></div>
<table><thead><tr><th>Время</th><th>order_id</th><th>Товары</th><th>Партиция</th><th>Offset</th></tr></thead>
<tbody id="rows"></tbody></table>
<script>
document.getElementById('topic').textContent = %TOPIC%;
async function createOrder(){
  const msg = document.getElementById('msg');
  msg.className=''; msg.textContent='Отправляю...';
  try{
    const r = await fetch('/api/order', {method:'POST'});
    const d = await r.json();
    if(!r.ok){ msg.className='err'; msg.textContent='Ошибка: '+d.error; return; }
    msg.textContent='Отправлено';
    const tr = document.createElement('tr');
    [new Date().toLocaleTimeString(), d.order_id, d.items.join(', '), d.partition, d.offset]
      .forEach(v => { const td=document.createElement('td'); td.textContent=v; tr.appendChild(td); });
    document.getElementById('rows').prepend(tr);
  }catch(e){ msg.className='err'; msg.textContent='Ошибка: '+e; }
}
</script></body></html>"""


@app.route("/")
def index():
    return Response(PAGE.replace("%TOPIC%", json.dumps(TOPIC)), mimetype="text/html")


@app.route("/api/order", methods=["POST"])
def create_order():
    order_id = uuid.uuid4().hex[:8]
    order = {
        "order_id": order_id,
        "items": random.sample(ITEMS, k=random.randint(1, 3)),
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    result = {}

    def on_delivery(err, msg):
        # Kafka сообщает, в какую партицию и с каким offset легло сообщение
        if err is not None:
            result["error"] = str(err)
        else:
            result["partition"] = msg.partition()
            result["offset"] = msg.offset()

    # key = order_id: по ключу Kafka выбирает партицию
    producer.produce(TOPIC, key=order_id, value=json.dumps(order, ensure_ascii=False), callback=on_delivery)
    producer.flush(15)

    if "partition" not in result:
        return jsonify(error=result.get("error", "нет ответа от Kafka")), 502

    print(json.dumps({"event": "order_sent", **order, **result}, ensure_ascii=False), flush=True)
    return jsonify(order_id=order_id, items=order["items"], partition=result["partition"], offset=result["offset"])


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
