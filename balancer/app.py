import logging
import os
import threading
import time

import requests
from flask import Flask, Response, jsonify, request

PORT = int(os.environ.get("PORT", "8000"))
CHECK_INTERVAL = 5
METHODS = ["GET", "POST"]
HOP_HEADERS = {
    "connection",
    "content-length",
    "content-encoding",
    "transfer-encoding",
    "host",
}

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [balancer] %(message)s"
)
log = logging.getLogger("balancer")

app = Flask(__name__)
app.json.ensure_ascii = False
pool = []
pool_lock = threading.Lock()
request_number = 0


def check(instance):
    url = f"http://{instance['host']}:{instance['port']}/health"
    try:
        response = requests.get(url, timeout=1)
        return response.status_code == 200
    except requests.RequestException:
        return False


def state_name(instance):
    return "доступен" if instance["available"] else "недоступен"


def set_state(instance, available):
    with pool_lock:
        if instance in pool and instance["available"] != available:
            instance["available"] = available
            address = f"{instance['host']}:{instance['port']}"
            log.info("Экземпляр %s %s", address, state_name(instance))


def health_loop():
    while True:
        with pool_lock:
            instances = list(pool)
        for instance in instances:
            set_state(instance, check(instance))
        time.sleep(CHECK_INTERVAL)


def next_instance():
    global request_number
    with pool_lock:
        active = [instance for instance in pool if instance["available"]]
        if not active:
            return None
        instance = active[request_number % len(active)]
        request_number += 1
        return instance


@app.get("/instances")
def list_instances():
    with pool_lock:
        return jsonify([
            {
                "host": instance["host"],
                "port": instance["port"],
                "state": state_name(instance),
            }
            for instance in pool
        ])


@app.post("/instances")
def add_instance():
    data = request.get_json(silent=True) or {}
    host = data.get("host")
    port = data.get("port")
    if not host or not isinstance(port, int):
        error = "Нужно указать host (строка) и port (число)"
        return jsonify(error=error), 400
    with pool_lock:
        if any(i["host"] == host and i["port"] == port for i in pool):
            error = f"Экземпляр {host}:{port} уже есть в пуле"
            return jsonify(error=error), 409
        instance = {"host": host, "port": port, "available": False}
        pool.append(instance)
    set_state(instance, check(instance))
    return jsonify(host=host, port=port, state=state_name(instance)), 201


@app.delete("/instances/<host>:<int:port>")
def delete_instance(host, port):
    with pool_lock:
        for instance in pool:
            if instance["host"] == host and instance["port"] == port:
                pool.remove(instance)
                return jsonify(deleted=f"{host}:{port}")
    return jsonify(error=f"Экземпляр {host}:{port} не найден"), 404


@app.route("/", defaults={"path": ""}, methods=METHODS)
@app.route("/<path:path>", methods=METHODS)
def proxy(path):
    instance = next_instance()
    if instance is None:
        return jsonify(error="Нет доступных экземпляров"), 503
    address = f"{instance['host']}:{instance['port']}"
    request_headers = {
        k: v for k, v in request.headers if k.lower() not in HOP_HEADERS
    }
    try:
        response = requests.request(
            request.method,
            f"http://{address}/{path}",
            params=request.args,
            data=request.get_data(),
            headers=request_headers,
            timeout=5,
        )
    except requests.RequestException:
        return jsonify(error=f"Экземпляр {address} не ответил"), 502
    headers = [
        (k, v) for k, v in response.headers.items()
        if k.lower() not in HOP_HEADERS
    ]
    return Response(response.content, response.status_code, headers)


if __name__ == "__main__":
    for address in os.environ["INSTANCES"].split(","):
        host, port = address.strip().rsplit(":", 1)
        pool.append({"host": host, "port": int(port), "available": False})
    threading.Thread(target=health_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=PORT, debug=False)
