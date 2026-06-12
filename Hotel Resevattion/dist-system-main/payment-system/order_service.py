import os
import time
import uuid
import json
import pika
import requests

from flask import Flask, request, jsonify

app = Flask(__name__)

PAYMENT_NODES = [
    x.strip()
    for x in os.getenv(
        "PAYMENT_NODES",
        "http://payment-1:9000,http://payment-2:9000,http://payment-3:9000"
    ).split(",")
    if x.strip()
]

RABBITMQ_HOST = os.getenv(
    "RABBITMQ_HOST",
    "rabbitmq"
)

RESERVATIONS = {}
_rr = -1


def publish_payment(order_id, amount):

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBITMQ_HOST
        )
    )

    channel = connection.channel()

    channel.queue_declare(
        queue="payment_queue",
        durable=True
    )

    channel.basic_publish(
        exchange="",
        routing_key="payment_queue",
        body=json.dumps({
            "order_id": order_id,
            "amount": amount
        })
    )

    connection.close()


def rpc_call(base_url, method, params, timeout=1.5):

    payload = {
        "method": method,
        "params": params
    }

    r = requests.post(
        f"{base_url}/rpc",
        json=payload,
        timeout=timeout
    )

    if r.status_code in [200, 409]:
        return r.json()

    r.raise_for_status()


def pick_node():
    global _rr

    _rr = (_rr + 1) % len(PAYMENT_NODES)

    return PAYMENT_NODES[_rr]


def find_leader():

    best = None

    for n in PAYMENT_NODES:

        try:

            out = rpc_call(
                n,
                "who_is_leader",
                {},
                timeout=0.8
            ).get("result") or {}

            if not out.get("leader_id"):
                continue

            if (
                best is None
                or int(out["leader_id"]) > int(best["leader_id"])
            ):
                best = out

        except Exception:
            pass

    return best


@app.post("/orders")
def create_order():

    body = request.get_json(
        force=True,
        silent=True
    ) or {}

    amount = int(body.get("amount", 0))

    if amount <= 0:
        return jsonify({
            "error": "amount must be > 0"
        }), 400

    order_id = str(uuid.uuid4())[:8]

    RESERVATIONS[order_id] = {
        "reservation_id": order_id,
        "guest_name": body.get("guest_name", "Guest"),
        "room_type": body.get("room_type", "Standard"),
        "nights": body.get("nights", 1),
        "amount": amount,
        "status": "PENDING",
        "receipt": None
    }

    return jsonify(
        RESERVATIONS[order_id]
    ), 201


@app.get("/orders/<order_id>")
def get_order(order_id):

    reservation = RESERVATIONS.get(order_id)

    if not reservation:
        return jsonify({
            "error": "not found"
        }), 404

    return jsonify(reservation)


@app.post("/orders/<order_id>/pay")
def pay(order_id):

    reservation = RESERVATIONS.get(order_id)

    if not reservation:
        return jsonify({
            "error": "not found"
        }), 404

    if reservation["status"] == "PAID":
        return jsonify(reservation)

    corr_id = (
        request.headers.get("X-Correlation-Id")
        or str(uuid.uuid4())
    )

    t0 = time.time()

    chosen = pick_node()

    def try_pay(base_url):

        rpc_start = time.time()

        resp = rpc_call(
            base_url,
            "pay",
            {
                "order_id": order_id,
                "amount": reservation["amount"],
                "correlation_id": corr_id
            }
        )

        rpc_ms = int(
            (time.time() - rpc_start) * 1000
        )

        return resp, rpc_ms

    try:

        resp, rpc_ms = try_pay(chosen)

    except Exception as e:

        return jsonify({
            "error": "payment node unreachable",
            "detail": str(e),
            "chosen": chosen
        }), 503

    if resp.get(
        "error",
        {}
    ).get("code") == "NOT_LEADER":

        leader_url = resp["error"].get("leader_url")
        leader_id = resp["error"].get("leader_id")

        if not leader_url:

            leader = find_leader()

            if leader:
                leader_url = leader.get("leader_url")
                leader_id = leader.get("leader_id")

        if not leader_url:

            return jsonify({
                "error": "no leader known yet"
            }), 503

        resp2, rpc_ms2 = try_pay(
            leader_url
        )

        rpc_ms += rpc_ms2
        resp = resp2

        chosen = (
            f"{chosen} -> leader({leader_id})"
        )

    if "result" in resp:

        reservation["status"] = "PAID"
        reservation["receipt"] = resp["result"]

        publish_payment(
            order_id,
            reservation["amount"]
        )

    else:

        reservation["status"] = "FAILED"

    total_ms = int(
        (time.time() - t0) * 1000
    )

    return jsonify({
        "reservation": reservation,
        "metrics": {
            "chosen_path": chosen,
            "rpc_total_ms": rpc_ms,
            "end_to_end_ms": total_ms,
            "correlation_id": corr_id
        }
    })


if __name__ == "__main__":

    app.run(
        host="0.0.0.0",
        port=8000,
        threaded=True
    )