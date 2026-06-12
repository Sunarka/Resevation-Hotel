# payment_service.py
# Distributed Payment Service dengan Hirschberg–Sinclair Leader Election Algorithm
# Topologi: ring DUA ARAH — CW: payment-1 → payment-2 → payment-3 → payment-1
#                          CCW: payment-1 → payment-3 → payment-2 → payment-1
#
# RPC endpoint: POST /rpc  { "method": "...", "params": {...} }
#
# Hirschberg–Sinclair (HS) formal:
#   - Setiap kandidat aktif mengirim probe CW dan CCW pada setiap phase.
#   - Phase k: hop_count = 2^k  (phase 0 → 1 hop, phase 1 → 2 hop, dst.)
#   - Probe yang menempuh hop_count langkah tanpa dijatuhkan menghasilkan reply.
#   - Reply berjalan BALIK ke arah asal probe.
#   - Kandidat naik phase hanya setelah menerima reply CW *dan* reply CCW pada phase yang sama.
#   - Kandidat yang menerima probe-nya sendiri kembali (candidate_id == NODE_ID)
#     saat hop_count sudah habis = pemenang.
#   - Victory condition: 2^phase >= TOTAL_NODES  (tanpa hardcoded value).

import os
import time
import uuid
import threading
import logging
import json
from typing import Dict, Optional, Set, Tuple

import pika
import requests
from flask import Flask, request, jsonify

# ---------------------------------------------------------------------------
# Flask setup
# ---------------------------------------------------------------------------
app = Flask(__name__)
logging.getLogger("werkzeug").setLevel(logging.ERROR)

# ---------------------------------------------------------------------------
# Node identity (injected via Docker Compose environment variables)
# ---------------------------------------------------------------------------
NODE_NAME:   str = os.getenv("NODE_NAME",   "payment-1")
NODE_ID:     int = int(os.getenv("NODE_ID", "1"))
NEXT_NODE:   str = os.getenv("NEXT_NODE",   "payment-2")   # CW  neighbour
PREV_NODE:   str = os.getenv("PREV_NODE",   "payment-3")   # CCW neighbour
TOTAL_NODES: int = int(os.getenv("TOTAL_NODES", "3"))

SELF_URL: str = f"http://{NODE_NAME}:9000"
NEXT_URL: str = f"http://{NEXT_NODE}:9000"   # CW
PREV_URL: str = f"http://{PREV_NODE}:9000"   # CCW

RABBITMQ_HOST: str = os.getenv("RABBITMQ_HOST", "rabbitmq")


# ---------------------------------------------------------------------------
# Helper: structured log
# ---------------------------------------------------------------------------
def log(msg: str) -> None:
    print(f"[{NODE_NAME} id={NODE_ID}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# Idempotent payment store
# ---------------------------------------------------------------------------
PAYMENTS: Dict[str, dict] = {}   # order_id -> receipt

# ---------------------------------------------------------------------------
# Leader-election state (protected by state_lock)
# ---------------------------------------------------------------------------
state_lock = threading.Lock()

leader_id:  Optional[int] = None
leader_url: Optional[str] = None
is_leader:  bool           = False

# HS per-node candidate state
hs_phase:    int  = 0      # phase saat ini (naik lewat phase += 1)
hs_active:   bool = True   # True selama node masih kandidat aktif

# Reply tracker: phase -> set of directions ("CW", "CCW") yang sudah diterima
hs_replies: Dict[int, Set[str]] = {}

# Deduplication set untuk probe dan reply yang sudah diproses/diteruskan
# Token format: (message_type, candidate_id, phase, hop_count, direction)
# Untuk reply: hop_count tidak relevan → pakai -1
known_messages: Set[Tuple] = set()


# ---------------------------------------------------------------------------
# Low-level RPC helpers
# ---------------------------------------------------------------------------
def rpc_call(url: str, method: str, params: dict, timeout: float = 2.0) -> dict:
    """POST JSON-RPC dan kembalikan response dict."""
    r = requests.post(
        f"{url}/rpc",
        json={"method": method, "params": params},
        timeout=timeout,
    )
    r.raise_for_status()
    return r.json()


def forward_to(direction: str, method: str, params: dict) -> None:
    """
    Fire-and-forget ke neighbour sesuai direction.
    direction = "CW"  → NEXT_URL
    direction = "CCW" → PREV_URL
    """
    url = NEXT_URL if direction == "CW" else PREV_URL
    try:
        rpc_call(url, method, params, timeout=2.0)
    except Exception as exc:
        log(f"forward_to {direction} {method} failed: {exc}")


def opposite(direction: str) -> str:
    """Balikkan arah: CW ↔ CCW."""
    return "CCW" if direction == "CW" else "CW"


# ---------------------------------------------------------------------------
# Hirschberg–Sinclair — internal helpers
# ---------------------------------------------------------------------------

def _hop_count_for_phase(phase: int) -> int:
    """hop_count = 2^phase  (phase 0 → 1, phase 1 → 2, phase 2 → 4, …)"""
    return 2 ** phase


def _victory_condition(phase: int) -> bool:
    """
    Node boleh mendeklarasikan kemenangan jika probe-nya sudah mampu melewati
    seluruh ring (2^phase >= TOTAL_NODES).  Tidak ada hardcoded threshold.
    """
    return _hop_count_for_phase(phase) >= TOTAL_NODES


def _send_probe(candidate_id: int, phase: int, hop_count: int, direction: str) -> None:
    """Kirim hs_probe ke arah direction."""
    params = {
        "candidate_id": candidate_id,
        "phase":        phase,
        "hop_count":    hop_count,
        "direction":    direction,
        "origin":       candidate_id,
    }
    log(f"HS send probe cand={candidate_id} phase={phase} hop={hop_count} dir={direction}")
    forward_to(direction, "hs_probe", params)


def _send_reply(candidate_id: int, phase: int, direction: str) -> None:
    """
    Kirim hs_reply ke arah BERLAWANAN dari probe (reply kembali ke asal probe).
    direction di sini adalah arah reply (= opposite(arah probe)).
    """
    params = {
        "candidate_id": candidate_id,
        "phase":        phase,
        "direction":    direction,
        "origin":       candidate_id,
    }
    log(f"HS send reply cand={candidate_id} phase={phase} dir={direction}")
    forward_to(direction, "hs_reply", params)


def _start_phase(phase: int) -> None:
    """Kirim probe CW dan CCW untuk phase tertentu."""
    global hs_phase
    with state_lock:
        hs_phase = phase
    hop_count = _hop_count_for_phase(phase)
    log(f"HS start phase={phase} hop_count={hop_count}")
    _send_probe(NODE_ID, phase, hop_count, "CW")
    _send_probe(NODE_ID, phase, hop_count, "CCW")


def _record_reply(phase: int, direction: str) -> None:
    """
    Catat reply yang diterima.  Jika sudah ada reply CW+CCW untuk phase ini,
    putuskan naik phase atau deklarasikan kemenangan.
    """
    global hs_active

    with state_lock:
        active = hs_active
        current_phase = hs_phase

    if not active or phase != current_phase:
        return

    with state_lock:
        if phase not in hs_replies:
            hs_replies[phase] = set()
        hs_replies[phase].add(direction)
        both_received = {"CW", "CCW"}.issubset(hs_replies[phase])

    if both_received:
        log(f"HS got both replies for phase={phase}")
        if _victory_condition(phase):
            _declare_victory()
        else:
            _start_phase(phase + 1)


def _declare_victory() -> None:
    """Node ini memenangkan election — update state dan broadcast hs_leader."""
    global leader_id, leader_url, is_leader, hs_active

    with state_lock:
        leader_id  = NODE_ID
        leader_url = SELF_URL
        is_leader  = True
        hs_active  = False

    log(f"HS ELECTED LEADER id={NODE_ID} — broadcasting hs_leader")

    # Broadcast ke CW (akan mengelilingi ring satu putaran dan berhenti di origin)
    forward_to(
        "CW",
        "hs_leader",
        {
            "leader_id":  NODE_ID,
            "leader_url": SELF_URL,
            "origin":     NODE_ID,
        },
    )


# ---------------------------------------------------------------------------
# RPC handler: hs_probe
# ---------------------------------------------------------------------------
def handle_hs_probe(params: dict) -> dict:
    """
    Proses pesan hs_probe masuk.

    Aturan formal Hirschberg–Sinclair:
      candidate_id > NODE_ID  → teruskan (kurangi hop_count); jika hop habis → balas reply
      candidate_id == NODE_ID → probe kita kembali = menang phase (lewat _record_reply)
      candidate_id < NODE_ID  → drop (kita lebih kuat)
    """
    candidate_id = int(params["candidate_id"])
    phase        = int(params["phase"])
    hop_count    = int(params["hop_count"])
    direction    = str(params["direction"])   # "CW" atau "CCW"
    origin       = int(params["origin"])

    log(f"HS recv probe cand={candidate_id} phase={phase} hop={hop_count} dir={direction}")

    # Deduplication — token unik per probe yang diterima di node ini
    token = ("probe", candidate_id, phase, hop_count, direction)
    if token in known_messages:
        return {"result": "OK"}
    known_messages.add(token)

    if candidate_id > NODE_ID:
        # Kandidat lebih kuat — teruskan atau balas
        if hop_count > 1:
            forward_to(
                direction,
                "hs_probe",
                {
                    "candidate_id": candidate_id,
                    "phase":        phase,
                    "hop_count":    hop_count - 1,
                    "direction":    direction,
                    "origin":       origin,
                },
            )
        else:
            # hop_count == 1: probe telah menempuh 2^phase langkah → kirim reply balik
            reply_dir = opposite(direction)
            _send_reply(candidate_id, phase, reply_dir)

    elif candidate_id == NODE_ID:
        # Probe kita sendiri kembali → kita survive phase ini
        # Perlakukan seperti menerima reply untuk kedua arah sekaligus
        # (terjadi jika ring sangat kecil sehingga probe kembali ke asal)
        _record_reply(phase, direction)

    else:
        # candidate_id < NODE_ID → drop
        log(f"HS drop probe cand={candidate_id} (weaker, our id={NODE_ID})")

    return {"result": "OK"}


# ---------------------------------------------------------------------------
# RPC handler: hs_reply
# ---------------------------------------------------------------------------
def handle_hs_reply(params: dict) -> dict:
    """
    Proses pesan hs_reply masuk.

    Reply berjalan ke arah yang berlawanan dari probe aslinya,
    kembali menuju origin (candidate_id).

    Aturan:
      candidate_id == NODE_ID → ini reply untuk kita; catat dan pertimbangkan naik phase
      candidate_id != NODE_ID → teruskan ke arah yang sama
    """
    candidate_id = int(params["candidate_id"])
    phase        = int(params["phase"])
    direction    = str(params["direction"])   # arah reply berjalan
    origin       = int(params["origin"])

    log(f"HS recv reply cand={candidate_id} phase={phase} dir={direction}")

    if candidate_id == NODE_ID:
        # Reply untuk kita — catat arah ini
        # direction di sini adalah arah reply; untuk mengetahui arah probe asal
        # kita ambil opposite(direction), tapi yang penting adalah arah probe asal
        # yang mengirim reply ini, yaitu opposite(direction).
        # Kita track "arah probe asal" sebagai kunci di hs_replies.
        probe_dir = opposite(direction)
        _record_reply(phase, probe_dir)
    else:
        # Bukan reply kita — teruskan ke arah yang sama
        token = ("reply", candidate_id, phase, -1, direction)
        if token not in known_messages:
            known_messages.add(token)
            forward_to(direction, "hs_reply", params)

    return {"result": "OK"}


# ---------------------------------------------------------------------------
# RPC handler: hs_leader
# ---------------------------------------------------------------------------
def handle_hs_leader(params: dict) -> dict:
    """
    Broadcast dari pemenang.  Setiap node non-pemenang update state leader
    dan teruskan CW satu putaran penuh, berhenti di origin (mencegah infinite loop).
    """
    global leader_id, leader_url, is_leader, hs_active

    new_leader_id  = int(params["leader_id"])
    new_leader_url = str(params["leader_url"])
    origin         = int(params["origin"])

    with state_lock:
        leader_id  = new_leader_id
        leader_url = new_leader_url
        is_leader  = (NODE_ID == new_leader_id)
        hs_active  = False

    log(f"HS leader announced: leader_id={new_leader_id} i_am_leader={is_leader}")

    # Teruskan selama kita bukan origin — berhenti tepat satu putaran
    if NODE_ID != origin:
        forward_to("CW", "hs_leader", params)

    return {"result": "OK"}


# ---------------------------------------------------------------------------
# start_hs_election — dipanggil sekali saat startup
# ---------------------------------------------------------------------------
def start_hs_election() -> None:
    """
    Bootstrap Hirschberg–Sinclair election.
    Setiap node memulai sebagai kandidat aktif dan mengirim probe phase=0
    ke CW dan CCW (hop_count = 2^0 = 1).
    Jitter kecil berdasarkan NODE_ID memberi waktu ring terbentuk sebelum probe terbang.
    """
    global hs_phase, hs_active, known_messages, hs_replies

    # Tunggu node tetangga siap
    time.sleep(1.5 + 0.2 * NODE_ID)

    with state_lock:
        hs_phase    = 0
        hs_active   = True
        hs_replies  = {}
        known_messages = set()

    _start_phase(0)


# ---------------------------------------------------------------------------
# Flask RPC endpoint
# ---------------------------------------------------------------------------
@app.post("/rpc")
def rpc():
    body   = request.get_json(force=True, silent=True) or {}
    method = body.get("method")
    params = body.get("params") or {}

    # ------------------------------------------------------------------
    # Hirschberg–Sinclair messages
    # ------------------------------------------------------------------
    if method == "hs_probe":
        return jsonify(handle_hs_probe(params))

    if method == "hs_reply":
        return jsonify(handle_hs_reply(params))

    if method == "hs_leader":
        return jsonify(handle_hs_leader(params))

    # ------------------------------------------------------------------
    # Status query
    # ------------------------------------------------------------------
    if method == "who_is_leader":
        with state_lock:
            return jsonify({
                "result": {
                    "leader_id":   leader_id,
                    "leader_url":  leader_url,
                    "i_am_leader": is_leader,
                }
            })

    # ------------------------------------------------------------------
    # Payment processing — hanya leader yang boleh memproses
    # ------------------------------------------------------------------
    if method == "pay":
        order_id = str(params.get("order_id", ""))
        amount   = int(params.get("amount", 0))
        corr     = str(params.get("correlation_id", ""))

        with state_lock:
            local_is_leader = is_leader
            l_id            = leader_id
            l_url           = leader_url

        if not local_is_leader:
            return jsonify({
                "error": {
                    "code":       "NOT_LEADER",
                    "leader_id":  l_id,
                    "leader_url": l_url,
                }
            }), 409

        # Idempotency guard
        if order_id in PAYMENTS:
            return jsonify({"result": PAYMENTS[order_id]})

        time.sleep(0.12)  # simulasi latensi payment gateway

        receipt = {
            "order_id":       order_id,
            "amount":         amount,
            "charged_by":     NODE_NAME,
            "leader_id":      NODE_ID,
            "correlation_id": corr,
            "receipt_id":     str(uuid.uuid4())[:8],
            "charged_at":     time.time(),
        }
        PAYMENTS[order_id] = receipt
        log(f"pay processed order={order_id} receipt={receipt['receipt_id']}")
        return jsonify({"result": receipt})

    # ------------------------------------------------------------------
    # Unknown method
    # ------------------------------------------------------------------
    return jsonify({"error": {"code": "NO_SUCH_METHOD"}}), 400


# ---------------------------------------------------------------------------
# RabbitMQ consumer — async, hanya leader yang memproses
# ---------------------------------------------------------------------------
def consume_payments() -> None:
    """
    Consume messages dari 'payment_queue'.
    Hanya leader yang memproses; follower ACK dan skip.
    Reconnect otomatis jika koneksi putus.
    """
    while True:
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
            channel = connection.channel()
            channel.queue_declare(queue="payment_queue", durable=True)
            log("RabbitMQ consumer connected")

            def callback(ch, method_frame, properties, body):
                data     = json.loads(body)
                order_id = data["order_id"]
                amount   = data["amount"]

                with state_lock:
                    local_is_leader = is_leader

                # Hanya leader yang memproses; follower buang
                if not local_is_leader:
                    ch.basic_ack(delivery_tag=method_frame.delivery_tag)
                    return

                # Idempotency guard
                if order_id in PAYMENTS:
                    ch.basic_ack(delivery_tag=method_frame.delivery_tag)
                    return

                receipt = {
                    "order_id":   order_id,
                    "amount":     amount,
                    "charged_by": NODE_NAME,
                    "leader_id":  NODE_ID,
                    "receipt_id": str(uuid.uuid4())[:8],
                    "charged_at": time.time(),
                }
                PAYMENTS[order_id] = receipt
                log(f"RabbitMQ processed order={order_id}")
                ch.basic_ack(delivery_tag=method_frame.delivery_tag)

            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(
                queue="payment_queue",
                on_message_callback=callback,
                auto_ack=False,
            )
            channel.start_consuming()

        except Exception as exc:
            log(f"RabbitMQ reconnecting in 5 s: {exc}")
            time.sleep(5)


# ---------------------------------------------------------------------------
# publish_payment — utility untuk mengantrikan pembayaran via RabbitMQ
# ---------------------------------------------------------------------------
def publish_payment(order_id: str, amount: int) -> None:
    """
    Publish task pembayaran ke RabbitMQ payment_queue.
    Koneksi dibuka dan ditutup per panggilan (stateless utility).
    """
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    channel = connection.channel()
    channel.queue_declare(queue="payment_queue", durable=True)
    channel.basic_publish(
        exchange="",
        routing_key="payment_queue",
        body=json.dumps({"order_id": order_id, "amount": amount}),
        properties=pika.BasicProperties(delivery_mode=2),  # persistent
    )
    connection.close()
    log(f"publish_payment order={order_id} amount={amount}")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":

    # Mulai RabbitMQ consumer thread
    threading.Thread(target=consume_payments, daemon=True).start()

    # Mulai Hirschberg–Sinclair election thread
    threading.Thread(target=start_hs_election, daemon=True).start()

    log("starting payment service on :9000")

    app.run(host="0.0.0.0", port=9000, threaded=True)