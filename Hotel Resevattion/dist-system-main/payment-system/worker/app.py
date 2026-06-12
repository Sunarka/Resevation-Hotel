from flask import Flask
import mysql.connector
import os
import random
import time

app = Flask(__name__)

WORKER = os.getenv("WORKER_NAME", "Worker")


@app.route("/reserveRoom")
def reserve_room():

    conn = mysql.connector.connect(
    host="host.docker.internal",
    user="root",
    password="",
    database="hotel_db"
)
    cursor = conn.cursor()

    guest = f"Guest_{random.randint(1,999)}"

    cursor.execute("""
        INSERT INTO reservations
        (guest_name, room_type, check_in_date, check_out_date)
        VALUES
        (%s,%s,'2026-06-12','2026-06-14')
    """, (guest, "Deluxe"))

    conn.commit()

    cursor.close()
    conn.close()

    return f"{WORKER} reserved room for {guest}"


@app.route("/hotelReport")
def hotel_report():

    conn = mysql.connector.connect(
        host="mysql",
        user="hotel",
        password="hotel123",
        database="hotel_db"
    )

    cursor = conn.cursor()

    cursor.execute(
        "SELECT COUNT(*) FROM reservations"
    )

    total = cursor.fetchone()[0]

    cursor.close()
    conn.close()

    return f"{WORKER} report: {total} reservations"


app.run(
    host="0.0.0.0",
    port=7000
)