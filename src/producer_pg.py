# src/producer_pg.py
import time
from datetime import datetime, timedelta

import psycopg2
import psycopg2.extras

import os


from generate_evdata import generate_ev_chunk_v2  # senin fonksiyonun


def wait_for_db(max_tries=30, delay=2.0):
    """Postgres hazır olana kadar tekrar tekrar bağlanmayı dene."""
    for attempt in range(1, max_tries + 1):
        try:
            print(f"[producer] DB bağlantısı deneniyor (attempt {attempt}/{max_tries})...")
            with psycopg2.connect(PG_DSN) as conn:
                print("[producer] DB hazır, devam ediyorum.")
                return
        except psycopg2.OperationalError as e:
            print(f"[producer] DB hazır değil: {e}")
            time.sleep(delay)
    raise RuntimeError("[producer] DB belirlenen sürede hazır olmadı.")



CONTROL_TABLE = "vehicle_producer_control"
POLL_INTERVAL = int(os.getenv("PRODUCER_POLL_INTERVAL", "5"))   # saniye




PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB   = os.getenv("PG_DB",   "evdb")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASS = os.getenv("PG_PASS", "changeme123")

PG_DSN = f"dbname={PG_DB} user={PG_USER} password={PG_PASS} host={PG_HOST} port={PG_PORT}"


def get_producer_status():
    """
    Kontrol tablosundan status oku.
    Beklenen değerler: 'running' veya 'stopped'
    """
    with psycopg2.connect(PG_DSN) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(f"SELECT status FROM {CONTROL_TABLE} WHERE id = 1;")
            row = cur.fetchone()
            if row is None:
                # Her ihtimale karşı, tablo bozuksa default running kabul edelim
                return "running"
            return row["status"]





def insert_chunk(df):
    """Pandas DataFrame'i vehicle_telemetry_raw tablosuna yazar."""
    rows = [
        (
            row["timestamp"],
            row["vin"],
            row["ambient_temp_c"],
            row["rain_intensity"],
            row["ambient_light_lux"],
            row["energy_kw"],
            row["brake_pedal_pos"],
            row["wheel_speed_fl_kmh"],
            row["wheel_speed_fr_kmh"],
            row["wheel_speed_rl_kmh"],
            row["wheel_speed_rr_kmh"],
            row["driver_torque_request_nm"],
            row["actual_torque_nm"],
            row["motor_rpm"],
            row["accelerator_pedal_pos"],
            row["steering_angle_deg"],
            row["scenario_label_tr"],   # tablo şeman bu şekildeyse
        )
        for _, row in df.iterrows()
    ]

    sql = """
        INSERT INTO vehicle_telemetry_raw (
            event_ts,
            vin,
            ambient_temp_c,
            rain_intensity,
            ambient_light_lux,
            energy_kw,
            brake_pedal_pos,
            wheel_speed_fl_kmh,
            wheel_speed_fr_kmh,
            wheel_speed_rl_kmh,
            wheel_speed_rr_kmh,
            driver_torque_request_nm,
            actual_torque_nm,
            motor_rpm,
            accelerator_pedal_pos,
            steering_angle_deg,
            scenario_label_tr
        )
        VALUES %s
    """

    with psycopg2.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, sql, rows)
        conn.commit()


def main():
    # Sürekli akış için başlangıç zamanı
    
    wait_for_db()
    
    current_start = datetime.now()

    while True:
        # Örn: her döngüde 10 saniyelik, 10 Hz veri üret (100 satır)

        status = get_producer_status()

        if status == "stopped":
            print("[producer] Kontrol tablosu 'stopped' durumunda. Producer beklemede.")
            continue

        elif status != "running":
            # İleride 'paused' gibi modlar eklemek istersen diye
            print(f"[producer] Beklenmeyen status='{status}'. Şimdilik beklemedeyim.")
            time.sleep(POLL_INTERVAL)
            continue



        df_chunk = generate_ev_chunk_v2(
            current_start,
            seconds=10,
            hz=10,
            vin="VIN_LIVE_001"
        )

        # Son timestamp'i sonraki chunk için yeni start yapalım
        last_ts = df_chunk["timestamp"].max()
        current_start = last_ts + timedelta(seconds=0.1)

        # PostgreSQL'e yaz
        insert_chunk(df_chunk)

        print(f"{len(df_chunk)} satır eklendi. Son zaman: {last_ts}")

        # Gerçekçi olsun diye biraz bekleyelim (ör. 5 saniye)
        time.sleep(5)


if __name__ == "__main__":
    main()
