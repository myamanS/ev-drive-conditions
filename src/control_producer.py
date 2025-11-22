import os
import psycopg2
import psycopg2.extras
import argparse
import sys

# -------------------------------------------------------------------
#  DB Config (K8s veya lokal port-forward üzerinden)
# -------------------------------------------------------------------
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = os.getenv("PG_PORT", "15432") #5432
PG_DB   = os.getenv("PG_DB",   "evdb")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASS = os.getenv("PG_PASS", "changeme123")

PG_DSN = f"dbname={PG_DB} user={PG_USER} password={PG_PASS} host={PG_HOST} port={PG_PORT}"


# -------------------------------------------------------------------
#  Yardımcı fonksiyonlar
# -------------------------------------------------------------------
def ensure_control_table():
    """Control tablosu yoksa oluştur, varsa dokunma."""
    ddl = """
    CREATE TABLE IF NOT EXISTS vehicle_producer_control (
        id INTEGER PRIMARY KEY,
        status TEXT NOT NULL
    );
    """

    init_row = """
    INSERT INTO vehicle_producer_control (id, status)
    VALUES (1, 'stopped')
    ON CONFLICT (id) DO NOTHING;
    """

    with psycopg2.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(ddl)
            cur.execute(init_row)
        conn.commit()
    print("[control] Control tablosu garanti altına alındı.")


def set_status(new_status: str):
    """Producer durumunu 'running' / 'stopped' yap."""
    if new_status not in ("running", "stopped"):
        raise ValueError("status sadece 'running' veya 'stopped' olabilir.")

    with psycopg2.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO vehicle_producer_control (id, status)
                VALUES (1, %s)
                ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status;
                """,
                (new_status,),
            )
        conn.commit()
    print(f"[control] Status '{new_status}' olarak güncellendi.")


def get_status() -> str:
    """Mevcut status değerini döndür (running/stopped)."""
    with psycopg2.connect(PG_DSN) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("SELECT status FROM vehicle_producer_control WHERE id = 1;")
            row = cur.fetchone()
    if row is None:
        return "unknown"
    return row["status"]


# -------------------------------------------------------------------
#  CLI modları
# -------------------------------------------------------------------
def interactive_menu():
    """Eski menülü mod (isteğe bağlı, no-arg çağrılınca açılacak)."""
    ensure_control_table()

    print("EV Producer Kontrol Paneli")
    print("Komutlar: start, stop, status, exit")

    while True:
        cmd = input("> ").strip().lower()
        if cmd == "start":
            set_status("running")
        elif cmd == "stop":
            set_status("stopped")
        elif cmd == "status":
            status = get_status()
            print(f"[control] Mevcut status = {status}")
        elif cmd in ("exit", "quit"):
            print("[control] Çıkılıyor.")
            break
        else:
            print("Bilinmeyen komut. Geçerli komutlar: start, stop, status, exit")


def cli_main():
    """Argümanlı CLI: python control_producer.py start/stop/status"""

    parser = argparse.ArgumentParser(
        description="EV Producer kontrol aracı (start/stop/status)."
    )
    parser.add_argument(
        "command",
        nargs="?",
        help="start | stop | status (boş bırakırsan interaktif moda girer)"
    )
    args = parser.parse_args()

    # Argüman verilmemişse eski interaktif menüye düş
    if not args.command:
        interactive_menu()
        return

    cmd = args.command.lower()
    ensure_control_table()

    if cmd == "start":
        set_status("running")
    elif cmd == "stop":
        set_status("stopped")
    elif cmd == "status":
        status = get_status()
        print(f"[control] Mevcut status = {status}")
    else:
        print("Geçersiz komut. Kullanım: start | stop | status")
        sys.exit(1)


if __name__ == "__main__":
    cli_main()
