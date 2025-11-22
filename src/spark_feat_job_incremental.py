from pyspark.sql import SparkSession, functions as F, Window as W
import sys
import os
import psycopg2
import time

# ------------------------
#  Config
# ------------------------

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB   = os.getenv("PG_DB",   "evdb")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASS = os.getenv("PG_PASS", "changeme123")

PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_DSN = f"dbname={PG_DB} user={PG_USER} password={PG_PASS} host={PG_HOST} port={PG_PORT}"

RAW_TABLE   = "vehicle_telemetry_raw"
FEAT_TABLE  = "vehicle_telemetry_feat"
STATE_TABLE = "vehicle_pipeline_state"

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "5"))  # saniye

def get_producer_status():
    with psycopg2.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM vehicle_producer_control WHERE id = 1;")
            row = cur.fetchone()
            if row is None:
                return "running"  # failsafe
            return row[0]






def wait_for_db(max_tries=30, delay=2.0):
    """Spark başlamadan önce Postgres hazır mı diye kontrol et."""
    for attempt in range(1, max_tries + 1):
        try:
            print(f"[spark] DB bağlantısı deneniyor ({attempt}/{max_tries})...")
            with psycopg2.connect(PG_DSN) as conn:
                print("[spark] DB hazır, Spark job başlatılıyor.")
                return
        except psycopg2.OperationalError as e:
            print(f"[spark] DB hazır değil: {e}")
            time.sleep(delay)
    raise RuntimeError("[spark] DB belirlenen sürede hazır olmadı.")


# ------------------------
#  Spark Session
# ------------------------


spark = (
    SparkSession.builder
    .appName("ev-telemetry-features-incremental")
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
    .getOrCreate()
)


# ------------------------
#  Incremental döngü: tek cycle
# ------------------------

def run_one_cycle():
    # 1) State tablosundan last_processed_ts oku
    state_df = (
        spark.read.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", STATE_TABLE)
        .option("user", PG_USER)
        .option("password", PG_PASS)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    row = state_df.select("last_processed_ts").collect()[0]
    last_processed_ts = row["last_processed_ts"]
    print(f"[spark] En son işlenen zaman: {last_processed_ts}")

    # 2) RAW tablodan sadece yeni satırları oku
    raw_all = (
        spark.read.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", RAW_TABLE)
        .option("user", PG_USER)
        .option("password", PG_PASS)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    raw_new = raw_all.filter(F.col("event_ts") > F.lit(last_processed_ts))

    if raw_new.rdd.isEmpty():
        print("[spark] Yeni satır yok, bu cycle'da işlem yok.")
        return

    new_count = raw_new.count()
    print(f"[spark] Yeni satır sayısı: {new_count}")

    # 3) Feature engineering (sadece yeni satırlar için)
    df = raw_new.withColumn("event_ts", F.col("event_ts").cast("timestamp"))

    # 3.1 hız (km/h)
    df = df.withColumn(
        "speed_kmh",
        (
            F.col("wheel_speed_fl_kmh")
            + F.col("wheel_speed_fr_kmh")
            + F.col("wheel_speed_rl_kmh")
            + F.col("wheel_speed_rr_kmh")
        ) / 4.0,
    )

    # 3.2 pencere ve ivme
    w = W.partitionBy("vin").orderBy("event_ts")

    df = (
        df
        .withColumn("prev_ts", F.lag("event_ts").over(w))
        .withColumn("prev_speed_kmh", F.lag("speed_kmh").over(w))
        .withColumn(
            "dt_s",
            F.when(
                F.col("prev_ts").isNotNull(),
                F.col("event_ts").cast("long") - F.col("prev_ts").cast("long"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "accel_ms2",
            F.when(
                F.col("dt_s") > 0,
                ((F.col("speed_kmh") - F.col("prev_speed_kmh")) * 1000 / 3600)
                / F.col("dt_s"),
            ).otherwise(F.lit(0.0)),
        )
    )

    # 3.3 tork oranı
    df = df.withColumn(
        "torque_ratio",
        F.col("actual_torque_nm")
        / F.when(
            F.col("driver_torque_request_nm") > 1e-6,
            F.col("driver_torque_request_nm"),
        ).otherwise(F.lit(1e-6)),
    )

    # 3.4 ışık ve yağmur bucket'ları
    df = (
        df
        .withColumn(
            "light_bucket",
            F.when(F.col("ambient_light_lux") > 1200, F.lit("iyi_isik"))
            .when(F.col("ambient_light_lux") > 150, F.lit("sokak_isigi"))
            .otherwise(F.lit("dusuk_isik")),
        )
        .withColumn(
            "rain_bucket",
            F.when(F.col("rain_intensity") > 0.6, F.lit("yogun_yagmur"))
            .when(F.col("rain_intensity") > 0.2, F.lit("yagmurlu"))
            .otherwise(F.lit("kuru")),
        )
    )

    # 3.5 viraj sınıfı
    df = (
        df
        .withColumn("prev_steer", F.lag("steering_angle_deg").over(w))
        .withColumn(
            "steer_rate_dps",
            F.when(
                F.col("dt_s") > 0,
                (F.col("steering_angle_deg") - F.col("prev_steer")) / F.col("dt_s"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "curve_class_est",
            F.when(F.abs(F.col("steer_rate_dps")) > 6.0, F.lit("keskin_viraj"))
            .when(F.abs(F.col("steer_rate_dps")) > 1.5, F.lit("virajli"))
            .otherwise(F.lit("duz_gidis")),
        )
    )

    # 3.6 günün saati bucket'ı
    df = (
        df
        .withColumn("hour", F.hour("event_ts"))
        .withColumn(
            "tod_bucket",
            F.when((F.col("hour") >= 6) & (F.col("hour") < 18), F.lit("gunduz"))
            .when((F.col("hour") >= 18) & (F.col("hour") < 21), F.lit("aksam"))
            .otherwise(F.lit("gece")),
        )
    )

    # 3.7 tahmini senaryo metni
    df = df.withColumn(
        "scenario_text_est",
        F.concat_ws(
            "_",
            "tod_bucket",
            "light_bucket",
            "rain_bucket",
            "curve_class_est",
        ),
    )

    # 4) Output kolonları
    out_cols = [
        "event_ts",
        "vin",
        "ambient_temp_c",
        "rain_intensity",
        "ambient_light_lux",
        "energy_kw",
        "brake_pedal_pos",
        "motor_rpm",
        "accelerator_pedal_pos",
        "steering_angle_deg",
        "driver_torque_request_nm",
        "actual_torque_nm",
        "speed_kmh",
        "accel_ms2",
        "torque_ratio",
        "light_bucket",
        "rain_bucket",
        "curve_class_est",
        "tod_bucket",
        "scenario_text_est",
        "scenario_label_tr",
    ]

    # 5) FEAT tablosuna append et
    (
        df.select(*out_cols)
        .write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", FEAT_TABLE)
        .option("user", PG_USER)
        .option("password", PG_PASS)
        .option("driver", "org.postgresql.Driver")
        .mode("append")   # incremental -> append
        .save()
    )

    # 6) State tablosunu güncelle (yeni max event_ts ile)
    new_max_ts = raw_new.agg(F.max("event_ts").alias("max_ts")).collect()[0]["max_ts"]
    print(f"[spark] Yeni max event_ts: {new_max_ts}")

    new_state_df = spark.createDataFrame(
        [(new_max_ts,)],
        ["last_processed_ts"]
    )

    (
        new_state_df.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", STATE_TABLE)
        .option("user", PG_USER)
        .option("password", PG_PASS)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")   # tek satırlık state tablosunu yeniliyoruz
        .save()
    )

    print("[spark] Cycle başarıyla tamamlandı.")


# ------------------------
#  Sonsuz döngü
# ------------------------

if __name__ == "__main__":
    print("[spark] Incremental pipeline başlatılıyor")
    wait_for_db()

    while True:
        status = get_producer_status()

        if status == "running":
            # Producer aktif → yeni veri gelebilir → bir cycle çalıştır
            try:
                run_one_cycle()
            except Exception as e:
                print(f"[spark] Döngü içinde hata yakalandı: {e}", file=sys.stderr)
        else:
            # Producer durdu → yeni veri gelmiyor
            # Yine de güvenlik için bir kez daha run_one_cycle çağırabilirsin;
            # ama run_one_cycle yeni veri yoksa zaten hiçbir şey yapmadan dönecek.
            print(f"[spark] Producer status='{status}', şimdilik sadece bekliyorum.")

        time.sleep(POLL_INTERVAL)

