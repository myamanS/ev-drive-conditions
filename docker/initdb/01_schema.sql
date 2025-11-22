-- vehicle_telemetry_raw: producer'ın yazdığı ham telemetri tablosu
CREATE TABLE IF NOT EXISTS vehicle_telemetry_raw (
    id BIGSERIAL PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    vin TEXT NOT NULL,
    ambient_temp_c DOUBLE PRECISION,
    rain_intensity DOUBLE PRECISION,
    ambient_light_lux DOUBLE PRECISION,
    energy_kw DOUBLE PRECISION,
    brake_pedal_pos DOUBLE PRECISION,
    wheel_speed_fl_kmh DOUBLE PRECISION,
    wheel_speed_fr_kmh DOUBLE PRECISION,
    wheel_speed_rl_kmh DOUBLE PRECISION,
    wheel_speed_rr_kmh DOUBLE PRECISION,
    driver_torque_request_nm DOUBLE PRECISION,
    actual_torque_nm DOUBLE PRECISION,
    motor_rpm DOUBLE PRECISION,
    accelerator_pedal_pos DOUBLE PRECISION,
    steering_angle_deg DOUBLE PRECISION,
    scenario_label_tr TEXT
);



CREATE TABLE IF NOT EXISTS vehicle_telemetry_feat (
    id BIGSERIAL PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    vin TEXT NOT NULL,

    ambient_temp_c DOUBLE PRECISION,
    rain_intensity DOUBLE PRECISION,
    ambient_light_lux DOUBLE PRECISION,
    energy_kw DOUBLE PRECISION,
    brake_pedal_pos DOUBLE PRECISION,
    motor_rpm DOUBLE PRECISION,
    accelerator_pedal_pos DOUBLE PRECISION,
    steering_angle_deg DOUBLE PRECISION,
    driver_torque_request_nm DOUBLE PRECISION,
    actual_torque_nm DOUBLE PRECISION,

    speed_kmh DOUBLE PRECISION,
    accel_ms2 DOUBLE PRECISION,
    torque_ratio DOUBLE PRECISION,

    light_bucket TEXT,
    rain_bucket TEXT,
    curve_class_est TEXT,
    tod_bucket TEXT,
    scenario_text_est TEXT,
    scenario_label_tr TEXT
);



CREATE TABLE IF NOT EXISTS vehicle_pipeline_state (
    id INTEGER PRIMARY KEY,
    last_processed_ts TIMESTAMP NOT NULL
);

INSERT INTO vehicle_pipeline_state (id, last_processed_ts)
VALUES (1, '2000-01-01 00:00:00')
ON CONFLICT (id) DO NOTHING;



-- Producer'ı kontrol etmek için tablo
CREATE TABLE IF NOT EXISTS vehicle_producer_control (
    id     INTEGER PRIMARY KEY,
    status TEXT NOT NULL          -- 'running' veya 'stopped'
);

-- Varsayılan: producer çalışır durumda başlasın
INSERT INTO vehicle_producer_control (id, status)
VALUES (1, 'running')
ON CONFLICT (id) DO NOTHING;
