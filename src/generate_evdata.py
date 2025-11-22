# Re-run the generator to create EV synthetic v2 with curve and road surface.
import numpy as np
import pandas as pd
from datetime import datetime, timedelta
import math, random
import os

random.seed(7)
np.random.seed(7)

def generate_ev_chunk_v2(start_time, seconds, hz, vin="VIN200001"):
    n = seconds * hz
    dt = 1.0 / hz
    ts = [start_time + timedelta(seconds=i*dt) for i in range(n)]
    
    base_temp = np.random.normal(18, 7)
    base_rain = np.clip(np.random.beta(2, 6), 0, 1)
    base_light = np.random.lognormal(mean=7.8, sigma=0.6)
    base_grade = np.random.normal(0.0, 3.0)
    
    surface_types = ["asfalt_kaliteli", "asfalt_yipranmis", "kasisli_koprutas", "gravel"]
    surface_probs = [0.45, 0.30, 0.15, 0.10]
    surface = np.random.choice(surface_types, p=surface_probs)
    
    surf_roll = {
        "asfalt_kaliteli": 1.00,
        "asfalt_yipranmis": 1.08,
        "kasisli_koprutas": 1.15,
        "gravel": 1.22,
    }[surface]
    surf_vibration = {
        "asfalt_kaliteli": 0.8,
        "asfalt_yipranmis": 1.1,
        "kasisli_koprutas": 1.6,
        "gravel": 1.8,
    }[surface]
    
    accel_pedal = np.clip(np.random.beta(2,5, n), 0, 1)
    brake_pedal = np.clip((np.random.rand(n) < 0.035).astype(float) * np.random.beta(2,5, n), 0, 1)
    
    steering = np.zeros(n)
    drift = np.random.normal(0, 0.03, n)
    for i in range(1, n):
        steering[i] = np.clip(steering[i-1] + drift[i] + np.sin(i/40)*0.03, -540, 540)
    steer_rate = np.gradient(steering, dt)
    
    speed = np.zeros(n)
    for i in range(1, n):
        slip = 1.0 - 0.15*base_rain
        roll_loss = (surf_roll - 1.0) * 35
        target = 145*accel_pedal[i]*slip - 28*brake_pedal[i] - 0.7*max(base_grade,0) - roll_loss
        speed[i] = max(0, speed[i-1] + 0.28*(target - speed[i-1]) + np.random.normal(0, 0.35*surf_vibration))
    rpm = speed * (85 + np.random.normal(0, 2, n))
    
    driver_trq_request = np.clip(400*accel_pedal - 150*brake_pedal + 18*np.sin(np.linspace(0, 9, n)), 0, 450)
    actual_trq = np.clip(driver_trq_request * (0.9 - 0.00015*rpm) - 5*base_grade - 20*base_rain - 8*(surf_roll-1)*100 + np.random.normal(0, 6*surf_vibration, n), 0, 500)
    kw = np.clip((actual_trq * (rpm*math.pi/30) / 1000) / 9.55 + 2.8*surf_roll + 0.02*speed + 0.5*base_rain, 0, None)
    
    wheel_noise = np.random.normal(0, 0.35*surf_vibration, (n,4))
    rain_slip = (1 - 0.02*base_rain)
    ws = (speed.reshape(-1,1) * rain_slip) + wheel_noise
    
    ambient_temp = base_temp + np.linspace(0, 0.2, n) + np.random.normal(0, 0.2, n)
    ambient_light = np.clip(base_light * (1 - 0.15*base_rain) + np.random.normal(0, 30, n), 1, None)
    rain_intensity = np.clip(base_rain + 0.02*np.sin(np.linspace(0, 2*np.pi, n)) + np.random.normal(0, 0.02, n), 0, 1)
    road_grade = base_grade + np.sin(np.linspace(0, 1.5*math.pi, n))*0.5 + np.random.normal(0, 0.1, n)
    
    hours = np.array([t.hour + t.minute/60 for t in ts])
    tod = np.where((hours>=6) & (hours<18), "gunduz",
                   np.where((hours>=18) & (hours<21), "aksam", "gece"))
    lit = np.where(ambient_light > 1200, "iyi_isik",
          np.where(ambient_light > 150, "sokak_isigi", "dusuk_isik"))
    slope = np.where(road_grade > 2.0, "yokus", np.where(road_grade < -2.0, "inis", "duz"))
    rain_ctx = np.where(rain_intensity > 0.6, "yogun_yagmur",
                np.where(rain_intensity > 0.2, "yagmurlu", "kuru"))
    curve = np.where(np.abs(steer_rate) > 6.0, "keskin_viraj",
             np.where(np.abs(steer_rate) > 1.5, "virajli", "duz_gidis"))
    surface_quality = np.where(surface=="asfalt_kaliteli", "kaliteli_asfalt",
                        np.where(surface=="asfalt_yipranmis", "yipranmis_asfalt",
                        np.where(surface=="kasisli_koprutas", "bozuk_zemin", "gevsek_zemin")))
    
    scenario_tr = [f"{tod[i]}_{lit[i]}_{rain_ctx[i]}_{slope[i]}_{curve[i]}_{surface_quality}"
                   for i in range(n)]
    
    df = pd.DataFrame({
        "timestamp": ts,
        "vin": vin,
        "ambient_temp_c": ambient_temp,
        "rain_intensity": rain_intensity,
        "ambient_light_lux": ambient_light,
        "energy_kw": kw,
        "brake_pedal_pos": brake_pedal,
        "wheel_speed_fl_kmh": ws[:,0],
        "wheel_speed_fr_kmh": ws[:,1],
        "wheel_speed_rl_kmh": ws[:,2],
        "wheel_speed_rr_kmh": ws[:,3],
        "driver_torque_request_nm": driver_trq_request,
        "actual_torque_nm": actual_trq,
        "motor_rpm": rpm,
        "accelerator_pedal_pos": accel_pedal,
        "steering_angle_deg": steering,
        "scenario_label_tr": scenario_tr,
    })
    return df

start = datetime.now()
df2 = generate_ev_chunk_v2(start, seconds=150, hz=1000, vin="VIN200001")
#path = os.path.join("data", "ev_synthetic_v2.csv")
#df2.to_csv(path, index=False)


#print(df2.head(15))