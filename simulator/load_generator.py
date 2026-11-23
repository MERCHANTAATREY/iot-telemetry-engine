import asyncio
import os
import random
import time
import urllib.request
import json

API_URL = os.getenv("INGESTION_API_URL", "http://localhost:8000/api/v1/telemetry")

DEVICES = [
    ("turbine-north-01", "sector-north-A"),
    ("turbine-north-02", "sector-north-A"),
    ("pump-cooling-01", "cooling-bay-1"),
    ("compressor-east-04", "compressor-hall-B"),
    ("generator-main-09", "power-grid-C"),
]


def build_telemetry_payload(index: int) -> dict:
    device_id, zone = random.choice(DEVICES)
    scenario = random.choices(
        ["normal", "thermal_anomaly", "voltage_drop", "malicious_network"],
        weights=[70, 15, 10, 5],
        k=1,
    )[0]

    temp = round(random.uniform(55.0, 78.0), 2)
    vib = round(random.uniform(80.0, 160.0), 2)
    volt = round(random.uniform(225.0, 242.0), 2)
    rule = "assert readings['temperature_c'] < 85.0 and 210.0 <= readings['voltage_v'] <= 250.0, 'Operating threshold violated'"

    if scenario == "thermal_anomaly":
        temp = round(random.uniform(92.0, 145.0), 2)
    elif scenario == "voltage_drop":
        volt = round(random.uniform(165.0, 195.0), 2)
    elif scenario == "malicious_network":
        rule = "import socket; socket.create_connection(('8.8.8.8', 53), timeout=1)"

    return {
        "device_id": device_id,
        "facility_zone": zone,
        "readings": {
            "temperature_c": temp,
            "vibration_hz": vib,
            "voltage_v": volt,
        },
        "validation_rule_script": rule,
        "metadata": {
            "batch_seq": index,
            "scenario_tag": scenario,
        },
    }


def send_sync(payload: dict) -> int:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        API_URL,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status


async def run_simulation(total_events: int = 30, concurrency: int = 5) -> None:
    semaphore = asyncio.Semaphore(concurrency)
    start = time.perf_counter()
    success_count = 0

    async def worker_task(idx: int):
        nonlocal success_count
        async with semaphore:
            payload = build_telemetry_payload(idx)
            status_code = await asyncio.to_thread(send_sync, payload)
            if status_code == 202:
                success_count += 1

    await asyncio.gather(*(worker_task(i) for i in range(1, total_events + 1)))
    elapsed = round(time.perf_counter() - start, 2)
    rps = round(success_count / elapsed, 2) if elapsed > 0 else 0
    print(f"Simulation Complete | Sent: {success_count}/{total_events} | Time: {elapsed}s | Ingestion Rate: {rps} req/sec")


if __name__ == "__main__":
    total = int(os.getenv("SIM_TOTAL_EVENTS", "30"))
    conc = int(os.getenv("SIM_CONCURRENCY", "5"))
    asyncio.run(run_simulation(total_events=total, concurrency=conc))
