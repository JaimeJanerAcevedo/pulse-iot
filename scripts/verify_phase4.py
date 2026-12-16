"""Fase 4: Prueba de integración en vivo (3 Nodos ESP32 <-> Mosquitto <-> FastAPI REST).

Verifica el ciclo bidireccional completo usando `TestClient` de FastAPI conectado
al Broker real Eclipse Mosquitto:
1. Los 3 activos (`motor-bomba-01`, `compresor-aire-02`, `tablero-dist-03`) arrancan,
   anuncian `ONLINE` (`Retain=True`) y publican telemetría.
2. `GET /api/v1/health` y `GET /api/v1/devices` reflejan los 3 activos `ONLINE`.
3. `POST /api/v1/devices/motor-bomba-01/commands` inyecta `OVERHEAT` con `QoS 2` y
   `GET /api/v1/alerts?status=OPEN` devuelve la alerta `CRITICAL` generada.
4. `POST /api/v1/devices/compresor-aire-02/commands` envía `SIMULATE_CRASH`; el nodo
   corta su socket sin `DISCONNECT` y Mosquitto dispara el Last Will (`OFFLINE`).
"""

import tempfile
import time
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
from fastapi.testclient import TestClient
from paho.mqtt.enums import CallbackAPIVersion

from app.config import Settings
from app.main import create_app
from simulator.esp32_nodes import DEFAULT_PLANT_PROFILES, PlantSimulator


def _wait_until(predicate: Any, timeout: float = 8.0) -> bool:
    """Evalúa `predicate()` periódicamente hasta que se cumpla o expire `timeout`."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.15)
    return False


def _cleanup_retained_status(settings: Settings) -> None:
    """Limpia mensajes retenidos del prefijo temporal de demo en Mosquitto.

    En MQTT, publicar un payload vacío (`b""`) con `retain=True` borra el mensaje
    retenido de la memoria del Broker.
    """
    cleaner = mqtt.Client(callback_api_version=CallbackAPIVersion.VERSION2)
    cleaner.connect(settings.mqtt_host, settings.mqtt_port, keepalive=10)
    cleaner.loop_start()
    for profile in DEFAULT_PLANT_PROFILES:
        topic = f"{settings.mqtt_topic_prefix}/{profile.device_id}/status"
        cleaner.publish(topic, payload=b"", qos=1, retain=True).wait_for_publish(2.0)
    cleaner.loop_stop()
    cleaner.disconnect()


def run_phase4_demo() -> None:
    """Ejecuta la demostración completa HTTP/REST + MQTT + LWT de la Fase 4."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        settings = Settings(
            db_path=str(Path(tmp_dir) / "phase4.db"),
            mqtt_topic_prefix="planta_demo_f4",
            moving_average_window=3,
        )
        fastapi_app = create_app(settings=settings, start_mqtt=True)
        fleet = PlantSimulator(
            settings=settings,
            publish_interval_s=0.35,
            keepalive_s=2,
            auto_reboot_delay_s=None,
        )

        with TestClient(fastapi_app) as client:
            try:
                assert fastapi_app.state.mqtt_service.wait_until_ready(timeout=5.0)
                fleet.start_all()
                assert fleet.wait_all_online(timeout=5.0)

                # 1. Salud del sistema
                health = client.get("/api/v1/health").json()
                print(
                    f"[1/4] GET /api/v1/health -> status={health['status']} | "
                    f"db={health['database_ok']} | mqtt={health['mqtt_connected']}"
                )

                # 2. Esperar a que los 3 activos registren telemetría ONLINE
                def _all_three_online() -> bool:
                    devs = client.get("/api/v1/devices").json()
                    return len(devs) == 3 and all(
                        d["state"] == "ONLINE" and d["last_temperature_c"] is not None for d in devs
                    )

                assert _wait_until(_all_three_online, timeout=6.0)
                devices = client.get("/api/v1/devices").json()
                names = [f"{d['device_id']}({d['state']})" for d in devices]
                print(f"[2/4] GET /api/v1/devices -> 3 activos reportando: {names}")

                # 3. Comando HTTP -> MQTT QoS 2 para inyectar OVERHEAT en la bomba
                cmd_resp = client.post(
                    "/api/v1/devices/motor-bomba-01/commands",
                    json={"action": "INJECT_FAULT", "payload": {"fault": "OVERHEAT"}},
                )
                assert cmd_resp.status_code == 200

                assert _wait_until(
                    lambda: len(client.get("/api/v1/alerts?status=OPEN").json()) >= 1,
                    timeout=6.0,
                )
                alerts = client.get("/api/v1/alerts?status=OPEN").json()
                print(
                    f"[3/4] POST /commands (INJECT_FAULT=OVERHEAT, QoS 2) -> "
                    f"Alerta generada: [{alerts[0]['severity']}] {alerts[0]['message']}"
                )

                # 4. Comando SIMULATE_CRASH -> Corte de socket -> Mosquitto dispara LWT
                crash_resp = client.post(
                    "/api/v1/devices/compresor-aire-02/commands",
                    json={"action": "SIMULATE_CRASH", "payload": {}},
                )
                assert crash_resp.status_code == 200

                def _compressor_is_offline() -> bool:
                    devs = client.get("/api/v1/devices").json()
                    comp = next((d for d in devs if d["device_id"] == "compresor-aire-02"), None)
                    return bool(comp and comp["state"] == "OFFLINE")

                assert _wait_until(_compressor_is_offline, timeout=8.0)
                print(
                    "[4/4] Last Will and Testament (LWT) verificado en vivo -> "
                    "Mosquitto marcó automáticamente 'compresor-aire-02' como OFFLINE."
                )
                print("[OK] ¡Fase 4 completada! FastAPI + Mosquitto + 3 ESP32 sincronizados.")

            finally:
                fleet.stop_all(graceful=True)
                _cleanup_retained_status(settings)


if __name__ == "__main__":
    run_phase4_demo()
