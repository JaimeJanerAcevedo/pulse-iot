"""Fase 3: Laboratorio en vivo del Motor de Procesamiento + Servicio MQTT contra Mosquitto.

Este script levanta DOS clientes MQTT independientes hablando a través de Mosquitto:
- Cliente A (`MQTTService`): nuestro Backend suscrito con comodín `+`.
- Cliente B (`fake_esp32`): simula un nodo en planta enviando telemetría/ruido y
  escuchando comandos entrantes con `QoS 2`.

Escenarios demostrados en vivo:
1. Filtro anti-ruido (media móvil de 3 muestras): un pico aislado de 93 °C tras dos
   lecturas normales de 64-65 °C promedia 74.0 °C y NO dispara falsa alarma.
2. Falla sostenida: tres lecturas de 94-96 °C superan 90 °C en promedio y disparan
   1 sola alerta `CRITICAL` deduplicada.
3. Resiliencia: un JSON roto enviado por MQTT se captura en `rejected_payloads`
   sin tumbar el hilo consumidor del servidor.
4. Control bidireccional `QoS 2`: el Backend envía `SET_MODE -> MAINTENANCE` y el
   nodo simulado lo recibe exactamente una vez.
"""

import json
import tempfile
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion

from app.config import Settings
from app.database import DatabaseManager
from app.mqtt_service import MQTTService
from app.processor import TelemetryProcessor
from app.schemas import AlertStatus, CommandAction, CommandRequest


def _build_telemetry_json(temp_c: float) -> str:
    """Construye un JSON válido de telemetría para `motor-bomba-01`."""
    return json.dumps(
        {
            "device_id": "motor-bomba-01",
            "firmware_version": "1.2.0",
            "timestamp": datetime.now(UTC).isoformat(),
            "mode": "NORMAL",
            "rssi_dbm": -58,
            "metrics": {
                "temperature_c": temp_c,
                "vibration_mm_s": 2.1,
                "current_a": 14.5,
                "voltage_v": 220.2,
            },
        }
    )


def _wait_until(predicate: Any, timeout: float = 3.0) -> bool:
    """Espera activamente con pausas cortas hasta que `predicate()` sea verdadero."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def run_phase3_demo() -> None:
    """Ejecuta la prueba integral de Fase 3 contra el Broker Mosquitto local."""
    demo_prefix = "planta_demo_f3"

    with tempfile.TemporaryDirectory() as tmp_dir:
        settings = Settings(
            db_path=str(Path(tmp_dir) / "phase3.db"),
            mqtt_topic_prefix=demo_prefix,
            moving_average_window=3,
        )
        db = DatabaseManager(db_path=settings.db_path)
        db.init_db()
        processor = TelemetryProcessor(db=db, settings=settings)
        backend_mqtt = MQTTService(db=db, processor=processor, settings=settings)

        # --- Cliente independiente que simula al ESP32 en campo ---
        received_cmd: dict[str, Any] = {}
        cmd_event = threading.Event()
        sub_event = threading.Event()

        fake_esp32 = mqtt.Client(
            callback_api_version=CallbackAPIVersion.VERSION2,
            client_id="fake-esp32-motor-bomba-01",
        )

        def on_esp_connect(client: mqtt.Client, userdata, flags, reason_code, props) -> None:
            client.subscribe(f"{demo_prefix}/motor-bomba-01/commands", qos=2)

        def on_esp_subscribe(client: mqtt.Client, userdata, mid, reason_codes, props) -> None:
            sub_event.set()

        def on_esp_message(client: mqtt.Client, userdata, msg: mqtt.MQTTMessage) -> None:
            received_cmd["qos"] = msg.qos
            received_cmd["body"] = json.loads(msg.payload.decode("utf-8"))
            cmd_event.set()

        fake_esp32.on_connect = on_esp_connect
        fake_esp32.on_subscribe = on_esp_subscribe
        fake_esp32.on_message = on_esp_message

        backend_mqtt.start()
        fake_esp32.connect(settings.mqtt_host, settings.mqtt_port, keepalive=60)
        fake_esp32.loop_start()

        try:
            assert backend_mqtt.wait_until_ready(timeout=5.0), "Backend MQTT no conectó."
            assert sub_event.wait(timeout=5.0), "ESP32 simulado no suscribió a comandos."
            print("[1/5] Backend suscrito con comodín '+' y ESP32 conectado a Mosquitto.")

            telemetry_topic = f"{demo_prefix}/motor-bomba-01/telemetry"

            # Escenario 1: Dos muestras sanas (64 y 65 °C) + un pico aislado de 93 °C
            for sample_temp in (64.0, 65.0, 93.0):
                fake_esp32.publish(telemetry_topic, _build_telemetry_json(sample_temp), qos=0)
                time.sleep(0.05)

            assert _wait_until(lambda: db.get_ingestion_metrics()["total_processed"] == 3)
            alerts_after_spike = db.list_alerts(status=AlertStatus.OPEN)
            print(
                f"[2/5] Pico aislado de 93.0 °C filtrado por media móvil (promedio=74.0 °C) -> "
                f"Alertas falsas disparadas: {len(alerts_after_spike)}"
            )

            # Escenario 2: Sobrecalentamiento real sostenido (94, 95 y 96 °C)
            for sample_temp in (94.0, 95.0, 96.0):
                fake_esp32.publish(telemetry_topic, _build_telemetry_json(sample_temp), qos=0)
                time.sleep(0.05)

            assert _wait_until(lambda: db.get_ingestion_metrics()["total_processed"] == 6)
            open_alerts = db.list_alerts(status=AlertStatus.OPEN)
            print(
                f"[3/5] Sobrecalentamiento real detectado y deduplicado -> "
                f"Alertas abiertas: {len(open_alerts)} | "
                f"Severidad: {open_alerts[0]['severity']} | "
                f"Detalle: {open_alerts[0]['message']}"
            )

            # Escenario 3: Inyección de trama JSON corrupta por ruido electromagnético
            fake_esp32.publish(telemetry_topic, "{json_roto_por_ruido_EMI!!!", qos=0)
            assert _wait_until(lambda: db.get_ingestion_metrics()["total_rejected"] == 1)
            ing_metrics = db.get_ingestion_metrics()
            print(
                f"[4/5] Trama corrupta aislada con éxito -> "
                f"Hilo MQTT vivo={backend_mqtt.is_connected} | "
                f"Procesados={ing_metrics['total_processed']} | "
                f"Rechazados={ing_metrics['total_rejected']}"
            )

            # Escenario 4: Envío de comando remoto QoS 2 (Backend -> Mosquitto -> ESP32)
            dispatched = backend_mqtt.publish_command(
                device_id="motor-bomba-01",
                request=CommandRequest(
                    action=CommandAction.SET_MODE,
                    payload={"mode": "MAINTENANCE"},
                ),
            )
            assert cmd_event.wait(timeout=5.0), "El ESP32 no recibió el comando QoS 2."
            print(
                f"[5/5] Comando Downlink recibido por el ESP32 -> "
                f"id={dispatched.command_id} | QoS={received_cmd['qos']} | "
                f"acción={received_cmd['body']['action']} ({received_cmd['body']['payload']})"
            )
            print("[OK] ¡Fase 3 verificada de punta a punta contra Eclipse Mosquitto!")

        finally:
            fake_esp32.loop_stop()
            fake_esp32.disconnect()
            backend_mqtt.stop()


if __name__ == "__main__":
    run_phase3_demo()
