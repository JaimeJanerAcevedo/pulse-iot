"""Pruebas de integración de la API HTTP/REST (`app/main.py`) y `MQTTService`.

Utiliza `TestClient` de FastAPI sobre una base SQLite temporal por prueba (`tmp_path`),
verificando de extremo a extremo:
1. Salud del sistema (`/api/v1/health`) y ruta informativa raíz (`/`).
2. Enrutamiento MQTT (`telemetry`, `status`, `ack`), captura de JSON corrupto, bytes
   no UTF-8 y discrepancia de `device_id` entre topic y payload.
3. Consulta de dispositivos, series históricas, métricas de calidad de ingesta y
   ciclo completo de apertura y resolución HTTP de alertas (`PATCH /resolve`).
4. Despacho de comandos remotos (`QoS 2`) y respuestas `404` / `422` / `503`.
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.schemas import CommandAction, CommandMessage


@pytest.fixture
def api_client(tmp_path: Path) -> TestClient:
    """Crea una instancia aislada de FastAPI + SQLite sin abrir sockets externos."""
    settings = Settings(
        db_path=str(tmp_path / "test_api.db"),
        mqtt_topic_prefix="planta",
        moving_average_window=2,
    )
    app = create_app(settings=settings, start_mqtt=False)
    with TestClient(app) as client:
        yield client


def _telemetry_bytes(
    device_id: str = "motor-bomba-01",
    temp_c: float = 68.0,
) -> bytes:
    """Serializa una trama válida de telemetría a `bytes` UTF-8."""
    return json.dumps(
        {
            "device_id": device_id,
            "firmware_version": "1.2.0",
            "timestamp": datetime.now(UTC).isoformat(),
            "mode": "NORMAL",
            "rssi_dbm": -59,
            "metrics": {
                "temperature_c": temp_c,
                "vibration_mm_s": 2.4,
                "current_a": 15.1,
                "voltage_v": 220.0,
            },
        }
    ).encode("utf-8")


def test_root_and_health_endpoints(api_client: TestClient) -> None:
    """Verifica respuesta informativa raíz y estado `degraded` sin Broker conectado."""
    root_resp = api_client.get("/")
    assert root_resp.status_code == 200
    assert root_resp.json()["docs_url"] == "/docs"

    health_resp = api_client.get("/api/v1/health")
    assert health_resp.status_code == 200
    body = health_resp.json()
    assert body["database_ok"] is True
    assert body["mqtt_connected"] is False
    assert body["status"] == "degraded"


def test_mqtt_ingestion_to_rest_devices_telemetry_and_alerts(api_client: TestClient) -> None:
    """Verifica que los mensajes ingeridos por MQTT se expongan vía HTTP/REST."""
    mqtt_svc = api_client.app.state.mqtt_service  # type: ignore[attr-defined]

    # 1. Llega estado ONLINE y dos muestras calientes (95 °C -> promedio 95 °C CRITICAL)
    status_bytes = json.dumps(
        {
            "device_id": "motor-bomba-01",
            "state": "ONLINE",
            "timestamp": datetime.now(UTC).isoformat(),
        }
    ).encode("utf-8")
    mqtt_svc._dispatch_message("planta/motor-bomba-01/status", status_bytes)
    mqtt_svc._dispatch_message("planta/motor-bomba-01/telemetry", _telemetry_bytes(temp_c=94.0))
    mqtt_svc._dispatch_message("planta/motor-bomba-01/telemetry", _telemetry_bytes(temp_c=96.0))

    # 2. Consultar listado de dispositivos
    devices = api_client.get("/api/v1/devices").json()
    assert len(devices) == 1
    assert devices[0]["device_id"] == "motor-bomba-01"
    assert devices[0]["state"] == "ONLINE"
    assert devices[0]["last_temperature_c"] == 96.0
    assert devices[0]["open_alerts_count"] == 1

    # 3. Consultar serie histórica del dispositivo
    history = api_client.get("/api/v1/devices/motor-bomba-01/telemetry?limit=10").json()
    assert [row["temperature_c"] for row in history] == [94.0, 96.0]

    # 4. Consultar y resolver la alerta abierta
    open_alerts = api_client.get("/api/v1/alerts?status=OPEN").json()
    assert len(open_alerts) == 1
    alert_id = open_alerts[0]["id"]
    assert open_alerts[0]["severity"] == "CRITICAL"

    resolve_resp = api_client.patch(f"/api/v1/alerts/{alert_id}/resolve")
    assert resolve_resp.status_code == 200
    assert resolve_resp.json()["status"] == "RESOLVED"
    assert api_client.get("/api/v1/alerts?status=OPEN").json() == []


def test_corrupt_payloads_and_topic_mismatch_are_audited(api_client: TestClient) -> None:
    """Tramas corruptas, bytes inválidos o copy-paste de topic quedan auditados."""
    mqtt_svc = api_client.app.state.mqtt_service  # type: ignore[attr-defined]

    # 1 lectura válida
    mqtt_svc._dispatch_message("planta/motor-bomba-01/telemetry", _telemetry_bytes(temp_c=66.0))
    # 3 rechazos distintos: JSON roto, UTF-8 inválido y device_id contradictorio
    mqtt_svc._dispatch_message("planta/motor-bomba-01/telemetry", b"{corrupt_json")
    mqtt_svc._dispatch_message("planta/motor-bomba-01/telemetry", b"\xff\xfe\xfa")
    mqtt_svc._dispatch_message(
        "planta/compresor-aire-02/telemetry",
        _telemetry_bytes(device_id="motor-bomba-01", temp_c=66.0),
    )

    metrics = api_client.get("/api/v1/metrics/ingestion").json()
    assert metrics["total_processed"] == 1
    assert metrics["total_rejected"] == 3
    assert metrics["total_received"] == 4
    assert metrics["success_rate_pct"] == 25.0
    assert len(metrics["recent_rejections"]) == 3


def test_commands_endpoint_validations_and_qos2_dispatch(api_client: TestClient) -> None:
    """Valida errores 404, 422, 503 y despacho exitoso QoS 2 en `/commands`."""
    mqtt_svc = api_client.app.state.mqtt_service  # type: ignore[attr-defined]

    # Dispositivo inexistente -> 404
    not_found = api_client.post(
        "/api/v1/devices/equipo-inexistente/commands",
        json={"action": "RESET_FAULT", "payload": {}},
    )
    assert not_found.status_code == 404

    # Registrar el dispositivo primero
    mqtt_svc._dispatch_message("planta/motor-bomba-01/telemetry", _telemetry_bytes())

    # Payload inválido para SET_MODE -> 422 Unprocessable Entity
    invalid_cmd = api_client.post(
        "/api/v1/devices/motor-bomba-01/commands",
        json={"action": "SET_MODE", "payload": {"mode": "MODO_INEXISTENTE"}},
    )
    assert invalid_cmd.status_code == 422

    # Broker desconectado (`start_mqtt=False`) -> 503 Service Unavailable
    offline_broker = api_client.post(
        "/api/v1/devices/motor-bomba-01/commands",
        json={"action": "RESET_FAULT", "payload": {}},
    )
    assert offline_broker.status_code == 503

    # Simulando Broker conectado -> 200 OK con QoS 2
    expected_msg = CommandMessage(
        command_id="cmd-1234abcd",
        action=CommandAction.SET_MODE,
        payload={"mode": "MAINTENANCE"},
        issued_at=datetime.now(UTC),
    )
    mqtt_svc.publish_command = MagicMock(return_value=expected_msg)

    ok_resp = api_client.post(
        "/api/v1/devices/motor-bomba-01/commands",
        json={"action": "SET_MODE", "payload": {"mode": "MAINTENANCE"}},
    )
    assert ok_resp.status_code == 200
    data = ok_resp.json()
    assert data["qos"] == 2
    assert data["topic"] == "planta/motor-bomba-01/commands"
    assert data["command"]["command_id"] == "cmd-1234abcd"


def test_not_found_on_unknown_telemetry_and_alert(api_client: TestClient) -> None:
    """Verifica códigos HTTP 404 limpios ante recursos inexistentes."""
    assert api_client.get("/api/v1/devices/no-existe/telemetry").status_code == 404
    assert api_client.patch("/api/v1/alerts/9999/resolve").status_code == 404
