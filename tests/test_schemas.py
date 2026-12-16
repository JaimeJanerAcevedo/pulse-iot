"""Pruebas unitarias de los contratos de datos Pydantic (`app/schemas.py`).

Verifica que la "aduana fronteriza" del backend:
1. Acepte tramas válidas de telemetría, estado/LWT y comandos remotos.
2. Rechace valores físicamente imposibles (temperaturas extremas, vibración/corriente
   negativa, `NaN`, `RSSI` positivo).
3. Rechace campos desconocidos (`extra="forbid"`), JSON malformado e IDs inválidos.
4. Valide combinaciones acción/payload en `CommandRequest`.
"""

import pytest
from pydantic import ValidationError

from app.schemas import (
    CommandAction,
    CommandRequest,
    ConnectionState,
    DeviceStatus,
    OperationalMode,
    TelemetryPayload,
)


def _valid_telemetry_dict() -> dict:
    """Devuelve un diccionario base válido según el contrato con Firmware ESP32."""
    return {
        "device_id": "motor-bomba-01",
        "firmware_version": "1.2.0",
        "timestamp": "2026-12-16T10:30:00Z",
        "mode": "NORMAL",
        "rssi_dbm": -62,
        "metrics": {
            "temperature_c": 68.4,
            "vibration_mm_s": 2.3,
            "current_a": 14.8,
            "voltage_v": 220.5,
        },
    }


def test_valid_telemetry_payload_is_accepted() -> None:
    """Una trama que cumple el contrato con Firmware se parsea y tipa correctamente."""
    payload = TelemetryPayload.model_validate(_valid_telemetry_dict())

    assert payload.device_id == "motor-bomba-01"
    assert payload.mode == OperationalMode.NORMAL
    assert payload.rssi_dbm == -62
    assert payload.metrics.temperature_c == 68.4
    assert payload.metrics.vibration_mm_s == 2.3


@pytest.mark.parametrize(
    ("metric_name", "impossible_value"),
    [
        ("temperature_c", -55.0),
        ("temperature_c", 300.1),
        ("temperature_c", float("nan")),
        ("vibration_mm_s", -0.1),
        ("vibration_mm_s", 150.0),
        ("current_a", -5.0),
        ("voltage_v", -1.0),
        ("voltage_v", 1500.0),
    ],
)
def test_physically_impossible_metrics_are_rejected(
    metric_name: str,
    impossible_value: float,
) -> None:
    """Cualquier lectura fuera de límites físicos reales lanza `ValidationError`."""
    raw = _valid_telemetry_dict()
    raw["metrics"][metric_name] = impossible_value

    with pytest.raises(ValidationError):
        TelemetryPayload.model_validate(raw)


def test_positive_wifi_rssi_is_rejected() -> None:
    """En Wi-Fi el RSSI en dBm no puede ser positivo (> 0 dBm)."""
    raw = _valid_telemetry_dict()
    raw["rssi_dbm"] = 15

    with pytest.raises(ValidationError):
        TelemetryPayload.model_validate(raw)


def test_invalid_device_id_pattern_is_rejected() -> None:
    """Previene inyección de caracteres especiales o espacios en `device_id`."""
    raw = _valid_telemetry_dict()
    raw["device_id"] = "Motor Bomba / #01"

    with pytest.raises(ValidationError):
        TelemetryPayload.model_validate(raw)


def test_extra_unexpected_fields_are_forbidden() -> None:
    """Bloquea campos no acordados en el contrato (`extra='forbid'`)."""
    raw = _valid_telemetry_dict()
    raw["campo_no_autorizado"] = 123

    with pytest.raises(ValidationError):
        TelemetryPayload.model_validate(raw)


def test_malformed_json_string_is_rejected() -> None:
    """Un string JSON truncado por ruido eléctrico dispara `ValidationError`."""
    with pytest.raises(ValidationError):
        TelemetryPayload.model_validate_json('{"device_id": "motor-bomba-01", CORRUPT')


def test_device_status_online_and_lwt_offline() -> None:
    """Valida el esquema de estado usado tanto en Birth (`ONLINE`) como en LWT (`OFFLINE`)."""
    status = DeviceStatus.model_validate(
        {
            "device_id": "compresor-aire-02",
            "state": "OFFLINE",
            "timestamp": "2026-12-16T10:29:55Z",
        }
    )
    assert status.state == ConnectionState.OFFLINE


def test_command_request_cross_validation() -> None:
    """Verifica el validador cruzado `@model_validator` para acciones remotas."""
    valid_mode = CommandRequest(
        action=CommandAction.SET_MODE,
        payload={"mode": "MAINTENANCE"},
    )
    assert valid_mode.payload["mode"] == "MAINTENANCE"

    # SET_MODE sin `mode` válido debe fallar
    with pytest.raises(ValidationError):
        CommandRequest(action=CommandAction.SET_MODE, payload={"mode": "TURBO_INVALIDO"})

    # INJECT_FAULT sin `fault` permitido debe fallar
    with pytest.raises(ValidationError):
        CommandRequest(action=CommandAction.INJECT_FAULT, payload={})
