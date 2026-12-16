"""Pruebas unitarias del motor de procesamiento y alertas (`app/processor.py`).

Valida con bases SQLite efímeras (`tmp_path` de Pytest):
1. Filtrado de picos transitorios mediante media móvil corta (3 muestras) sin alterar
   el dato crudo almacenado en la tabla `telemetry`.
2. Deduplicación de alertas abiertas y escalamiento automático `WARNING -> CRITICAL`.
3. Reapertura legítima de alerta si el operador resuelve el incidente pero la falla
   física persiste en la siguiente muestra.
4. Supresión de alertas operativas cuando el activo reporta modo `MAINTENANCE`.
5. Reglas mecánicas (vibración ISO 10816-3) y eléctricas (corriente y tensión).
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.config import Settings
from app.database import DatabaseManager
from app.processor import TelemetryProcessor
from app.schemas import (
    AlertSeverity,
    AlertStatus,
    OperationalMode,
    TelemetryMetrics,
    TelemetryPayload,
)


@pytest.fixture
def processor_env(tmp_path: Path) -> tuple[TelemetryProcessor, DatabaseManager]:
    """Provee un procesador limpio conectado a una base SQLite temporal por test."""
    settings = Settings(
        db_path=str(tmp_path / "test_processor.db"),
        moving_average_window=3,
    )
    db = DatabaseManager(db_path=settings.db_path)
    db.init_db()
    processor = TelemetryProcessor(db=db, settings=settings)
    return processor, db


def _make_sample(
    device_id: str = "motor-bomba-01",
    temp_c: float = 65.0,
    vib_mm_s: float = 2.0,
    curr_a: float = 14.5,
    volt_v: float = 220.0,
    mode: OperationalMode = OperationalMode.NORMAL,
) -> TelemetryPayload:
    """Construye una muestra `TelemetryPayload` parametrizable para pruebas."""
    return TelemetryPayload(
        device_id=device_id,
        firmware_version="1.2.0",
        timestamp=datetime.now(UTC),
        mode=mode,
        rssi_dbm=-60,
        metrics=TelemetryMetrics(
            temperature_c=temp_c,
            vibration_mm_s=vib_mm_s,
            current_a=curr_a,
            voltage_v=volt_v,
        ),
    )


def test_transient_spike_is_filtered_without_altering_raw_storage(
    processor_env: tuple[TelemetryProcessor, DatabaseManager],
) -> None:
    """Un pico aislado de 93 °C se guarda crudo en BD pero no dispara falsa alarma."""
    processor, db = processor_env

    processor.process_telemetry(_make_sample(temp_c=64.0))
    processor.process_telemetry(_make_sample(temp_c=65.0))
    result = processor.process_telemetry(_make_sample(temp_c=93.0))

    # El promedio (64 + 65 + 93) / 3 = 74.0 °C queda bajo el umbral WARNING (75.0 °C)
    assert result.smoothed.temperature_c == 74.0
    assert result.triggered_alerts == []
    assert db.list_alerts(status=AlertStatus.OPEN) == []

    # Y la tabla `telemetry` conserva la verdad forense exacta (93.0 °C sin maquillar)
    stored = db.get_device_telemetry("motor-bomba-01", limit=10)
    assert [row["temperature_c"] for row in stored] == [64.0, 65.0, 93.0]


def test_alert_deduplication_escalation_and_reopen_if_fault_persists(
    processor_env: tuple[TelemetryProcessor, DatabaseManager],
) -> None:
    """Verifica deduplicación, ascenso WARNING -> CRITICAL y reapertura post-resolución."""
    processor, db = processor_env

    # 1. Tres muestras en zona WARNING (78 °C >= 75 °C) -> crea 1 sola alerta
    for _ in range(3):
        processor.process_telemetry(_make_sample(temp_c=78.0))

    open_alerts = db.list_alerts(status=AlertStatus.OPEN)
    assert len(open_alerts) == 1
    first_id = open_alerts[0]["id"]
    assert open_alerts[0]["severity"] == AlertSeverity.WARNING.value

    # 2. Empeora a zona CRITICAL (96 °C >= 90 °C) -> NO crea otra fila; escala la misma
    for _ in range(3):
        processor.process_telemetry(_make_sample(temp_c=96.0))

    open_alerts = db.list_alerts(status=AlertStatus.OPEN)
    assert len(open_alerts) == 1
    assert open_alerts[0]["id"] == first_id
    assert open_alerts[0]["severity"] == AlertSeverity.CRITICAL.value

    # 3. Operador cierra la alerta en pantalla, pero el motor sigue a 96 °C -> reabre nueva
    db.resolve_alert(first_id)
    processor.process_telemetry(_make_sample(temp_c=96.0))

    reopened = db.list_alerts(status=AlertStatus.OPEN)
    assert len(reopened) == 1
    assert reopened[0]["id"] != first_id
    assert reopened[0]["severity"] == AlertSeverity.CRITICAL.value


def test_maintenance_mode_saves_telemetry_but_pauses_alerts(
    processor_env: tuple[TelemetryProcessor, DatabaseManager],
) -> None:
    """En modo MAINTENANCE se almacena la curva histórica pero se silencian alertas."""
    processor, db = processor_env

    for _ in range(3):
        res = processor.process_telemetry(
            _make_sample(temp_c=98.0, vib_mm_s=9.5, mode=OperationalMode.MAINTENANCE)
        )
        assert res.alerts_paused_by_maintenance is True
        assert res.triggered_alerts == []

    assert len(db.get_device_telemetry("motor-bomba-01")) == 3
    assert db.list_alerts(status=AlertStatus.OPEN) == []


def test_vibration_current_and_voltage_rules(
    processor_env: tuple[TelemetryProcessor, DatabaseManager],
) -> None:
    """Verifica disparo simultáneo de vibración, sobrecorriente y subtensión."""
    processor, db = processor_env

    for _ in range(3):
        processor.process_telemetry(
            _make_sample(
                device_id="compresor-aire-02",
                temp_c=65.0,
                vib_mm_s=8.2,  # >= 7.1 CRITICAL
                curr_a=29.5,  # >= 28.0 CRITICAL
                volt_v=185.0,  # < 198.0 WARNING
            )
        )

    open_alerts = db.list_alerts(status=AlertStatus.OPEN)
    types = {a["alert_type"]: a["severity"] for a in open_alerts}
    assert types == {
        "HIGH_VIBRATION": "CRITICAL",
        "OVERCURRENT": "CRITICAL",
        "VOLTAGE_ANOMALY": "WARNING",
    }
