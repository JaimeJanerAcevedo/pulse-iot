"""Fase 2: Verificación interactiva de contratos Pydantic v2 y persistencia SQLite.

Demuestra cuatro pilares de ingeniería del backend:
1. Aceptación y guardado atómico de una trama válida del firmware ESP32.
2. Rechazo seguro (sin tumbar el proceso) de una trama con valores físicamente
   imposibles (ej. 950 °C y vibración negativa) y su registro en `rejected_payloads`.
3. Deduplicación y escalamiento de severidad (`WARNING` -> `CRITICAL`) en `alerts`.
4. Cálculo de métricas de calidad de ingesta (`success_rate_pct`).
"""

import json
import tempfile
from pathlib import Path

from pydantic import ValidationError

from app.database import DatabaseManager
from app.schemas import AlertSeverity, AlertStatus, TelemetryPayload


def run_phase2_demo() -> None:
    """Ejecuta una simulación aislada en un archivo SQLite temporal."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        db_file = Path(tmp_dir) / "demo_phase2.db"
        db = DatabaseManager(db_path=db_file)
        db.init_db()
        print(f"[1/4] Base SQLite inicializada (salud OK={db.check_health()}).")

        # --- Caso A: Trama válida desde un ESP32 ---
        valid_raw = json.dumps(
            {
                "device_id": "motor-bomba-01",
                "firmware_version": "1.2.0",
                "timestamp": "2026-12-16T11:45:00Z",
                "mode": "NORMAL",
                "rssi_dbm": -61,
                "metrics": {
                    "temperature_c": 68.4,
                    "vibration_mm_s": 2.3,
                    "current_a": 14.8,
                    "voltage_v": 220.5,
                },
            }
        )
        valid_payload = TelemetryPayload.model_validate_json(valid_raw)
        row_id = db.save_telemetry(valid_payload)
        print(f"[2/4] Trama válida aceptada y guardada en SQLite (telemetry.id={row_id}).")

        # --- Caso B: Trama corrupta / físicamente imposible (sensor roto) ---
        corrupt_raw = json.dumps(
            {
                "device_id": "motor-bomba-01",
                "firmware_version": "1.2.0",
                "timestamp": "2026-12-16T11:45:02Z",
                "mode": "NORMAL",
                "rssi_dbm": -61,
                "metrics": {
                    "temperature_c": 950.0,  # Imposible (> 300 °C)
                    "vibration_mm_s": -4.2,  # Imposible (< 0 mm/s)
                    "current_a": 14.8,
                    "voltage_v": 220.5,
                },
            }
        )
        try:
            TelemetryPayload.model_validate_json(corrupt_raw)
        except ValidationError as exc:
            first_reason = f"{exc.errors()[0]['loc']}: {exc.errors()[0]['msg']}"
            rej_id = db.record_rejected_payload(
                topic="planta/motor-bomba-01/telemetry",
                raw_payload=corrupt_raw,
                reason=first_reason,
            )
            print(
                f"[3/4] Trama corrupta bloqueada sin caer (rejected.id={rej_id}) "
                f"-> Motivo: {first_reason}"
            )

        # --- Caso C: Deduplicación y escalamiento de alertas ---
        alert_id_1, created_1 = db.upsert_open_alert(
            device_id="motor-bomba-01",
            alert_type="OVERHEAT",
            severity=AlertSeverity.WARNING,
            metric_name="temperature_c",
            metric_value=78.2,
            threshold_value=75.0,
            message="Temperatura elevada en devanado",
        )
        alert_id_2, created_2 = db.upsert_open_alert(
            device_id="motor-bomba-01",
            alert_type="OVERHEAT",
            severity=AlertSeverity.CRITICAL,
            metric_name="temperature_c",
            metric_value=94.6,
            threshold_value=90.0,
            message="Sobrecalentamiento crítico en devanado",
        )
        open_alerts = db.list_alerts(status=AlertStatus.OPEN)
        metrics = db.get_ingestion_metrics()
        print(
            f"[4/4] Deduplicación alertas: alerta1=(id={alert_id_1}, nueva={created_1}), "
            f"alerta2=(id={alert_id_2}, nueva={created_2}) -> "
            f"Total abiertas={len(open_alerts)} (severidad={open_alerts[0]['severity']})"
        )
        print(
            f"[OK] Métricas de ingesta: procesados={metrics['total_processed']}, "
            f"rechazados={metrics['total_rejected']}, "
            f"tasa_éxito={metrics['success_rate_pct']}%"
        )


if __name__ == "__main__":
    run_phase2_demo()
