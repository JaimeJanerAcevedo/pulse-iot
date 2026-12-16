"""Capa de persistencia SQLite para telemetría, estado de activos, alertas y rechazos.

Decisiones clave de ingeniería para concurrencia IoT:
1. Modo WAL (`PRAGMA journal_mode=WAL`): permite que FastAPI lea históricos para el
   Dashboard simultáneamente mientras el hilo consumidor de `paho-mqtt` inserta
   telemetría nueva cada segundo, evitando bloqueos de lectura/escritura.
2. Lock de escritura (`threading.Lock`) + `busy_timeout=5000`: serializa escrituras
   entre hilos de Python para eliminar errores `database is locked`.
3. Consultas 100% parametrizadas (`?`): prevención estricta de inyección SQL.
"""

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from app.schemas import AlertSeverity, AlertStatus, DeviceStatus, TelemetryPayload


class DatabaseManager:
    """Gestor thread-safe de base de datos SQLite para el backend Pulse-IoT.

    Administra las cuatro tablas núcleo del sistema:
    - `devices`: último estado conocido (`ONLINE`/`OFFLINE`), modo y snapshot actual.
    - `telemetry`: serie temporal histórica de variables eléctricas y mecánicas.
    - `alerts`: alertas operativas abiertas/resueltas con soporte de deduplicación.
    - `rejected_payloads`: auditoría forense de tramas MQTT corruptas o fuera de rango.
    """

    def __init__(self, db_path: str | Path = "pulse_iot.db") -> None:
        """Inicializa el gestor apuntando al archivo SQLite indicado.

        Args:
            db_path: Ruta al archivo `.db` en disco.
        """
        self.db_path = Path(db_path)
        self._write_lock = threading.Lock()

    @contextmanager
    def get_connection(self) -> Iterator[sqlite3.Connection]:
        """Abre una conexión corta a SQLite con manejo automático de transacciones.

        Si el bloque dentro del `with` termina sin errores, ejecuta `commit()`.
        Si ocurre cualquier excepción, hace `rollback()` para no dejar datos a medias
        y cierra siempre el archivo al salir.

        Yields:
            Conexión `sqlite3.Connection` configurada con filas tipo diccionario (`Row`).
        """
        conn = sqlite3.connect(
            self.db_path,
            timeout=5.0,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_db(self) -> None:
        """Crea el esquema de tablas, índices y habilita el modo concurrente WAL."""
        with self._write_lock, self.get_connection() as conn:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS devices (
                    device_id TEXT PRIMARY KEY,
                    firmware_version TEXT NOT NULL DEFAULT 'unknown',
                    state TEXT NOT NULL DEFAULT 'OFFLINE',
                    mode TEXT NOT NULL DEFAULT 'NORMAL',
                    rssi_dbm INTEGER,
                    last_temperature_c REAL,
                    last_vibration_mm_s REAL,
                    last_current_a REAL,
                    last_voltage_v REAL,
                    last_seen_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS telemetry (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    device_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    rssi_dbm INTEGER NOT NULL,
                    temperature_c REAL NOT NULL,
                    vibration_mm_s REAL NOT NULL,
                    current_a REAL NOT NULL,
                    voltage_v REAL NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_telemetry_device_id_desc
                ON telemetry (device_id, id DESC);

                CREATE TABLE IF NOT EXISTS alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    device_id TEXT NOT NULL,
                    alert_type TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    metric_name TEXT NOT NULL,
                    metric_value REAL NOT NULL,
                    threshold_value REAL NOT NULL,
                    message TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'OPEN',
                    created_at TEXT NOT NULL,
                    resolved_at TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_alerts_device_status
                ON alerts (device_id, status);

                CREATE TABLE IF NOT EXISTS rejected_payloads (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT NOT NULL,
                    raw_payload TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    received_at TEXT NOT NULL
                );
                """
            )

    def check_health(self) -> bool:
        """Verifica que el motor SQLite responda consultas correctamente.

        Returns:
            `True` si la consulta de prueba tiene éxito, `False` en caso contrario.
        """
        try:
            with self.get_connection() as conn:
                row = conn.execute("SELECT 1 AS ok;").fetchone()
                return bool(row and row["ok"] == 1)
        except sqlite3.Error:
            return False

    def upsert_device_status(self, status_payload: DeviceStatus) -> None:
        """Registra o actualiza el estado de conexión (`ONLINE` / `OFFLINE`) de un nodo.

        Usa `ON CONFLICT(device_id) DO UPDATE` (Upsert): si el nodo aún no existía en
        la tabla `devices`, lo crea; si ya existía (ej. cuando llega el Last Will con
        `OFFLINE`), actualiza únicamente su estado y marca de tiempo sin borrar sus
        últimas lecturas conocidas.

        Args:
            status_payload: Objeto validado con `device_id`, `state` y `timestamp`.
        """
        ts_iso = status_payload.timestamp.isoformat()
        with self._write_lock, self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO devices (device_id, state, last_seen_at)
                VALUES (?, ?, ?)
                ON CONFLICT(device_id) DO UPDATE SET
                    state = excluded.state,
                    last_seen_at = excluded.last_seen_at;
                """,
                (status_payload.device_id, status_payload.state.value, ts_iso),
            )

    def save_telemetry(self, payload: TelemetryPayload) -> int:
        """Guarda una lectura de telemetría y actualiza el snapshot del activo.

        Ambas escrituras (`devices` + `telemetry`) ocurren en la misma transacción
        atómica: o se guardan las dos, o ninguna.

        Args:
            payload: Trama de telemetría previamente validada por Pydantic.

        Returns:
            El `id` autoincremental asignado al nuevo registro en `telemetry`.
        """
        ts_iso = payload.timestamp.isoformat()
        metrics = payload.metrics

        with self._write_lock, self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO devices (
                    device_id, firmware_version, state, mode, rssi_dbm,
                    last_temperature_c, last_vibration_mm_s,
                    last_current_a, last_voltage_v, last_seen_at
                )
                VALUES (?, ?, 'ONLINE', ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(device_id) DO UPDATE SET
                    firmware_version = excluded.firmware_version,
                    state = 'ONLINE',
                    mode = excluded.mode,
                    rssi_dbm = excluded.rssi_dbm,
                    last_temperature_c = excluded.last_temperature_c,
                    last_vibration_mm_s = excluded.last_vibration_mm_s,
                    last_current_a = excluded.last_current_a,
                    last_voltage_v = excluded.last_voltage_v,
                    last_seen_at = excluded.last_seen_at;
                """,
                (
                    payload.device_id,
                    payload.firmware_version,
                    payload.mode.value,
                    payload.rssi_dbm,
                    metrics.temperature_c,
                    metrics.vibration_mm_s,
                    metrics.current_a,
                    metrics.voltage_v,
                    ts_iso,
                ),
            )

            cursor = conn.execute(
                """
                INSERT INTO telemetry (
                    device_id, timestamp, mode, rssi_dbm,
                    temperature_c, vibration_mm_s, current_a, voltage_v
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    payload.device_id,
                    ts_iso,
                    payload.mode.value,
                    payload.rssi_dbm,
                    metrics.temperature_c,
                    metrics.vibration_mm_s,
                    metrics.current_a,
                    metrics.voltage_v,
                ),
            )
            return int(cursor.lastrowid or 0)

    def record_rejected_payload(self, topic: str, raw_payload: str, reason: str) -> int:
        """Registra un mensaje MQTT descartado por JSON inválido o fuera de rango físico.

        Garantiza trazabilidad sin detener el hilo consumidor MQTT: en vez de ocultar
        o tumbar el servicio ante tramas corruptas, deja evidencia auditable.

        Args:
            topic: Topic MQTT donde llegó el mensaje inválido.
            raw_payload: Contenido crudo recibido (truncado preventivamente a 2000 chars).
            reason: Motivo técnico del rechazo reportado por JSON/Pydantic.

        Returns:
            El `id` del registro insertado en `rejected_payloads`.
        """
        received_at = datetime.now(UTC).isoformat()
        safe_raw = raw_payload[:2000]

        with self._write_lock, self.get_connection() as conn:
            cursor = conn.execute(
                """
                INSERT INTO rejected_payloads (topic, raw_payload, reason, received_at)
                VALUES (?, ?, ?, ?);
                """,
                (topic, safe_raw, reason, received_at),
            )
            return int(cursor.lastrowid or 0)

    def upsert_open_alert(
        self,
        device_id: str,
        alert_type: str,
        severity: AlertSeverity,
        metric_name: str,
        metric_value: float,
        threshold_value: float,
        message: str,
    ) -> tuple[int, bool]:
        """Crea una alerta nueva o actualiza una alerta abierta existente (deduplicación).

        Si un motor dura 5 minutos recalentado enviando datos cada segundo, NO debemos
        insertar 300 filas repetidas en `alerts`. Este método busca si ya existe una
        alerta `OPEN` del mismo `alert_type` para ese `device_id`:
        - Si no existe: crea la alerta y devuelve `(id, True)`.
        - Si ya existe: actualiza el último valor medido y escala la severidad a
          `CRITICAL` si antes era `WARNING`, devolviendo `(id, False)`.

        Args:
            device_id: Activo afectado (ej. `motor-bomba-01`).
            alert_type: Categoría de falla (ej. `OVERHEAT`, `HIGH_VIBRATION`).
            severity: Nivel `WARNING` o `CRITICAL`.
            metric_name: Variable evaluada (ej. `temperature_c`).
            metric_value: Valor suavizado que disparó el umbral.
            threshold_value: Límite superado.
            message: Descripción legible para el operador de planta.

        Returns:
            Tupla `(alert_id, created)` donde `created` es `True` solo si fue nueva.
        """
        now_iso = datetime.now(UTC).isoformat()

        with self._write_lock, self.get_connection() as conn:
            existing = conn.execute(
                """
                SELECT id, severity
                FROM alerts
                WHERE device_id = ? AND alert_type = ? AND status = 'OPEN'
                ORDER BY id DESC
                LIMIT 1;
                """,
                (device_id, alert_type),
            ).fetchone()

            if existing is None:
                cursor = conn.execute(
                    """
                    INSERT INTO alerts (
                        device_id, alert_type, severity, metric_name,
                        metric_value, threshold_value, message, status, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'OPEN', ?);
                    """,
                    (
                        device_id,
                        alert_type,
                        severity.value,
                        metric_name,
                        round(metric_value, 3),
                        threshold_value,
                        message,
                        now_iso,
                    ),
                )
                return int(cursor.lastrowid or 0), True

            alert_id = int(existing["id"])
            current_severity = str(existing["severity"])
            # Si ya escaló a CRITICAL, mantenemos CRITICAL hasta que alguien la resuelva
            new_severity = (
                AlertSeverity.CRITICAL.value
                if AlertSeverity.CRITICAL.value in {current_severity, severity.value}
                else AlertSeverity.WARNING.value
            )

            conn.execute(
                """
                UPDATE alerts
                SET severity = ?,
                    metric_value = ?,
                    threshold_value = ?,
                    message = ?
                WHERE id = ?;
                """,
                (new_severity, round(metric_value, 3), threshold_value, message, alert_id),
            )
            return alert_id, False

    def resolve_alert(self, alert_id: int) -> dict[str, Any] | None:
        """Marca una alerta como `RESOLVED` registrando la fecha de cierre.

        Args:
            alert_id: Identificador primario de la alerta a cerrar.

        Returns:
            Diccionario con la alerta actualizada, o `None` si no existe ese `alert_id`.
        """
        resolved_at = datetime.now(UTC).isoformat()

        with self._write_lock, self.get_connection() as conn:
            existing = conn.execute(
                "SELECT id, status FROM alerts WHERE id = ?;",
                (alert_id,),
            ).fetchone()
            if existing is None:
                return None

            if existing["status"] != AlertStatus.RESOLVED.value:
                conn.execute(
                    """
                    UPDATE alerts
                    SET status = 'RESOLVED', resolved_at = ?
                    WHERE id = ?;
                    """,
                    (resolved_at, alert_id),
                )

            updated = conn.execute(
                "SELECT * FROM alerts WHERE id = ?;",
                (alert_id,),
            ).fetchone()
            return dict(updated) if updated else None

    def list_devices(self) -> list[dict[str, Any]]:
        """Obtiene todos los activos registrados junto con su conteo de alertas abiertas.

        Returns:
            Lista de diccionarios ordenada alfabéticamente por `device_id`.
        """
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT
                    d.*,
                    COUNT(a.id) AS open_alerts_count
                FROM devices d
                LEFT JOIN alerts a
                    ON a.device_id = d.device_id AND a.status = 'OPEN'
                GROUP BY d.device_id
                ORDER BY d.device_id ASC;
                """
            ).fetchall()
            return [dict(row) for row in rows]

    def get_device(self, device_id: str) -> dict[str, Any] | None:
        """Consulta el resumen actual de un único dispositivo por su identificador.

        Args:
            device_id: Identificador único del activo.

        Returns:
            Diccionario con los campos del dispositivo o `None` si no existe.
        """
        with self.get_connection() as conn:
            row = conn.execute(
                """
                SELECT
                    d.*,
                    COUNT(a.id) AS open_alerts_count
                FROM devices d
                LEFT JOIN alerts a
                    ON a.device_id = d.device_id AND a.status = 'OPEN'
                WHERE d.device_id = ?
                GROUP BY d.device_id;
                """,
                (device_id,),
            ).fetchone()
            return dict(row) if row else None

    def get_device_telemetry(self, device_id: str, limit: int = 60) -> list[dict[str, Any]]:
        """Recupera las últimas `limit` lecturas de un activo en orden cronológico.

        En SQLite consultamos `ORDER BY id DESC LIMIT ?` aprovechando el índice rápido
        para traer las más recientes y luego invertimos la lista en memoria (`reversed`)
        para que las gráficas de líneas dibujen el tiempo de izquierda a derecha.

        Args:
            device_id: Identificador del activo a consultar.
            limit: Cantidad máxima de muestras recientes a devolver.

        Returns:
            Lista cronológica de lecturas de telemetría.
        """
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT *
                FROM telemetry
                WHERE device_id = ?
                ORDER BY id DESC
                LIMIT ?;
                """,
                (device_id, limit),
            ).fetchall()
            return [dict(row) for row in reversed(rows)]

    def list_alerts(
        self,
        status: AlertStatus | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Lista alertas operativas filtradas opcionalmente por estado (`OPEN`/`RESOLVED`).

        Args:
            status: Filtro opcional por estado de alerta.
            limit: Máximo de registros a retornar (más recientes primero).

        Returns:
            Lista de diccionarios representando cada alerta.
        """
        with self.get_connection() as conn:
            if status is not None:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM alerts
                    WHERE status = ?
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (status.value, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM alerts
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (limit,),
                ).fetchall()
            return [dict(row) for row in rows]

    def get_ingestion_metrics(self, recent_limit: int = 10) -> dict[str, Any]:
        """Calcula contadores globales de calidad de datos MQTT y últimos rechazos.

        Args:
            recent_limit: Cantidad de tramas rechazadas recientes a incluir en el reporte.

        Returns:
            Diccionario compatible con el esquema `IngestionMetricsRead`.
        """
        with self.get_connection() as conn:
            processed_row = conn.execute("SELECT COUNT(*) AS total FROM telemetry;").fetchone()
            rejected_row = conn.execute(
                "SELECT COUNT(*) AS total FROM rejected_payloads;"
            ).fetchone()
            recent_rows = conn.execute(
                """
                SELECT *
                FROM rejected_payloads
                ORDER BY id DESC
                LIMIT ?;
                """,
                (recent_limit,),
            ).fetchall()

        total_processed = int(processed_row["total"]) if processed_row else 0
        total_rejected = int(rejected_row["total"]) if rejected_row else 0
        total_received = total_processed + total_rejected
        success_rate_pct = (
            round((total_processed / total_received) * 100.0, 2) if total_received > 0 else 100.0
        )

        return {
            "total_processed": total_processed,
            "total_rejected": total_rejected,
            "total_received": total_received,
            "success_rate_pct": success_rate_pct,
            "recent_rejections": [dict(row) for row in recent_rows],
        }
