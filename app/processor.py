"""Motor de procesamiento de telemetría: filtrado de ruido y evaluación de alertas.

En entornos industriales reales (variadores de frecuencia, arranque de motores,
contactores), una lectura aislada de 1 segundo puede presentar un pico transitorio
sin que exista una falla real en el activo.

Este módulo resuelve ese problema aplicando:
1. Persistencia inmediata de la muestra cruda validada en SQLite.
2. Ventana deslizante (media móvil corta con `collections.deque(maxlen=N)`) en RAM
   por dispositivo para suavizar picos espurios en tiempo constante O(1).
3. Supresión inteligente de alertas operativas cuando el equipo está en `MAINTENANCE`.
4. Evaluación de umbrales `WARNING` y `CRITICAL` con deduplicación en base de datos.
"""

import threading
from collections import deque
from dataclasses import dataclass

from app.config import Settings, get_settings
from app.database import DatabaseManager
from app.schemas import AlertSeverity, OperationalMode, TelemetryMetrics, TelemetryPayload


@dataclass(frozen=True)
class SmoothedMetrics:
    """Promedios móviles calculados sobre las últimas N muestras de un activo.

    Attributes:
        temperature_c: Temperatura promedio en la ventana (°C).
        vibration_mm_s: Vibración RMS promedio en la ventana (mm/s).
        current_a: Corriente eléctrica promedio en la ventana (A).
        voltage_v: Tensión de línea promedio en la ventana (V).
        sample_count: Cantidad de muestras actualmente almacenadas en la ventana.
    """

    temperature_c: float
    vibration_mm_s: float
    current_a: float
    voltage_v: float
    sample_count: int


@dataclass(frozen=True)
class AlertEvaluation:
    """Resultado de una alerta disparada o actualizada durante el procesamiento.

    Attributes:
        alert_id: Identificador de la alerta en la tabla `alerts`.
        alert_type: Código de anomalía (`OVERHEAT`, `HIGH_VIBRATION`, etc.).
        severity: Nivel evaluado (`WARNING` o `CRITICAL`).
        created: `True` si se abrió una alerta nueva; `False` si se deduplicó.
    """

    alert_id: int
    alert_type: str
    severity: AlertSeverity
    created: bool


@dataclass(frozen=True)
class ProcessingResult:
    """Resumen completo devuelto tras procesar un paquete válido de telemetría.

    Attributes:
        telemetry_id: ID insertado en la tabla `telemetry` de SQLite.
        device_id: Identificador del activo procesado.
        smoothed: Valores suavizados por media móvil usados para evaluar reglas.
        triggered_alerts: Lista de alertas disparadas o actualizadas en este ciclo.
        alerts_paused_by_maintenance: `True` si se omitió evaluar reglas por mantenimiento.
    """

    telemetry_id: int
    device_id: str
    smoothed: SmoothedMetrics
    triggered_alerts: list[AlertEvaluation]
    alerts_paused_by_maintenance: bool


class TelemetryProcessor:
    """Procesador con estado en memoria (ventanas deslizantes) y persistencia SQLite.

    Mantiene por cada `device_id` una cola circular (`deque`) de longitud fija
    `moving_average_window`. Al usar `maxlen`, Python descarta automáticamente
    la muestra más vieja cuando entra una nueva, garantizando consumo de RAM
    constante aunque el servidor opere sin reiniciarse durante meses.
    """

    def __init__(
        self,
        db: DatabaseManager,
        settings: Settings | None = None,
    ) -> None:
        """Inicializa el procesador vinculando base de datos y umbrales configurados.

        Args:
            db: Instancia de `DatabaseManager` para guardar lecturas y alertas.
            settings: Configuración opcional (útil para inyectar umbrales en Pytest).
        """
        self.db = db
        self.settings = settings or get_settings()
        self._window_size = self.settings.moving_average_window
        self._windows: dict[str, deque[TelemetryMetrics]] = {}
        self._lock = threading.Lock()

    def _update_and_smooth(
        self,
        device_id: str,
        metrics: TelemetryMetrics,
    ) -> SmoothedMetrics:
        """Agrega la nueva lectura a la ventana del activo y calcula la media móvil.

        Args:
            device_id: Identificador del dispositivo.
            metrics: Variables físicas validadas de la muestra actual.

        Returns:
            Objeto `SmoothedMetrics` con el promedio aritmético de la ventana actual.
        """
        with self._lock:
            window = self._windows.get(device_id)
            if window is None:
                window = deque(maxlen=self._window_size)
                self._windows[device_id] = window

            window.append(metrics)
            count = len(window)

            avg_temp = sum(item.temperature_c for item in window) / count
            avg_vib = sum(item.vibration_mm_s for item in window) / count
            avg_curr = sum(item.current_a for item in window) / count
            avg_volt = sum(item.voltage_v for item in window) / count

        return SmoothedMetrics(
            temperature_c=round(avg_temp, 3),
            vibration_mm_s=round(avg_vib, 3),
            current_a=round(avg_curr, 3),
            voltage_v=round(avg_volt, 3),
            sample_count=count,
        )

    def process_telemetry(self, payload: TelemetryPayload) -> ProcessingResult:
        """Ejecuta el pipeline completo para una trama válida de telemetría.

        Orden de ejecución:
        1. Guarda la lectura cruda en `telemetry` y actualiza `devices` en SQLite.
        2. Actualiza la ventana de media móvil del dispositivo en RAM.
        3. Si el dispositivo está en modo `MAINTENANCE`, pausa el disparo de alertas.
        4. En modo `NORMAL`, evalúa temperatura, vibración, corriente y tensión sobre
           la señal suavizada y registra/deduplica alertas en SQLite.

        Args:
            payload: Trama `TelemetryPayload` ya validada por Pydantic.

        Returns:
            `ProcessingResult` con el ID almacenado, promedios y alertas resultantes.
        """
        telemetry_id = self.db.save_telemetry(payload)
        smoothed = self._update_and_smooth(payload.device_id, payload.metrics)

        if payload.mode == OperationalMode.MAINTENANCE:
            return ProcessingResult(
                telemetry_id=telemetry_id,
                device_id=payload.device_id,
                smoothed=smoothed,
                triggered_alerts=[],
                alerts_paused_by_maintenance=True,
            )

        triggered = self._evaluate_thresholds(payload.device_id, smoothed)
        return ProcessingResult(
            telemetry_id=telemetry_id,
            device_id=payload.device_id,
            smoothed=smoothed,
            triggered_alerts=triggered,
            alerts_paused_by_maintenance=False,
        )

    def _evaluate_thresholds(
        self,
        device_id: str,
        smoothed: SmoothedMetrics,
    ) -> list[AlertEvaluation]:
        """Compara las métricas suavizadas contra los umbrales industriales de `Settings`.

        Args:
            device_id: Identificador del activo evaluado.
            smoothed: Promedios móviles de las últimas N muestras.

        Returns:
            Lista de alertas creadas o actualizadas por violación de umbrales.
        """
        evaluations: list[AlertEvaluation] = []
        cfg = self.settings

        # 1. Evaluación Térmica (OVERHEAT)
        if smoothed.temperature_c >= cfg.temp_critical_c:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="OVERHEAT",
                    severity=AlertSeverity.CRITICAL,
                    metric_name="temperature_c",
                    metric_value=smoothed.temperature_c,
                    threshold_value=cfg.temp_critical_c,
                    message=(
                        f"Sobrecalentamiento crítico ({smoothed.temperature_c:.1f} °C "
                        f">= {cfg.temp_critical_c:.1f} °C)"
                    ),
                )
            )
        elif smoothed.temperature_c >= cfg.temp_warning_c:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="OVERHEAT",
                    severity=AlertSeverity.WARNING,
                    metric_name="temperature_c",
                    metric_value=smoothed.temperature_c,
                    threshold_value=cfg.temp_warning_c,
                    message=(
                        f"Temperatura elevada ({smoothed.temperature_c:.1f} °C "
                        f">= {cfg.temp_warning_c:.1f} °C)"
                    ),
                )
            )

        # 2. Evaluación Mecánica ISO 10816-3 (HIGH_VIBRATION)
        if smoothed.vibration_mm_s >= cfg.vibration_critical_mm_s:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="HIGH_VIBRATION",
                    severity=AlertSeverity.CRITICAL,
                    metric_name="vibration_mm_s",
                    metric_value=smoothed.vibration_mm_s,
                    threshold_value=cfg.vibration_critical_mm_s,
                    message=(
                        f"Vibración RMS crítica ({smoothed.vibration_mm_s:.2f} mm/s "
                        f">= {cfg.vibration_critical_mm_s:.2f} mm/s)"
                    ),
                )
            )
        elif smoothed.vibration_mm_s >= cfg.vibration_warning_mm_s:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="HIGH_VIBRATION",
                    severity=AlertSeverity.WARNING,
                    metric_name="vibration_mm_s",
                    metric_value=smoothed.vibration_mm_s,
                    threshold_value=cfg.vibration_warning_mm_s,
                    message=(
                        f"Vibración RMS en zona de alerta ({smoothed.vibration_mm_s:.2f} mm/s "
                        f">= {cfg.vibration_warning_mm_s:.2f} mm/s)"
                    ),
                )
            )

        # 3. Evaluación Eléctrica de Sobrecorriente (OVERCURRENT)
        if smoothed.current_a >= cfg.current_critical_a:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="OVERCURRENT",
                    severity=AlertSeverity.CRITICAL,
                    metric_name="current_a",
                    metric_value=smoothed.current_a,
                    threshold_value=cfg.current_critical_a,
                    message=(
                        f"Sobrecarga crítica de corriente ({smoothed.current_a:.1f} A "
                        f">= {cfg.current_critical_a:.1f} A)"
                    ),
                )
            )
        elif smoothed.current_a >= cfg.current_warning_a:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="OVERCURRENT",
                    severity=AlertSeverity.WARNING,
                    metric_name="current_a",
                    metric_value=smoothed.current_a,
                    threshold_value=cfg.current_warning_a,
                    message=(
                        f"Corriente por encima de nominal ({smoothed.current_a:.1f} A "
                        f">= {cfg.current_warning_a:.1f} A)"
                    ),
                )
            )

        # 4. Evaluación Eléctrica de Tensión Fuera de Banda (VOLTAGE_ANOMALY)
        if smoothed.voltage_v < cfg.voltage_min_warning_v:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="VOLTAGE_ANOMALY",
                    severity=AlertSeverity.WARNING,
                    metric_name="voltage_v",
                    metric_value=smoothed.voltage_v,
                    threshold_value=cfg.voltage_min_warning_v,
                    message=(
                        f"Subtensión detectada ({smoothed.voltage_v:.1f} V "
                        f"< {cfg.voltage_min_warning_v:.1f} V)"
                    ),
                )
            )
        elif smoothed.voltage_v > cfg.voltage_max_warning_v:
            evaluations.append(
                self._register_alert(
                    device_id=device_id,
                    alert_type="VOLTAGE_ANOMALY",
                    severity=AlertSeverity.WARNING,
                    metric_name="voltage_v",
                    metric_value=smoothed.voltage_v,
                    threshold_value=cfg.voltage_max_warning_v,
                    message=(
                        f"Sobretensión detectada ({smoothed.voltage_v:.1f} V "
                        f"> {cfg.voltage_max_warning_v:.1f} V)"
                    ),
                )
            )

        return evaluations

    def _register_alert(
        self,
        device_id: str,
        alert_type: str,
        severity: AlertSeverity,
        metric_name: str,
        metric_value: float,
        threshold_value: float,
        message: str,
    ) -> AlertEvaluation:
        """Delega en SQLite la creación o deduplicación de la alerta detectada."""
        alert_id, created = self.db.upsert_open_alert(
            device_id=device_id,
            alert_type=alert_type,
            severity=severity,
            metric_name=metric_name,
            metric_value=metric_value,
            threshold_value=threshold_value,
            message=message,
        )
        return AlertEvaluation(
            alert_id=alert_id,
            alert_type=alert_type,
            severity=severity,
            created=created,
        )
