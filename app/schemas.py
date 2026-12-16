"""Contratos de datos (Schemas Pydantic v2) entre Firmware ESP32, Backend y API REST.

En un ecosistema IoT industrial, este módulo actúa como la "aduana fronteriza"
del servidor: ningún byte que llegue desde Mosquitto o desde una petición HTTP
entra a la lógica de negocio ni a SQLite sin antes cumplir tipos, formatos y
límites físicamente posibles (evitando lecturas basura por sensores desconectados,
ruido electromagnético o tramas truncadas).
"""

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator


class OperationalMode(StrEnum):
    """Modo operativo reportado o asignado a un activo industrial."""

    NORMAL = "NORMAL"
    MAINTENANCE = "MAINTENANCE"


class ConnectionState(StrEnum):
    """Estado de conectividad MQTT del nodo (reportado o disparado por LWT)."""

    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"


class CommandAction(StrEnum):
    """Acciones remotas soportadas por los nodos ESP32 en `planta/{id}/commands`."""

    SET_MODE = "SET_MODE"
    INJECT_FAULT = "INJECT_FAULT"
    RESET_FAULT = "RESET_FAULT"
    SIMULATE_CRASH = "SIMULATE_CRASH"


class FaultType(StrEnum):
    """Tipos de anomalías inyectables en el simulador para pruebas en vivo."""

    OVERHEAT = "OVERHEAT"
    HIGH_VIBRATION = "HIGH_VIBRATION"
    CORRUPT_PAYLOAD = "CORRUPT_PAYLOAD"


class AlertSeverity(StrEnum):
    """Nivel de criticidad de una alerta industrial."""

    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class AlertStatus(StrEnum):
    """Ciclo de vida de una alerta en la bandeja de operaciones."""

    OPEN = "OPEN"
    RESOLVED = "RESOLVED"


# ==============================================================================
# 1. Contratos MQTT (Uplink y Downlink con Firmware ESP32)
# ==============================================================================


class TelemetryMetrics(BaseModel):
    """Variables físicas medidas por los sensores del activo eléctrico.

    Se desactiva `allow_inf_nan` y se acotan rangos físicos reales: si un sensor
    PT100 o acelerómetro I2C falla en campo y envía `-999.0 °C`, `950.0 °C` o
    vibración negativa, Pydantic rechaza la trama antes de contaminar promedios.
    """

    model_config = ConfigDict(extra="forbid")

    temperature_c: float = Field(
        ...,
        ge=-50.0,
        le=300.0,
        allow_inf_nan=False,
        description="Temperatura medida en grados Celsius (-50 a 300 °C)",
    )
    vibration_mm_s: float = Field(
        ...,
        ge=0.0,
        le=100.0,
        allow_inf_nan=False,
        description="Velocidad de vibración RMS en mm/s (0 a 100 mm/s)",
    )
    current_a: float = Field(
        ...,
        ge=0.0,
        le=500.0,
        allow_inf_nan=False,
        description="Corriente eléctrica de línea en Amperios (0 a 500 A)",
    )
    voltage_v: float = Field(
        ...,
        ge=0.0,
        le=1000.0,
        allow_inf_nan=False,
        description="Tensión eléctrica de línea en Voltios (0 a 1000 V)",
    )


class TelemetryPayload(BaseModel):
    """Trama periódica publicada por el nodo en `planta/{device_id}/telemetry` (QoS 0)."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    device_id: str = Field(
        ...,
        min_length=3,
        max_length=64,
        pattern=r"^[a-z0-9-]+$",
        description="Identificador único del activo (ej. motor-bomba-01)",
    )
    firmware_version: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="Versión de firmware corriendo en el ESP32 (ej. 1.2.0)",
    )
    timestamp: datetime = Field(
        ...,
        description="Estampa de tiempo ISO-8601 generada en la lectura",
    )
    mode: OperationalMode = Field(
        default=OperationalMode.NORMAL,
        description="Modo operativo actual del equipo",
    )
    rssi_dbm: int = Field(
        ...,
        ge=-120,
        le=0,
        description="Intensidad de señal Wi-Fi en dBm (valores negativos entre -120 y 0)",
    )
    metrics: TelemetryMetrics = Field(
        ...,
        description="Bloque de variables físicas medidas por el nodo",
    )


class DeviceStatus(BaseModel):
    """Trama de presencia publicada en `planta/{device_id}/status` (QoS 1, Retain=True).

    También representa el formato exacto del mensaje Last Will and Testament (LWT)
    que Mosquitto dispara automáticamente con `state="OFFLINE"` si el nodo muere.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    device_id: str = Field(
        ...,
        min_length=3,
        max_length=64,
        pattern=r"^[a-z0-9-]+$",
        description="Identificador único del activo",
    )
    state: ConnectionState = Field(
        ...,
        description="Estado de conexión MQTT del dispositivo (ONLINE / OFFLINE)",
    )
    timestamp: datetime = Field(
        ...,
        description="Estampa de tiempo ISO-8601 del cambio de estado",
    )


class CommandRequest(BaseModel):
    """Petición HTTP enviada al backend para despachar una orden hacia un nodo ESP32.

    Incluye validación cruzada (`@model_validator`) para asegurar que el diccionario
    `payload` traiga exactamente los argumentos requeridos según la acción elegida.
    """

    model_config = ConfigDict(extra="forbid")

    action: CommandAction = Field(
        ...,
        description="Acción remota solicitada al dispositivo",
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="Parámetros específicos de la acción (ej. {'mode': 'MAINTENANCE'})",
    )

    @model_validator(mode="after")
    def validate_action_payload(self) -> "CommandRequest":
        """Verifica que `payload` contenga parámetros válidos para cada `action`.

        Returns:
            La misma instancia `CommandRequest` si la combinación acción/payload es válida.

        Raises:
            ValueError: Si faltan claves obligatorias o contienen valores no permitidos.
        """
        if self.action == CommandAction.SET_MODE:
            raw_mode = self.payload.get("mode")
            if raw_mode not in {m.value for m in OperationalMode}:
                allowed = [m.value for m in OperationalMode]
                raise ValueError(f"SET_MODE requiere payload.mode en {allowed}.")

        elif self.action == CommandAction.INJECT_FAULT:
            raw_fault = self.payload.get("fault")
            if raw_fault not in {f.value for f in FaultType}:
                allowed = [f.value for f in FaultType]
                raise ValueError(f"INJECT_FAULT requiere payload.fault en {allowed}.")

        return self


class CommandMessage(BaseModel):
    """Mensaje MQTT publicado por el backend en `planta/{device_id}/commands` (QoS 2)."""

    command_id: str = Field(..., description="ID único trazable del comando (ej. cmd-9f82c1)")
    action: CommandAction = Field(..., description="Acción que debe ejecutar el ESP32")
    payload: dict[str, Any] = Field(default_factory=dict, description="Argumentos del comando")
    issued_at: datetime = Field(..., description="Fecha/hora UTC de emisión del comando")


class CommandAckPayload(BaseModel):
    """Confirmación publicada por el ESP32 en `planta/{device_id}/ack` (QoS 1)."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    command_id: str = Field(..., min_length=3, max_length=64)
    device_id: str = Field(..., min_length=3, max_length=64, pattern=r"^[a-z0-9-]+$")
    action: CommandAction
    status: str = Field(..., min_length=2, max_length=32, description="Ej. APPLIED")
    timestamp: datetime


# ==============================================================================
# 2. Esquemas de Salida HTTP/REST (Respuestas de FastAPI hacia Dashboard/Clientes)
# ==============================================================================


class HealthRead(BaseModel):
    """Respuesta del endpoint `GET /api/v1/health`."""

    status: str
    database_ok: bool
    mqtt_connected: bool
    timestamp: datetime


class DeviceRead(BaseModel):
    """Resumen de estado actual de un activo para `GET /api/v1/devices`."""

    device_id: str
    firmware_version: str
    state: ConnectionState
    mode: OperationalMode
    rssi_dbm: int | None = None
    last_temperature_c: float | None = None
    last_vibration_mm_s: float | None = None
    last_current_a: float | None = None
    last_voltage_v: float | None = None
    last_seen_at: datetime
    open_alerts_count: int = 0


class TelemetryRecordRead(BaseModel):
    """Registro histórico individual devuelto por `GET /api/v1/devices/{id}/telemetry`."""

    id: int
    device_id: str
    timestamp: datetime
    mode: OperationalMode
    rssi_dbm: int
    temperature_c: float
    vibration_mm_s: float
    current_a: float
    voltage_v: float


class AlertRead(BaseModel):
    """Representación de una alerta operativa para `GET /api/v1/alerts`."""

    id: int
    device_id: str
    alert_type: str
    severity: AlertSeverity
    metric_name: str
    metric_value: float
    threshold_value: float
    message: str
    status: AlertStatus
    created_at: datetime
    resolved_at: datetime | None = None


class RejectedPayloadRead(BaseModel):
    """Detalle de una trama MQTT rechazada por corrupción o violación de contrato."""

    id: int
    topic: str
    raw_payload: str
    reason: str
    received_at: datetime


class IngestionMetricsRead(BaseModel):
    """Indicadores de confiabilidad de ingesta para `GET /api/v1/metrics/ingestion`."""

    total_processed: int
    total_rejected: int
    total_received: int
    success_rate_pct: float
    recent_rejections: list[RejectedPayloadRead]


class CommandDispatchedRead(BaseModel):
    """Confirmación HTTP devuelta tras encolar un comando MQTT con QoS 2."""

    device_id: str
    topic: str
    qos: int = 2
    command: CommandMessage
