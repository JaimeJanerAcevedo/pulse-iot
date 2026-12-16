"""Aplicación principal FastAPI: puente entre el ecosistema MQTT y clientes HTTP/REST.

Integra en un único proceso Python:
- Ciclo de vida (`lifespan`): inicializa SQLite (modo WAL) y arranca el hilo consumidor
  de `MQTTService` al levantar FastAPI, cerrando sockets limpiamente al apagar.
- API HTTP/REST (`/api/v1/...`): expone estado de salud, inventario de activos en vivo,
  series históricas de telemetría, gestión de alertas, métricas de calidad de ingesta
  y despacho bidireccional de comandos `QoS 2` hacia los nodos ESP32.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request, status

from app.config import Settings, get_settings
from app.database import DatabaseManager
from app.mqtt_service import MQTTService
from app.processor import TelemetryProcessor
from app.schemas import (
    AlertRead,
    AlertStatus,
    CommandDispatchedRead,
    CommandRequest,
    DeviceRead,
    HealthRead,
    IngestionMetricsRead,
    TelemetryRecordRead,
)

logger = logging.getLogger(__name__)


def get_db(request: Request) -> DatabaseManager:
    """Obtiene el gestor de base de datos registrado en el estado de FastAPI."""
    return request.app.state.db


def get_mqtt_service(request: Request) -> MQTTService:
    """Obtiene el servicio MQTT activo registrado en el estado de FastAPI."""
    return request.app.state.mqtt_service


DbDep = Annotated[DatabaseManager, Depends(get_db)]
MqttDep = Annotated[MQTTService, Depends(get_mqtt_service)]


def create_app(
    settings: Settings | None = None,
    start_mqtt: bool = True,
) -> FastAPI:
    """Fábrica de aplicaciones FastAPI (facilita tanto producción como pruebas Pytest).

    Args:
        settings: Configuración opcional (si es `None`, carga desde `.env`).
        start_mqtt: Si es `True`, abre conexión real con Mosquitto durante el `lifespan`.

    Returns:
        Instancia configurada de `FastAPI` con todas las rutas `/api/v1` registradas.
    """
    cfg = settings or get_settings()
    db = DatabaseManager(db_path=cfg.db_path)
    processor = TelemetryProcessor(db=db, settings=cfg)
    mqtt_service = MQTTService(db=db, processor=processor, settings=cfg)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        """Gestiona arranque y apagado ordenado de SQLite y del cliente MQTT."""
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
            datefmt="%H:%M:%S",
        )
        db.init_db()
        if start_mqtt:
            mqtt_service.start()
            logger.info("Servicio FastAPI + Ingesta MQTT iniciados.")
        try:
            yield
        finally:
            if start_mqtt:
                mqtt_service.stop()
                logger.info("Servicio MQTT detenido limpiamente.")

    application = FastAPI(
        title="Pulse-IoT Industrial Telemetry & Control API",
        description=(
            "Backend 100% Python para ingesta MQTT resiliente, análisis de señales "
            "eléctricas/mecánicas y control bidireccional QoS 2 de nodos ESP32."
        ),
        version="0.1.0",
        lifespan=lifespan,
    )

    application.state.settings = cfg
    application.state.db = db
    application.state.processor = processor
    application.state.mqtt_service = mqtt_service

    _register_routes(application)
    return application


def _register_routes(application: FastAPI) -> None:
    """Registra todos los endpoints HTTP/REST bajo el prefijo `/api/v1`."""

    @application.get(
        "/",
        tags=["Observabilidad"],
        summary="Punto de entrada informativo de la API Pulse-IoT",
    )
    def root_info() -> dict[str, str]:
        """Devuelve enlaces útiles cuando se abre la raíz HTTP en un navegador."""
        return {
            "service": "Pulse-IoT Industrial Telemetry & Control API",
            "docs_url": "/docs",
            "health_url": "/api/v1/health",
            "devices_url": "/api/v1/devices",
        }

    @application.get(
        "/api/v1/health",
        response_model=HealthRead,
        tags=["Observabilidad"],
        summary="Estado de salud de API, SQLite y Broker MQTT",
    )
    def get_health(db: DbDep, mqtt_service: MqttDep) -> HealthRead:
        """Reporta conectividad en vivo con SQLite y con Eclipse Mosquitto."""
        db_ok = db.check_health()
        mqtt_ok = mqtt_service.is_connected
        overall = "ok" if (db_ok and mqtt_ok) else "degraded"
        return HealthRead(
            status=overall,
            database_ok=db_ok,
            mqtt_connected=mqtt_ok,
            timestamp=datetime.now(UTC),
        )

    @application.get(
        "/api/v1/devices",
        response_model=list[DeviceRead],
        tags=["Dispositivos"],
        summary="Listado de activos industriales con estado y última lectura",
    )
    def list_devices(db: DbDep) -> list[DeviceRead]:
        """Devuelve todos los dispositivos conocidos, estado ONLINE/OFFLINE y alertas."""
        rows = db.list_devices()
        return [DeviceRead.model_validate(row) for row in rows]

    @application.get(
        "/api/v1/devices/{device_id}/telemetry",
        response_model=list[TelemetryRecordRead],
        tags=["Telemetría"],
        summary="Serie histórica reciente de un activo para graficación",
    )
    def get_device_telemetry(
        device_id: Annotated[str, Path(pattern=r"^[a-z0-9-]+$")],
        db: DbDep,
        limit: Annotated[int, Query(ge=1, le=500)] = 60,
    ) -> list[TelemetryRecordRead]:
        """Retorna las últimas `limit` lecturas del activo en orden cronológico."""
        if db.get_device(device_id) is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Dispositivo '{device_id}' no encontrado.",
            )
        rows = db.get_device_telemetry(device_id=device_id, limit=limit)
        return [TelemetryRecordRead.model_validate(row) for row in rows]

    @application.get(
        "/api/v1/alerts",
        response_model=list[AlertRead],
        tags=["Alertas"],
        summary="Consulta alertas operativas activas o históricas",
    )
    def list_alerts(
        db: DbDep,
        alert_status: Annotated[AlertStatus | None, Query(alias="status")] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ) -> list[AlertRead]:
        """Lista alertas filtradas opcionalmente por `?status=OPEN` o `?status=RESOLVED`."""
        rows = db.list_alerts(status=alert_status, limit=limit)
        return [AlertRead.model_validate(row) for row in rows]

    @application.patch(
        "/api/v1/alerts/{alert_id}/resolve",
        response_model=AlertRead,
        tags=["Alertas"],
        summary="Marca una alerta operativa como resuelta",
    )
    def resolve_alert(
        alert_id: Annotated[int, Path(ge=1)],
        db: DbDep,
    ) -> AlertRead:
        """Cierra una alerta existente registrando la marca de tiempo `resolved_at`."""
        updated = db.resolve_alert(alert_id=alert_id)
        if updated is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Alerta con id={alert_id} no existe.",
            )
        return AlertRead.model_validate(updated)

    @application.get(
        "/api/v1/metrics/ingestion",
        response_model=IngestionMetricsRead,
        tags=["Observabilidad"],
        summary="Indicadores de mensajes procesados, rechazados y tasa de éxito",
    )
    def get_ingestion_metrics(
        db: DbDep,
        recent_limit: Annotated[int, Query(ge=1, le=50)] = 10,
    ) -> IngestionMetricsRead:
        """Expone métricas de calidad de datos MQTT y los últimos rechazos capturados."""
        summary = db.get_ingestion_metrics(recent_limit=recent_limit)
        return IngestionMetricsRead.model_validate(summary)

    @application.post(
        "/api/v1/devices/{device_id}/commands",
        response_model=CommandDispatchedRead,
        tags=["Control Remoto"],
        summary="Despacha un comando operativo al nodo ESP32 vía MQTT QoS 2",
    )
    def send_device_command(
        device_id: Annotated[str, Path(pattern=r"^[a-z0-9-]+$")],
        command_req: CommandRequest,
        db: DbDep,
        mqtt_service: MqttDep,
        request: Request,
    ) -> CommandDispatchedRead:
        """Valida la orden HTTP y la publica en `planta/{device_id}/commands` con QoS 2."""
        if db.get_device(device_id) is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Dispositivo '{device_id}' no registrado.",
            )

        try:
            dispatched_cmd = mqtt_service.publish_command(
                device_id=device_id,
                request=command_req,
            )
        except RuntimeError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from exc

        prefix = request.app.state.settings.mqtt_topic_prefix
        return CommandDispatchedRead(
            device_id=device_id,
            topic=f"{prefix}/{device_id}/commands",
            qos=2,
            command=dispatched_cmd,
        )


app = create_app()
