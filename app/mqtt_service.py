"""Servicio MQTT del Backend: suscripción con comodines (+) y comandos Downlink (QoS 2).

Responsabilidades arquitectónicas de este módulo:
1. Mantener una conexión persistente y auto-reconectable contra Eclipse Mosquitto.
2. Suscribirse usando el comodín de un nivel (`+`) únicamente a los canales Uplink:
   - `{prefix}/+/telemetry` (QoS 0)
   - `{prefix}/+/status`    (QoS 1)
   - `{prefix}/+/ack`       (QoS 1)
   Nota de diseño: NO usamos `{prefix}/#` porque eso haría que el propio servidor
   recibiera de rebote los comandos Downlink que él mismo publica en `.../commands`.
3. Aislar errores de decodificación o validación Pydantic dentro de `_on_message`
   para que una trama corrupta jamás tumbe el hilo de red del servidor.
4. Despachar comandos operativos hacia los nodos con `QoS 2` (*Exactly Once*).
"""

import logging
import threading
from collections import deque
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode
from pydantic import ValidationError

from app.config import Settings, get_settings
from app.database import DatabaseManager
from app.processor import TelemetryProcessor
from app.schemas import (
    CommandAckPayload,
    CommandMessage,
    CommandRequest,
    DeviceStatus,
    TelemetryPayload,
)

logger = logging.getLogger(__name__)


class MQTTService:
    """Cliente MQTT empresarial del servidor para ingesta de telemetría y control."""

    def __init__(
        self,
        db: DatabaseManager,
        processor: TelemetryProcessor,
        settings: Settings | None = None,
        client_id: str | None = None,
    ) -> None:
        """Configura el cliente `paho-mqtt` v2, sus callbacks y políticas de reconexión.

        Args:
            db: Gestor SQLite para estados, telemetría y registro de tramas rechazadas.
            processor: Motor de media móvil y reglas de alerta.
            settings: Configuración tipada (host, puerto, prefijo de topics).
            client_id: Identificador MQTT opcional (por defecto genera uno único).
        """
        self.db = db
        self.processor = processor
        self.settings = settings or get_settings()

        resolved_id = client_id or f"pulse-iot-backend-{uuid4().hex[:6]}"
        self._client = mqtt.Client(
            callback_api_version=CallbackAPIVersion.VERSION2,
            client_id=resolved_id,
        )
        # Reconexión exponencial automática (1 s -> 2 s -> 4 s ... hasta 30 s máx.)
        self._client.reconnect_delay_set(min_delay=1, max_delay=30)

        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_subscribe = self._on_subscribe
        self._client.on_message = self._on_message

        self._connected_event = threading.Event()
        self._subscribed_event = threading.Event()
        self._recent_acks: deque[CommandAckPayload] = deque(maxlen=50)

    @property
    def is_connected(self) -> bool:
        """Indica si la sesión TCP/MQTT contra Mosquitto se encuentra activa."""
        return self._connected_event.is_set()

    @property
    def recent_acks(self) -> list[CommandAckPayload]:
        """Devuelve la lista reciente de confirmaciones `ACK` enviadas por los nodos."""
        return list(self._recent_acks)

    def start(self) -> None:
        """Abre conexión con Mosquitto y arranca el hilo de red en segundo plano.

        Si Mosquitto aún no estuviera disponible al iniciar FastAPI, utiliza
        `connect_async` para reintentar en segundo plano sin abortar el arranque HTTP.
        """
        host = self.settings.mqtt_host
        port = self.settings.mqtt_port
        keepalive = self.settings.mqtt_keepalive

        try:
            self._client.connect(host, port, keepalive=keepalive)
        except OSError as exc:
            logger.warning(
                "Mosquitto no disponible en %s:%s al arrancar (%s). "
                "Activando reconexión automática en segundo plano.",
                host,
                port,
                exc,
            )
            self._client.connect_async(host, port, keepalive=keepalive)

        self._client.loop_start()

    def stop(self) -> None:
        """Detiene limpiamente el hilo de red y envía paquete formal `DISCONNECT`."""
        self._client.loop_stop()
        if self._connected_event.is_set():
            self._client.disconnect()
        self._connected_event.clear()
        self._subscribed_event.clear()

    def wait_until_ready(self, timeout: float = 5.0) -> bool:
        """Espera hasta que la conexión y las suscripciones con comodín estén activas.

        Args:
            timeout: Tiempo máximo de espera en segundos.

        Returns:
            `True` si el Broker confirmó `CONNACK` y `SUBACK` dentro del tiempo límite.
        """
        return self._connected_event.wait(timeout) and self._subscribed_event.wait(timeout)

    def publish_command(
        self,
        device_id: str,
        request: CommandRequest,
        wait_ack: bool = True,
    ) -> CommandMessage:
        """Construye y publica una orden operativa hacia un nodo ESP32 usando `QoS 2`.

        `QoS 2` (*Exactly Once*) ejecuta un apretón de manos de 4 pasos entre cliente
        y Broker (`PUBLISH -> PUBREC -> PUBREL -> PUBCOMP`), garantizando que una orden
        crítica no se pierda ni tampoco se ejecute dos veces por reintentos de red.

        Args:
            device_id: Identificador del activo destino (ej. `motor-bomba-01`).
            request: Comando previamente validado por Pydantic.
            wait_ack: Si es `True`, espera confirmación del Broker de salida QoS 2.

        Returns:
            Objeto `CommandMessage` con su `command_id` y marca `issued_at`.

        Raises:
            RuntimeError: Si el Broker MQTT está desconectado o falla el envío.
        """
        if not self.is_connected:
            raise RuntimeError("No hay conexión activa con el Broker MQTT Mosquitto.")

        command = CommandMessage(
            command_id=f"cmd-{uuid4().hex[:8]}",
            action=request.action,
            payload=request.payload,
            issued_at=datetime.now(UTC),
        )
        topic = f"{self.settings.mqtt_topic_prefix}/{device_id}/commands"
        payload_json = command.model_dump_json()

        info = self._client.publish(topic, payload=payload_json, qos=2, retain=False)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"Error al publicar comando MQTT (rc={info.rc}).")

        if wait_ack:
            info.wait_for_publish(timeout=5.0)

        logger.info(
            "Comando QoS 2 enviado a '%s': id=%s action=%s",
            topic,
            command.command_id,
            command.action.value,
        )
        return command

    # ==========================================================================
    # Callbacks internos ejecutados por el hilo de red de paho-mqtt
    # ==========================================================================

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: ReasonCode,
        properties: Properties | None,
    ) -> None:
        """Suscribe a todos los canales Uplink usando comodín `+` al conectar."""
        if reason_code.is_failure:
            logger.error("Mosquitto rechazó la conexión del backend: %s", reason_code)
            self._connected_event.clear()
            return

        self._connected_event.set()
        prefix = self.settings.mqtt_topic_prefix
        subscriptions: list[tuple[str, int]] = [
            (f"{prefix}/+/telemetry", 0),
            (f"{prefix}/+/status", 1),
            (f"{prefix}/+/ack", 1),
        ]
        client.subscribe(subscriptions)
        logger.info("Backend conectado a Mosquitto. Suscribiendo a %s", subscriptions)

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.DisconnectFlags,
        reason_code: ReasonCode,
        properties: Properties | None,
    ) -> None:
        """Actualiza el estado interno de salud cuando cae o se cierra la sesión MQTT."""
        self._connected_event.clear()
        self._subscribed_event.clear()
        logger.warning("Sesión MQTT desconectada (motivo: %s)", reason_code)

    def _on_subscribe(
        self,
        client: mqtt.Client,
        userdata: Any,
        mid: int,
        reason_code_list: list[ReasonCode],
        properties: Properties | None,
    ) -> None:
        """Marca el servicio como listo tras recibir `SUBACK` de Mosquitto."""
        self._subscribed_event.set()
        logger.debug("Confirmación SUBACK recibida (mid=%s)", mid)

    def _on_message(
        self,
        client: mqtt.Client,
        userdata: Any,
        msg: mqtt.MQTTMessage,
    ) -> None:
        """Enrutador central y blindado para todos los paquetes Uplink entrantes.

        Cualquier error de formato UTF-8, JSON truncado, campo fuera de rango físico
        o inconsistencia entre el `device_id` del topic y del JSON queda capturado y
        registrado en la tabla `rejected_payloads`, protegiendo al hilo consumidor.
        """
        try:
            self._dispatch_message(msg.topic, msg.payload)
        except Exception as exc:  # pragma: no cover - red de seguridad final del hilo
            logger.exception("Error inesperado procesando topic '%s': %s", msg.topic, exc)

    def _dispatch_message(self, topic: str, raw_bytes: bytes) -> None:
        """Decodifica, valida el contrato según el canal y delega el procesamiento.

        Args:
            topic: Ruta completa MQTT (ej. `planta/motor-bomba-01/telemetry`).
            raw_bytes: Bytes crudos recibidos en el paquete `PUBLISH`.
        """
        try:
            raw_text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            fallback_preview = raw_bytes.decode("utf-8", errors="replace")
            self.db.record_rejected_payload(
                topic=topic,
                raw_payload=fallback_preview,
                reason=f"Bytes no válidos en UTF-8: {exc}",
            )
            return

        parts = topic.split("/")
        if len(parts) != 3 or parts[0] != self.settings.mqtt_topic_prefix:
            self.db.record_rejected_payload(
                topic=topic,
                raw_payload=raw_text,
                reason=f"Estructura de topic inválida: '{topic}'",
            )
            return

        _, topic_device_id, channel = parts

        try:
            if channel == "telemetry":
                telemetry = TelemetryPayload.model_validate_json(raw_text)
                self._ensure_matching_device(topic_device_id, telemetry.device_id)
                self.processor.process_telemetry(telemetry)

            elif channel == "status":
                # En la especificación MQTT, un payload vacío (0 bytes) en un topic
                # retenido indica borrado administrativo del Retained Message.
                if not raw_text:
                    return
                status = DeviceStatus.model_validate_json(raw_text)
                self._ensure_matching_device(topic_device_id, status.device_id)
                self.db.upsert_device_status(status)

            elif channel == "ack":
                ack = CommandAckPayload.model_validate_json(raw_text)
                self._ensure_matching_device(topic_device_id, ack.device_id)
                self._recent_acks.append(ack)
                logger.info(
                    "ACK recibido de '%s' para comando %s (%s)",
                    ack.device_id,
                    ack.command_id,
                    ack.status,
                )
            else:
                self.db.record_rejected_payload(
                    topic=topic,
                    raw_payload=raw_text,
                    reason=f"Canal desconocido '{channel}'",
                )

        except ValidationError as exc:
            first_err = exc.errors()[0]
            loc = ".".join(str(part) for part in first_err["loc"])
            reason = f"{loc}: {first_err['msg']}" if loc else first_err["msg"]
            logger.warning("Trama rechazada en '%s' -> %s", topic, reason)
            self.db.record_rejected_payload(
                topic=topic,
                raw_payload=raw_text,
                reason=reason,
            )
        except ValueError as exc:
            logger.warning("Inconsistencia detectada en '%s' -> %s", topic, exc)
            self.db.record_rejected_payload(
                topic=topic,
                raw_payload=raw_text,
                reason=str(exc),
            )

    @staticmethod
    def _ensure_matching_device(topic_device_id: str, payload_device_id: str) -> None:
        """Verifica que el `device_id` de la ruta MQTT coincida con el del JSON.

        Previene errores sutiles de firmware (ej. copiar/pegar código C++ en un ESP32
        publicando en el topic de la bomba pero con `device_id` del compresor).

        Raises:
            ValueError: Si los identificadores del topic y del payload no coinciden.
        """
        if topic_device_id != payload_device_id:
            raise ValueError(
                f"Discrepancia device_id: topic='{topic_device_id}' vs "
                f"payload='{payload_device_id}'"
            )
