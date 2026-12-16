"""Simulador multi-nodo de activos eléctricos industriales basados en ESP32.

Simula tres dispositivos físicos independientes en planta, cada uno con su propia
sesión TCP/MQTT contra Eclipse Mosquitto:
1. `motor-bomba-01`: Motor trifásico de bombeo centrífugo.
2. `compresor-aire-02`: Compresor industrial de tornillo.
3. `tablero-dist-03`: Tablero eléctrico principal de distribución.

Mecanismos reales de MQTT demostrados en este módulo:
- **Last Will and Testament (LWT)**: registrado antes de `connect()` con `QoS 1` y
  `Retain=True`. Si el nodo sufre una caída abrupta (`SIMULATE_CRASH`), Mosquitto
  detecta la muerte del socket y publica automáticamente `state="OFFLINE"`.
- **Birth Message + Retained**: al conectar (`on_connect`), cada nodo publica
  `state="ONLINE"` con `QoS 1` y `Retain=True`.
- **Telemetría continua (`QoS 0`)**: lecturas cada ~1.5 s con fluctuación realista.
- **Comandos entrantes (`QoS 2`) + Confirmación (`ACK`, `QoS 1`)**: cambio de modo,
  inyección/reseteo de fallas y simulación de corte súbito de energía/red.
"""

import json
import logging
import random
import signal
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode

from app.config import Settings, get_settings
from app.schemas import (
    CommandAckPayload,
    CommandAction,
    CommandMessage,
    ConnectionState,
    DeviceStatus,
    FaultType,
    OperationalMode,
    TelemetryMetrics,
    TelemetryPayload,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class AssetProfile:
    """Perfil físico nominal de un activo eléctrico simulado en planta.

    Attributes:
        device_id: Identificador único del nodo ESP32.
        firmware_version: Versión de firmware reportada.
        base_temp_c: Temperatura nominal de trabajo (°C).
        base_vibration_mm_s: Vibración RMS nominal en operación sana (mm/s).
        base_current_a: Corriente eléctrica nominal bajo carga (A).
        base_voltage_v: Tensión eléctrica nominal de alimentación (V).
        base_rssi_dbm: Nivel promedio de señal Wi-Fi en ubicación del equipo (dBm).
    """

    device_id: str
    firmware_version: str
    base_temp_c: float
    base_vibration_mm_s: float
    base_current_a: float
    base_voltage_v: float
    base_rssi_dbm: int


DEFAULT_PLANT_PROFILES: tuple[AssetProfile, ...] = (
    AssetProfile(
        device_id="motor-bomba-01",
        firmware_version="1.2.0",
        base_temp_c=65.5,
        base_vibration_mm_s=2.2,
        base_current_a=14.8,
        base_voltage_v=220.0,
        base_rssi_dbm=-58,
    ),
    AssetProfile(
        device_id="compresor-aire-02",
        firmware_version="1.4.1",
        base_temp_c=69.0,
        base_vibration_mm_s=3.1,
        base_current_a=18.4,
        base_voltage_v=219.5,
        base_rssi_dbm=-64,
    ),
    AssetProfile(
        device_id="tablero-dist-03",
        firmware_version="2.0.0",
        base_temp_c=42.0,
        base_vibration_mm_s=0.15,
        base_current_a=19.6,
        base_voltage_v=220.8,
        base_rssi_dbm=-51,
    ),
)


class ESP32NodeSimulator:
    """Representa un microcontrolador ESP32 autónomo acoplado a un activo industrial."""

    def __init__(
        self,
        profile: AssetProfile,
        settings: Settings | None = None,
        publish_interval_s: float = 1.5,
        keepalive_s: int = 6,
        auto_reboot_delay_s: float | None = 16.0,
    ) -> None:
        """Inicializa el estado interno del nodo y configura su cliente MQTT.

        Nota sobre `keepalive_s=6`: en MQTT, el Broker espera `1.5 * keepalive`
        (~9 segundos) sin latidos antes de declarar muerto un nodo y disparar su
        mensaje Last Will (`OFFLINE`). Usar 6 s permite demostrar el LWT en vivo
        en pocos segundos durante una entrevista o prueba desde el Dashboard.

        Args:
            profile: Parámetros nominales del activo eléctrico.
            settings: Configuración de conexión al Broker MQTT.
            publish_interval_s: Segundos entre envíos consecutivos de telemetría.
            keepalive_s: Keepalive MQTT negociado con Mosquitto para detección LWT.
            auto_reboot_delay_s: Segundos tras un `SIMULATE_CRASH` para simular el
                reinicio automático por Watchdog del ESP32 (`None` desactiva reinicio).
        """
        self.profile = profile
        self.settings = settings or get_settings()
        self.publish_interval_s = publish_interval_s
        self.keepalive_s = keepalive_s
        self.auto_reboot_delay_s = auto_reboot_delay_s

        self.mode: OperationalMode = OperationalMode.NORMAL
        self.active_fault: FaultType | None = None
        self._corrupt_counter: int = 0

        self._prefix = self.settings.mqtt_topic_prefix
        self.telemetry_topic = f"{self._prefix}/{profile.device_id}/telemetry"
        self.status_topic = f"{self._prefix}/{profile.device_id}/status"
        self.commands_topic = f"{self._prefix}/{profile.device_id}/commands"
        self.ack_topic = f"{self._prefix}/{profile.device_id}/ack"

        self._stop_event = threading.Event()
        self._connected_event = threading.Event()
        self._crashed = threading.Event()
        self._publisher_thread: threading.Thread | None = None
        self._client = self._build_mqtt_client()

    def _build_mqtt_client(self) -> mqtt.Client:
        """Crea un cliente `paho-mqtt` nuevo con su Last Will (LWT) pre-registrado."""
        client = mqtt.Client(
            callback_api_version=CallbackAPIVersion.VERSION2,
            client_id=f"esp32-{self.profile.device_id}-{random.randint(1000, 9999)}",
        )
        client.reconnect_delay_set(min_delay=1, max_delay=15)

        # CRÍTICO EN MQTT: `will_set` SIEMPRE se configura ANTES de `connect()`.
        # Mosquitto guarda este "testamento" en su memoria y solo lo publica si la
        # conexión TCP muere sin haber enviado un paquete formal DISCONNECT.
        lwt_payload = DeviceStatus(
            device_id=self.profile.device_id,
            state=ConnectionState.OFFLINE,
            timestamp=datetime.now(UTC),
        ).model_dump_json()
        client.will_set(
            topic=self.status_topic,
            payload=lwt_payload,
            qos=1,
            retain=True,
        )

        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        return client

    def start(self) -> None:
        """Conecta el nodo ESP32 a Mosquitto e inicia el bucle de publicación."""
        self._stop_event.clear()
        self._crashed.clear()
        self._connect_client()

        self._publisher_thread = threading.Thread(
            target=self._telemetry_loop,
            name=f"sim-{self.profile.device_id}",
            daemon=True,
        )
        self._publisher_thread.start()

    def _connect_client(self) -> None:
        """Establece la sesión TCP con Mosquitto e inicia el hilo de red de Paho."""
        self._client.connect(
            self.settings.mqtt_host,
            self.settings.mqtt_port,
            keepalive=self.keepalive_s,
        )
        self._client.loop_start()

    def stop(self, graceful: bool = True) -> None:
        """Detiene el nodo simulado de forma controlada o abrupta.

        Args:
            graceful: Si es `True`, publica `OFFLINE` retenido y envía `DISCONNECT`
                limpio. Si es `False`, corta el socket de golpe para disparar LWT.
        """
        self._stop_event.set()
        if self._publisher_thread and self._publisher_thread.is_alive():
            self._publisher_thread.join(timeout=2.0)

        if graceful and not self._crashed.is_set():
            if self._connected_event.is_set():
                offline_msg = DeviceStatus(
                    device_id=self.profile.device_id,
                    state=ConnectionState.OFFLINE,
                    timestamp=datetime.now(UTC),
                ).model_dump_json()
                info = self._client.publish(
                    self.status_topic,
                    payload=offline_msg,
                    qos=1,
                    retain=True,
                )
                info.wait_for_publish(timeout=2.0)
            self._client.loop_stop()
            self._client.disconnect()
        elif not self._crashed.is_set():
            self._force_socket_crash()

        self._connected_event.clear()

    def wait_until_online(self, timeout: float = 5.0) -> bool:
        """Bloquea hasta que el nodo haya confirmado conexión con Mosquitto."""
        return self._connected_event.wait(timeout=timeout)

    def _force_socket_crash(self) -> None:
        """Simula pérdida súbita de energía cerrando el socket TCP sin `DISCONNECT`.

        Al destruir el socket crudo directamente y detener el hilo de Paho sin llamar
        `client.disconnect()`, Mosquitto deja de recibir paquetes `PINGREQ` y publica
        el Last Will (`OFFLINE`, `Retain=True`) a todos los suscriptores.
        """
        self._crashed.set()
        self._connected_event.clear()
        raw_sock = self._client.socket()
        if raw_sock is not None:
            try:
                raw_sock.close()
            except OSError:
                pass
        self._client.loop_stop()
        logger.warning(
            "[CRASH] '%s' perdió energía abruptamente (sin DISCONNECT). "
            "Mosquitto disparará su Last Will (OFFLINE) tras ~%.1f s.",
            self.profile.device_id,
            self.keepalive_s * 1.5,
        )

    def _schedule_watchdog_reboot(self) -> None:
        """Simula el Watchdog Timer (WDT) de un ESP32 real reiniciando tras un fallo."""
        if self.auto_reboot_delay_s is None:
            return

        def _reboot_worker() -> None:
            if self._stop_event.wait(timeout=self.auto_reboot_delay_s):
                return
            logger.info(
                "[WDT-REBOOT] '%s' reiniciando firmware tras caída...",
                self.profile.device_id,
            )
            self.active_fault = None
            self._client = self._build_mqtt_client()
            self._crashed.clear()
            try:
                self._connect_client()
            except OSError as exc:
                logger.error("Error al reconectar '%s': %s", self.profile.device_id, exc)

        threading.Thread(
            target=_reboot_worker,
            name=f"wdt-{self.profile.device_id}",
            daemon=True,
        ).start()

    # ==========================================================================
    # Generación de variables físicas y bucle periódico de telemetría
    # ==========================================================================

    def _telemetry_loop(self) -> None:
        """Publica telemetría continua con `QoS 0` mientras el nodo esté encendido."""
        while not self._stop_event.is_set():
            if self._connected_event.is_set() and not self._crashed.is_set():
                raw_payload = self._build_next_telemetry_payload()
                self._client.publish(
                    self.telemetry_topic,
                    payload=raw_payload,
                    qos=0,
                    retain=False,
                )
            self._stop_event.wait(timeout=self.publish_interval_s)

    def _build_next_telemetry_payload(self) -> str:
        """Genera la siguiente trama JSON de telemetría (sana, con falla o corrupta)."""
        if self.active_fault == FaultType.CORRUPT_PAYLOAD:
            self._corrupt_counter += 1
            if self._corrupt_counter % 2 == 1:
                # Caso 1: JSON truncado por interferencia electromagnética en UART/Wi-Fi
                return f'{{"device_id": "{self.profile.device_id}", "metrics": {{CORRUPT_EMI'
            # Caso 2: JSON sintácticamente válido pero con lectura física imposible
            return json.dumps(
                {
                    "device_id": self.profile.device_id,
                    "firmware_version": self.profile.firmware_version,
                    "timestamp": datetime.now(UTC).isoformat(),
                    "mode": self.mode.value,
                    "rssi_dbm": -65,
                    "metrics": {
                        "temperature_c": 985.0,
                        "vibration_mm_s": -12.4,
                        "current_a": 15.0,
                        "voltage_v": 220.0,
                    },
                }
            )

        p = self.profile
        # En mantenimiento simulamos equipo operando en vacío / carga reducida
        load_factor = 0.75 if self.mode == OperationalMode.MAINTENANCE else 1.0

        temp_c = (p.base_temp_c * load_factor) + random.gauss(0.0, 0.6)
        vib_mm_s = max(0.05, (p.base_vibration_mm_s * load_factor) + random.gauss(0.0, 0.12))
        curr_a = max(0.5, (p.base_current_a * load_factor) + random.gauss(0.0, 0.35))
        volt_v = p.base_voltage_v + random.gauss(0.0, 1.1)
        rssi = max(-105, min(-25, p.base_rssi_dbm + random.randint(-2, 2)))

        if self.active_fault == FaultType.OVERHEAT:
            temp_c = 96.5 + random.gauss(0.0, 1.2)
            curr_a = p.base_current_a * 1.25 + random.gauss(0.0, 0.4)
        elif self.active_fault == FaultType.HIGH_VIBRATION:
            vib_mm_s = 8.6 + random.gauss(0.0, 0.35)

        payload = TelemetryPayload(
            device_id=p.device_id,
            firmware_version=p.firmware_version,
            timestamp=datetime.now(UTC),
            mode=self.mode,
            rssi_dbm=rssi,
            metrics=TelemetryMetrics(
                temperature_c=round(temp_c, 2),
                vibration_mm_s=round(vib_mm_s, 2),
                current_a=round(curr_a, 2),
                voltage_v=round(volt_v, 2),
            ),
        )
        return payload.model_dump_json()

    # ==========================================================================
    # Callbacks MQTT del nodo ESP32
    # ==========================================================================

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: ReasonCode,
        properties: Properties | None,
    ) -> None:
        """Suscribe a comandos (`QoS 2`) y anuncia estado `ONLINE` (`Retain=True`)."""
        if reason_code.is_failure:
            logger.error("[%s] Falló conexión MQTT: %s", self.profile.device_id, reason_code)
            return

        client.subscribe(self.commands_topic, qos=2)

        online_status = DeviceStatus(
            device_id=self.profile.device_id,
            state=ConnectionState.ONLINE,
            timestamp=datetime.now(UTC),
        ).model_dump_json()
        client.publish(self.status_topic, payload=online_status, qos=1, retain=True)

        self._connected_event.set()
        logger.info("[%s] Conectado y anunciado ONLINE (Retain=True)", self.profile.device_id)

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.DisconnectFlags,
        reason_code: ReasonCode,
        properties: Properties | None,
    ) -> None:
        """Limpia bandera de estado conectado cuando cae el enlace."""
        self._connected_event.clear()

    def _on_message(
        self,
        client: mqtt.Client,
        userdata: Any,
        msg: mqtt.MQTTMessage,
    ) -> None:
        """Ejecuta comandos operativos recibidos en `planta/{id}/commands` (`QoS 2`)."""
        try:
            cmd = CommandMessage.model_validate_json(msg.payload.decode("utf-8"))
        except Exception as exc:
            logger.warning("[%s] Comando inválido ignorado: %s", self.profile.device_id, exc)
            return

        logger.info(
            "[%s] Comando QoS %s recibido: id=%s action=%s payload=%s",
            self.profile.device_id,
            msg.qos,
            cmd.command_id,
            cmd.action.value,
            cmd.payload,
        )

        if cmd.action == CommandAction.SET_MODE:
            self.mode = OperationalMode(cmd.payload["mode"])
            self._send_ack(cmd, status="APPLIED")

        elif cmd.action == CommandAction.INJECT_FAULT:
            self.active_fault = FaultType(cmd.payload["fault"])
            self._send_ack(cmd, status=f"FAULT_{self.active_fault.value}_ACTIVE")

        elif cmd.action == CommandAction.RESET_FAULT:
            self.active_fault = None
            self.mode = OperationalMode.NORMAL
            self._send_ack(cmd, status="NOMINAL_RESTORED")

        elif cmd.action == CommandAction.SIMULATE_CRASH:
            self._send_ack(cmd, status="SIMULATING_POWER_LOSS")
            # Ejecutamos el corte abrupto en un hilo separado para no bloquear el
            # propio callback `on_message` mientras cierra `loop_stop()`.
            threading.Thread(
                target=self._trigger_crash_and_optional_reboot,
                daemon=True,
            ).start()

    def _trigger_crash_and_optional_reboot(self) -> None:
        """Espera un instante para que salga el ACK y destruye el socket TCP."""
        time.sleep(0.15)
        self._force_socket_crash()
        self._schedule_watchdog_reboot()

    def _send_ack(self, cmd: CommandMessage, status: str) -> None:
        """Publica confirmación de ejecución del comando en `planta/{id}/ack` (`QoS 1`)."""
        ack = CommandAckPayload(
            command_id=cmd.command_id,
            device_id=self.profile.device_id,
            action=cmd.action,
            status=status,
            timestamp=datetime.now(UTC),
        )
        self._client.publish(
            self.ack_topic,
            payload=ack.model_dump_json(),
            qos=1,
            retain=False,
        )


class PlantSimulator:
    """Orquestador de la flota completa de activos ESP32 simulados en planta."""

    def __init__(
        self,
        profiles: tuple[AssetProfile, ...] = DEFAULT_PLANT_PROFILES,
        settings: Settings | None = None,
        publish_interval_s: float = 1.5,
        keepalive_s: int = 6,
        auto_reboot_delay_s: float | None = 16.0,
    ) -> None:
        """Crea los simuladores individuales para cada activo configurado."""
        self.nodes: dict[str, ESP32NodeSimulator] = {
            profile.device_id: ESP32NodeSimulator(
                profile=profile,
                settings=settings,
                publish_interval_s=publish_interval_s,
                keepalive_s=keepalive_s,
                auto_reboot_delay_s=auto_reboot_delay_s,
            )
            for profile in profiles
        }

    def start_all(self) -> None:
        """Enciende y conecta todos los nodos ESP32 de la planta."""
        for node in self.nodes.values():
            node.start()

    def wait_all_online(self, timeout: float = 5.0) -> bool:
        """Verifica que todos los nodos hayan reportado conexión exitosa."""
        return all(node.wait_until_online(timeout=timeout) for node in self.nodes.values())

    def stop_all(self, graceful: bool = True) -> None:
        """Apaga todos los nodos de la flota simulada."""
        for node in self.nodes.values():
            node.stop(graceful=graceful)


def main() -> None:
    """Punto de entrada CLI para ejecutar los 3 nodos ESP32 en una terminal dedicada."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
    )
    fleet = PlantSimulator()
    stop_signal = threading.Event()

    def _handle_sigint(signum: int, frame: Any) -> None:
        logger.info("Señal de apagado recibida. Desconectando flota ESP32 limpiamente...")
        stop_signal.set()

    signal.signal(signal.SIGINT, _handle_sigint)
    signal.signal(signal.SIGTERM, _handle_sigint)

    logger.info("Iniciando flota simulada de 3 activos industriales ESP32...")
    fleet.start_all()
    if fleet.wait_all_online(timeout=5.0):
        logger.info("Flota activa publicando telemetría cada 1.5 s. Presiona Ctrl+C para salir.")

    try:
        while not stop_signal.is_set():
            stop_signal.wait(timeout=0.5)
    finally:
        fleet.stop_all(graceful=True)


if __name__ == "__main__":
    main()
