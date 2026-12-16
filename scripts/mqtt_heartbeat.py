"""Fase 1: Prueba de humo (Smoke Test) del primer latido MQTT contra Mosquitto.

Este script verifica de punta a punta el ciclo Publish/Subscribe usando paho-mqtt v2:
1. Abre conexión TCP contra el Broker local Eclipse Mosquitto (127.0.0.1:1883).
2. Al recibir el paquete CONNACK (`on_connect`), se suscribe al topic de prueba.
3. Espera confirmación de suscripción (`on_subscribe` / paquete SUBACK) para evitar
   condiciones de carrera (publicar antes de estar suscrito).
4. Publica un payload JSON con QoS 1 y verifica su recepción en `on_message`.
"""

import json
import threading
from typing import Any

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode

BROKER_HOST: str = "127.0.0.1"
BROKER_PORT: int = 1883
KEEPALIVE_SECONDS: int = 60
TEST_TOPIC: str = "planta/motor-bomba-01/heartbeat"

# Eventos de sincronización entre el hilo principal y el hilo de red de paho-mqtt
subscribed_event = threading.Event()
received_event = threading.Event()


def on_connect(
    client: mqtt.Client,
    userdata: Any,
    flags: mqtt.ConnectFlags,
    reason_code: ReasonCode,
    properties: Properties | None,
) -> None:
    """Callback ejecutado cuando el Broker responde con el paquete CONNACK.

    Suscribirse dentro de `on_connect` (y no afuera) es una buena práctica crítica
    en IoT: si la red cae y el cliente se reconecta automáticamente, recupera sus
    suscripciones sin perder mensajes futuros.

    Args:
        client: Instancia activa del cliente MQTT.
        userdata: Contexto opcional definido por el usuario.
        flags: Banderas de sesión devueltas por el Broker (ej. `session_present`).
        reason_code: Código de resultado de conexión (`0` / `Success` si fue exitosa).
        properties: Propiedades MQTT v5 (o `None` en MQTT v3.1.1).
    """
    if reason_code.is_failure:
        print(f"[ERROR] El Broker rechazó la conexión: {reason_code}")
        return

    print(f"[CONNACK] Conectado a Mosquitto ({BROKER_HOST}:{BROKER_PORT}) -> {reason_code}")
    client.subscribe(TEST_TOPIC, qos=1)


def on_subscribe(
    client: mqtt.Client,
    userdata: Any,
    mid: int,
    reason_code_list: list[ReasonCode],
    properties: Properties | None,
) -> None:
    """Callback ejecutado cuando el Broker confirma la suscripción con SUBACK.

    Args:
        client: Instancia activa del cliente MQTT.
        userdata: Contexto opcional definido por el usuario.
        mid: Identificador interno del mensaje (Message ID) de suscripción.
        reason_code_list: Lista de QoS otorgados por el Broker para cada topic.
        properties: Propiedades MQTT v5 (o `None` en MQTT v3.1.1).
    """
    granted_qos = [str(rc) for rc in reason_code_list]
    print(f"[SUBACK] Suscripción activa en '{TEST_TOPIC}' (mid={mid}, otorgado={granted_qos})")
    subscribed_event.set()


def on_message(
    client: mqtt.Client,
    userdata: Any,
    msg: mqtt.MQTTMessage,
) -> None:
    """Callback ejecutado cada vez que llega un paquete PUBLISH desde el Broker.

    Args:
        client: Instancia activa del cliente MQTT.
        userdata: Contexto opcional definido por el usuario.
        msg: Objeto MQTTMessage con `topic`, `payload` (bytes), `qos` y `retain`.
    """
    # En MQTT el payload viaja siempre como bytes crudos (`bytes`), por lo que
    # debemos decodificarlo explícitamente en UTF-8 antes de parsearlo.
    decoded_payload = msg.payload.decode("utf-8")
    print(
        f"[SUB] Mensaje recibido | topic='{msg.topic}' | "
        f"qos={msg.qos} | retain={msg.retain} | payload={decoded_payload}"
    )
    received_event.set()


def run_heartbeat_test() -> None:
    """Ejecuta de principio a fin la prueba de conexión, publicación y recepción MQTT.

    Raises:
        TimeoutError: Si el Broker no confirma la suscripción o la entrega del mensaje.
    """
    # CallbackAPIVersion.VERSION2 es obligatorio en paho-mqtt >= 2.0 y unifica
    # las firmas de callbacks con códigos ReasonCode tipados.
    client = mqtt.Client(
        callback_api_version=CallbackAPIVersion.VERSION2,
        client_id="pulse-iot-phase1-smoke-test",
    )
    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message

    client.connect(BROKER_HOST, BROKER_PORT, keepalive=KEEPALIVE_SECONDS)

    # `loop_start()` levanta un hilo en segundo plano (daemon thread) que gestiona
    # el socket TCP, los paquetes PINGREQ/PINGRESP (keepalive) y la reconexión,
    # dejando libre el hilo principal (fundamental cuando lo integremos con FastAPI).
    client.loop_start()

    try:
        if not subscribed_event.wait(timeout=5.0):
            raise TimeoutError("Tiempo agotado esperando confirmación SUBACK de Mosquitto.")

        payload_dict = {
            "device_id": "motor-bomba-01",
            "status": "FIRST_HEARTBEAT_OK",
            "protocol": "MQTT v3.1.1",
        }
        payload_json = json.dumps(payload_dict)

        print(f"[PUB] Publicando en '{TEST_TOPIC}' (QoS 1) -> {payload_json}")
        publish_info = client.publish(TEST_TOPIC, payload=payload_json, qos=1)
        # `wait_for_publish()` espera el paquete PUBACK del Broker (garantía QoS 1)
        publish_info.wait_for_publish(timeout=5.0)

        if not received_event.wait(timeout=5.0):
            raise TimeoutError("No se recibió el mensaje desde el Broker en 5 segundos.")

        print("[OK] ¡Primer latido MQTT completado! Ciclo Publish/Subscribe verificado.")
    finally:
        # Cierre limpio: detiene el hilo de red y envía paquete DISCONNECT formal
        # (para que el Broker sepa que NO fue una caída abrupta de red).
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    run_heartbeat_test()
