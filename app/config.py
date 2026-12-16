"""Configuración centralizada y tipada del sistema Pulse-IoT.

Utiliza `pydantic-settings` para leer variables desde el archivo `.env` (o desde
variables de entorno del sistema operativo) y validarlas con tipos estrictos al
arrancar la aplicación. Si alguien configura un puerto inválido (ej. texto en vez
de número), el sistema falla temprano con un mensaje claro antes de abrir sockets.
"""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Parámetros operativos de red, base de datos y reglas de ingeniería eléctrica.

    Attributes:
        mqtt_host: Dirección IP o hostname del Broker Eclipse Mosquitto.
        mqtt_port: Puerto TCP del Broker MQTT (estándar sin TLS: 1883).
        mqtt_keepalive: Intervalo máximo en segundos entre paquetes de control/PINGREQ.
        mqtt_topic_prefix: Prefijo raíz de la jerarquía de topics de planta.
        api_host: Interfaz de red donde escucha el servidor FastAPI.
        api_port: Puerto HTTP donde escucha FastAPI.
        api_url: URL base consumida por el Dashboard en Streamlit.
        db_path: Ruta al archivo de base de datos local SQLite.
        moving_average_window: Cantidad de muestras consecutivas para suavizar picos
            aislados de ruido eléctrico/mecánico antes de evaluar alertas.
        temp_warning_c: Umbral de advertencia térmica en grados Celsius (°C).
        temp_critical_c: Umbral crítico térmico en grados Celsius (°C).
        vibration_warning_mm_s: Umbral de advertencia de vibración RMS (mm/s),
            inspirado en criterios ISO 10816-3 para maquinaria rotativa industrial.
        vibration_critical_mm_s: Umbral crítico de vibración RMS (mm/s) donde existe
            riesgo de daño en rodamientos o desalineación severa.
        current_warning_a: Umbral de advertencia por sobrecorriente en amperios (A).
        current_critical_a: Umbral crítico por sobrecarga eléctrica en amperios (A).
        voltage_min_warning_v: Límite inferior aceptable de tensión de línea (-10% de 220 V).
        voltage_max_warning_v: Límite superior aceptable de tensión de línea (+10% de 220 V).
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- Red MQTT (Broker Mosquitto) ---
    mqtt_host: str = Field(default="127.0.0.1", description="Host del Broker MQTT")
    mqtt_port: int = Field(default=1883, ge=1, le=65535, description="Puerto TCP de Mosquitto")
    mqtt_keepalive: int = Field(default=60, ge=5, le=3600, description="Keepalive MQTT (s)")
    mqtt_topic_prefix: str = Field(default="planta", min_length=1, description="Raíz de topics")

    # --- Servidor Backend HTTP/REST (FastAPI) ---
    api_host: str = Field(default="127.0.0.1", description="Host de escucha HTTP")
    api_port: int = Field(default=8000, ge=1, le=65535, description="Puerto HTTP de FastAPI")
    api_url: str = Field(default="http://127.0.0.1:8000", description="URL base de la API REST")

    # --- Persistencia SQLite ---
    db_path: str = Field(default="pulse_iot.db", description="Ruta del archivo SQLite")

    # --- Procesamiento de Señal y Umbrales Industriales ---
    moving_average_window: int = Field(
        default=3,
        ge=1,
        le=20,
        description="Tamaño de ventana para media móvil corta anti-ruido",
    )
    temp_warning_c: float = 75.0
    temp_critical_c: float = 90.0
    vibration_warning_mm_s: float = 4.5
    vibration_critical_mm_s: float = 7.1
    current_warning_a: float = 22.0
    current_critical_a: float = 28.0
    voltage_min_warning_v: float = 198.0
    voltage_max_warning_v: float = 242.0


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Devuelve una instancia única (singleton en caché) de la configuración.

    Usar `@lru_cache` evita releer el archivo `.env` del disco en cada mensaje MQTT
    o petición HTTP, manteniendo facilidad para inyectar configuraciones de prueba.

    Returns:
        Objeto `Settings` validado y listo para usar en cualquier módulo.
    """
    return Settings()
