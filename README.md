# Pulse-IoT — Sistema Industrial de Telemetría y Control Bidireccional

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![MQTT](https://img.shields.io/badge/MQTT-Eclipse_Mosquitto-3C5280?logo=eclipsemosquitto&logoColor=white)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
![Pydantic](https://img.shields.io/badge/Contratos-Pydantic_v2-E92063?logo=pydantic&logoColor=white)
![SQLite](https://img.shields.io/badge/Persistencia-SQLite_WAL-003B57?logo=sqlite&logoColor=white)
![Streamlit](https://img.shields.io/badge/Dashboard-Streamlit_%2B_Plotly-FF4B4B?logo=streamlit&logoColor=white)
![Code Style](https://img.shields.io/badge/Calidad-Pytest_%2B_Ruff-261230?logo=ruff&logoColor=white)

Plataforma **100% escrita en Python** para adquisición, validación, procesamiento de señales, almacenamiento concurrente y control remoto bidireccional de activos eléctricos industriales mediante **MQTT** y **HTTP/REST APIs**.

El sistema modela de extremo a extremo el ciclo de vida del dato IoT entre nodos basados en **ESP32** en planta y una arquitectura central resiliente capaz de filtrar ruido transitorio, aislar tramas corruptas sin interrumpir la ingesta y detectar caídas súbitas de energía mediante **Last Will and Testament (LWT)**.

---

## Tabla de Contenidos

1. [Arquitectura General y Flujo de Protocolos](#1-arquitectura-general-y-flujo-de-protocolos)
2. [Ciclo de Vida del Dato IoT (Secuencia MQTT + HTTP)](#2-ciclo-de-vida-del-dato-iot-secuencia-mqtt--http)
3. [Pipeline Interno de Ingesta y Filtrado de Señal](#3-pipeline-interno-de-ingesta-y-filtrado-de-señal)
4. [Contrato de Comunicación con Firmware (ESP32)](#4-contrato-de-comunicación-con-firmware-esp32)
5. [Dominio Industrial y Reglas Operativas](#5-dominio-industrial-y-reglas-operativas)
6. [Referencia de Endpoints HTTP/REST](#6-referencia-de-endpoints-httprest)
7. [Estructura del Repositorio](#7-estructura-del-repositorio)
8. [Instalación y Ejecución Local](#8-instalación-y-ejecución-local)
9. [Guía de Pruebas en Vivo, Pytest y Calidad de Código](#9-guía-de-pruebas-en-vivo-pytest-y-calidad-de-código)

---

## 1. Arquitectura General y Flujo de Protocolos

La solución separa explícitamente el **plano de comunicación de campo** (**MQTT Pub/Sub**, optimizado para baja latencia, bajo consumo de ancho de banda y detección de presencia) del **plano de consumo y operación** (**HTTP/REST**, estándar para interfaces visuales e integraciones externas):

```mermaid
flowchart LR
    subgraph Campo["Planta Industrial - Nodos ESP32"]
        N1["motor-bomba-01"]
        N2["compresor-aire-02"]
        N3["tablero-dist-03"]
    end

    BRK[("Broker MQTT (Mosquitto :1883)")]

    subgraph Backend["Servidor Backend Python (FastAPI + Worker MQTT)"]
        SUB["MQTTService (paho-mqtt v2)"]
        VAL["Contratos Pydantic v2"]
        PROC["TelemetryProcessor (Media Movil + Reglas)"]
        DB[("SQLite (Modo WAL)")]
        API["API HTTP/REST (/api/v1/...)"]
    end

    DASH["Dashboard SCADA en Vivo (Streamlit + Plotly)"]

    N1 -- "PUB telemetry (QoS 0) / status + LWT (QoS 1, Retain)" --> BRK
    N2 -- "PUB telemetry (QoS 0) / status + LWT (QoS 1, Retain)" --> BRK
    N3 -- "PUB telemetry (QoS 0) / status + LWT (QoS 1, Retain)" --> BRK
    BRK -- "SUB planta/+/telemetry, status, ack" --> SUB
    SUB --> VAL
    VAL -- "Trama valida" --> PROC
    PROC --> DB
    VAL -- "Trama corrupta (rejected_payloads)" --> DB
    DB <--> API
    API -- "HTTP GET /devices, /telemetry, /alerts, /metrics" --> DASH
    DASH -- "HTTP POST /commands y PATCH /resolve" --> API
    API -- "PUB planta/{id}/commands (QoS 2)" --> SUB
    SUB -- "Downlink QoS 2" --> BRK
    BRK -- "SUB commands (QoS 2)" --> N1
    BRK -- "SUB commands (QoS 2)" --> N2
    BRK -- "SUB commands (QoS 2)" --> N3
```

### Stack Tecnológico

| Capa | Tecnología | Responsabilidad en el sistema |
| :--- | :--- | :--- |
| **Broker MQTT** | **Eclipse Mosquitto** (`:1883`) | Enrutamiento Pub/Sub, retención de último estado (`Retain`) y disparo de `Last Will (LWT)`. |
| **Simulador de Campo** | **Python 3.11+ (`paho-mqtt` v2)** | Gemelo digital multi-hilo de 3 nodos ESP32 autónomos con inyección de fallas y corte TCP. |
| **Ingesta y Procesamiento** | **Python (`paho-mqtt` + `Pydantic v2`)** | Suscripción con comodín de un nivel (`+`), validación de rangos físicos y media móvil en $O(1)$. |
| **Persistencia** | **SQLite (`PRAGMA journal_mode=WAL`)** | Almacenamiento atómico concurrente de estado actual, series temporales, alertas y rechazos. |
| **API de Servicio** | **FastAPI + Uvicorn** | Gestión de ciclo de vida (`lifespan`), exposición de telemetría/métricas y despacho `QoS 2`. |
| **Visualización y Mando** | **Streamlit + Plotly + httpx** | Consola interactiva 100% Python con refresco parcial cada `1.5 s` (`@st.fragment`). |
| **Pruebas y Estilo** | **Pytest + Ruff** | Suite unitaria/integración automatizada y cumplimiento estricto de PEP 8 / PEP 257. |

---

## 2. Ciclo de Vida del Dato IoT (Secuencia MQTT + HTTP)

El siguiente diagrama detalla la interacción temporal entre un nodo ESP32, el Broker Mosquitto, el servidor FastAPI y el centro de control:

```mermaid
sequenceDiagram
    autonumber
    participant ESP as Nodo ESP32
    participant MQ as Mosquitto Broker
    participant BE as Backend FastAPI + SQLite
    participant UI as Dashboard Streamlit

    Note over ESP,MQ: 1. Registro de Testamento (LWT) y Anuncio de Nacimiento
    ESP->>MQ: CONNECT (will_topic=planta/{id}/status, will=OFFLINE, QoS 1, Retain=True)
    MQ-->>ESP: CONNACK
    ESP->>MQ: PUBLISH planta/{id}/status ONLINE (QoS 1, Retain=True)
    MQ->>BE: Entrega estado ONLINE (suscrito a planta/+/status)

    Note over ESP,UI: 2. Telemetria Continua y Consulta en Tiempo Real
    loop Cada 1.5 segundos
        ESP->>MQ: PUBLISH planta/{id}/telemetry (QoS 0, Retain=False)
        MQ->>BE: Valida Pydantic -> Guarda SQLite WAL -> Evalua Media Movil
    end
    UI->>BE: HTTP GET /api/v1/devices y /telemetry?limit=60
    BE-->>UI: Respuesta JSON para tarjetas y curvas Plotly

    Note over ESP,UI: 3. Comando Operativo Bidireccional (Exactamente Una Vez)
    UI->>BE: HTTP POST /api/v1/devices/{id}/commands (SET_MODE / INJECT_FAULT)
    BE->>MQ: PUBLISH planta/{id}/commands (QoS 2)
    MQ->>ESP: Entrega comando (Handshake QoS 2 de 4 pasos)
    ESP->>MQ: PUBLISH planta/{id}/ack APPLIED (QoS 1)
    MQ->>BE: Registra confirmacion ACK del dispositivo

    Note over ESP,BE: 4. Perdida Subita de Energia (Sin paquete DISCONNECT)
    ESP-xMQ: Caida abrupta del socket TCP (expira 1.5x keepalive)
    MQ->>BE: Dispara Last Will automatico: planta/{id}/status OFFLINE (Retain=True)
    BE->>BE: Actualiza estado del activo a OFFLINE en SQLite
```

---

## 3. Pipeline Interno de Ingesta y Filtrado de Señal

Para evitar dos problemas frecuentes en telemetría industrial —**caída del consumidor por tramas corruptas** y **falsas alarmas por picos transitorios de 1 segundo**—, cada mensaje entrante atraviesa el siguiente flujo determinista:

```mermaid
flowchart TD
    IN["Mensaje MQTT entrante (bytes crudos)"] --> UTF{"¿UTF-8 y estructura de topic validos?"}
    UTF -- "No" --> REJ["Tabla SQLite: rejected_payloads (Hilo MQTT sigue activo)"]
    UTF -- "Si" --> PYD{"¿Cumple contrato Pydantic y rangos fisicos reales?"}
    PYD -- "No (ej. 950 C, NaN, JSON roto)" --> REJ
    PYD -- "Si" --> MATCH{"¿Coincide device_id del topic con el JSON?"}
    MATCH -- "No (error de firmware)" --> REJ
    MATCH -- "Si" --> SAVE["Transaccion Atomica SQLite WAL: Guarda dato crudo en telemetry y actualiza devices"]
    SAVE --> MA["Actualiza ventana deslizante deque(maxlen=3) -> Calcula Media Movil"]
    MA --> MODE{"¿Equipo en modo MAINTENANCE?"}
    MODE -- "Si" --> PAUSE["Pausa alertas operativas (conserva historial en BD)"]
    MODE -- "No (NORMAL)" --> RULES{"¿Media movil supera umbral WARNING o CRITICAL?"}
    RULES -- "No (pico aislado filtrado)" --> OK["Ciclo completado sin falsa alarma"]
    RULES -- "Si (anomalia sostenida)" --> DEDUP["Deduplicacion SQLite: Crea alerta unica o escala WARNING -> CRITICAL"]
```

---

## 4. Contrato de Comunicación con Firmware (ESP32)

### 4.1 Jerarquía de Topics y Niveles de QoS

> **Decisión de suscripción en el servidor:** El backend se suscribe explícitamente a `planta/+/telemetry`, `planta/+/status` y `planta/+/ack` usando el comodín de un solo nivel (`+`) en lugar del comodín multinivel (`planta/#`). Esto permite escuchar dinámicamente cualquier número de nodos sin recibir de rebote los comandos *Downlink* que el propio servidor publica en `planta/{device_id}/commands`.

| Dirección | Topic MQTT | QoS | Retain | Justificación técnica |
| :--- | :--- | :---: | :---: | :--- |
| **Uplink** (Nodo → Broker) | `planta/{device_id}/telemetry` | `0` | `False` | Muestreo continuo de alta frecuencia (1.5 s). `QoS 0` minimiza tráfico TCP; perder una muestra aislada no degrada la serie temporal. |
| **Uplink** (Nodo → Broker) | `planta/{device_id}/status` | `1` | `True` | Presencia (`ONLINE` / `OFFLINE`) y destino del **Last Will**. `Retain=True` entrega el último estado conocido de inmediato a cualquier suscriptor nuevo. |
| **Downlink** (Broker → Nodo) | `planta/{device_id}/commands` | `2` | `False` | Órdenes operativas remotas. `QoS 2` (*Exactly Once*) evita tanto la pérdida del comando como su ejecución duplicada. |
| **Uplink** (Nodo → Broker) | `planta/{device_id}/ack` | `1` | `False` | Acuse de aplicación emitido por el nodo tras ejecutar un comando recibido. |

### 4.2 Esquemas JSON Acordados

#### A. Telemetría (`planta/{device_id}/telemetry`)
```json
{
  "device_id": "motor-bomba-01",
  "firmware_version": "1.2.0",
  "timestamp": "2026-12-16T10:30:00Z",
  "mode": "NORMAL",
  "rssi_dbm": -58,
  "metrics": {
    "temperature_c": 65.8,
    "vibration_mm_s": 2.24,
    "current_a": 14.9,
    "voltage_v": 220.3
  }
}
```

**Límites de integridad física validados en frontera (`app/schemas.py`):**
- `temperature_c`: `[-50.0, 300.0]` °C (`allow_inf_nan=False`)
- `vibration_mm_s`: `[0.0, 100.0]` mm/s RMS (`allow_inf_nan=False`)
- `current_a`: `[0.0, 500.0]` A (`allow_inf_nan=False`)
- `voltage_v`: `[0.0, 1000.0]` V (`allow_inf_nan=False`)
- `rssi_dbm`: `[-120, 0]` dBm
- `device_id`: patrón estricto `^[a-z0-9-]+$` y coincidencia obligatoria con el segmento `{device_id}` del topic.

#### B. Estado de Conexión y Last Will (`planta/{device_id}/status`)
```json
{
  "device_id": "motor-bomba-01",
  "state": "ONLINE",
  "timestamp": "2026-12-16T10:29:55Z"
}
```
*(El paquete LWT pre-registrado en `will_set` antes de `connect()` utiliza la misma estructura con `"state": "OFFLINE"`).*

#### C. Comandos Remotos (`planta/{device_id}/commands`) y Confirmación (`.../ack`)
```json
{
  "command_id": "cmd-9f82c1a0",
  "action": "SET_MODE",
  "payload": {
    "mode": "MAINTENANCE"
  },
  "issued_at": "2026-12-16T10:31:10Z"
}
```

Acciones soportadas por los nodos:
- `SET_MODE` (`{"mode": "NORMAL" | "MAINTENANCE"}`): cambia el régimen operativo; en `MAINTENANCE` el backend conserva la grabación histórica pero silencia alertas operativas.
- `INJECT_FAULT` (`{"fault": "OVERHEAT" | "HIGH_VIBRATION" | "CORRUPT_PAYLOAD"}`): simula anomalías físicas sostenidas o tramas dañadas en vivo.
- `RESET_FAULT` (`{}`): restablece operación nominal.
- `SIMULATE_CRASH` (`{}`): cierra abruptamente el socket TCP crudo sin enviar paquete `DISCONNECT`, permitiendo verificar en vivo el disparo del **Last Will** por parte de Mosquitto y el posterior reinicio por *Watchdog* del nodo.

---

## 5. Dominio Industrial y Reglas Operativas

### Activos Monitoreados
1. **`motor-bomba-01`** — Motor Trifásico de Bombeo Centrífugo (`~65.5 °C`, `~2.2 mm/s`, `~14.8 A`, `~220 V`).
2. **`compresor-aire-02`** — Compresor Industrial de Tornillo (`~69.0 °C`, `~3.1 mm/s`, `~18.4 A`, `~219.5 V`).
3. **`tablero-dist-03`** — Tablero Eléctrico Principal de Distribución (`~42.0 °C`, `~0.15 mm/s`, `~19.6 A`, `~220.8 V`).

### Umbrales Configurables (`app/config.py`)

Evaluados sobre la **media móvil de las últimas 3 muestras** por dispositivo:

| Regla (`alert_type`) | Variable | Nivel `WARNING` | Nivel `CRITICAL` | Criterio de referencia |
| :--- | :--- | :---: | :---: | :--- |
| `OVERHEAT` | `temperature_c` | `>= 75.0 °C` | `>= 90.0 °C` | Calentamiento anormal en devanado / gabinete. |
| `HIGH_VIBRATION` | `vibration_mm_s` | `>= 4.5 mm/s` | `>= 7.1 mm/s` | Severidad de vibración RMS (criterio **ISO 10816-3**). |
| `OVERCURRENT` | `current_a` | `>= 22.0 A` | `>= 28.0 A` | Sobrecarga eléctrica sostenida de línea. |
| `VOLTAGE_ANOMALY` | `voltage_v` | `< 198.0 V` o `> 242.0 V` | — | Tolerancia de tensión fuera de banda (`220 V ± 10%`). |

---

## 6. Referencia de Endpoints HTTP/REST

Con el servidor activo, la documentación OpenAPI interactiva se encuentra en `http://127.0.0.1:8000/docs`.

| Método | Ruta | Descripción |
| :---: | :--- | :--- |
| `GET` | `/api/v1/health` | Salud general del servicio, estado de SQLite (`WAL`) y sesión activa con Mosquitto. |
| `GET` | `/api/v1/devices` | Inventario de activos con estado `ONLINE`/`OFFLINE`, modo, última lectura y conteo de alertas abiertas. |
| `GET` | `/api/v1/devices/{device_id}/telemetry?limit=60` | Serie histórica cronológica reciente de un activo para graficación. |
| `GET` | `/api/v1/alerts?status=OPEN` | Listado de alertas filtrable por estado (`OPEN` / `RESOLVED`). |
| `PATCH` | `/api/v1/alerts/{alert_id}/resolve` | Cierra una alerta operativa registrando `resolved_at` en UTC. |
| `GET` | `/api/v1/metrics/ingestion` | Total de tramas procesadas, rechazadas, tasa de calidad (`%`) y auditoría de rechazos recientes. |
| `POST` | `/api/v1/devices/{device_id}/commands` | Valida un comando remoto y lo publica hacia el nodo ESP32 con `QoS 2`. |

---

## 7. Estructura del Repositorio

```text
pulse-iot/
├── README.md                  # Documentación arquitectónica, contrato ESP32 y guía operativa
├── pyproject.toml             # Dependencias del proyecto y configuración de Pytest / Ruff
├── .env.example               # Plantilla de variables de entorno (MQTT, API, SQLite)
├── run_all.py                 # Orquestador local: lanza FastAPI + Flota ESP32 + Streamlit
├── app/
│   ├── __init__.py
│   ├── config.py              # Configuración tipada (pydantic-settings) y umbrales físicos
│   ├── schemas.py             # Contratos Pydantic v2 (MQTT Uplink/Downlink y respuestas REST)
│   ├── database.py            # Persistencia thread-safe en SQLite (modo WAL + deduplicación)
│   ├── processor.py           # Media móvil O(1), pausa en mantenimiento y motor de alertas
│   ├── mqtt_service.py        # Cliente paho-mqtt v2 (suscripción con '+' y comandos QoS 2)
│   └── main.py                # Servidor FastAPI (lifespan + rutas /api/v1/...)
├── simulator/
│   ├── __init__.py
│   └── esp32_nodes.py         # Simulador multi-nodo ESP32 con QoS 0/1/2, Retain, LWT y WDT
├── dashboard/
│   ├── __init__.py
│   └── streamlit_app.py       # Centro de control en tiempo real 100% Python (Streamlit + Plotly)
├── scripts/
│   ├── mqtt_heartbeat.py      # Laboratorio Fase 1: ciclo básico CONNACK -> SUBACK -> PUBLISH
│   ├── verify_phase2.py       # Laboratorio Fase 2: validación Pydantic y SQLite aislado
│   ├── verify_phase3.py       # Laboratorio Fase 3: media móvil, JSON corrupto y QoS 2 en vivo
│   └── verify_phase4.py       # Laboratorio Fase 4: integración FastAPI + 3 ESP32 + caída LWT
└── tests/
    ├── __init__.py
    ├── test_schemas.py        # Pruebas unitarias de tramas válidas, fuera de rango y corruptas
    ├── test_processor.py      # Pruebas unitarias de media móvil, umbrales y deduplicación
    └── test_api.py            # Pruebas de integración HTTP/REST y enrutamiento MQTT
```

---

## 8. Instalación y Ejecución Local

### Requisitos Previos
- **Python 3.11+**
- **Eclipse Mosquitto** ejecutándose localmente en `127.0.0.1:1883`
  - En Windows: `winget install EclipseFoundation.Mosquitto`

### Pasos de Puesta en Marcha

```powershell
# 1. Clonar el repositorio e ingresar al directorio
git clone https://github.com/JaimeJanerAcevedo/pulse-iot.git
cd pulse-iot

# 2. Crear entorno virtual e instalar dependencias (incluyendo herramientas dev)
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"

# 3. (Opcional) Personalizar variables de entorno
Copy-Item .env.example .env

# 4. Iniciar Backend FastAPI + Simulador de 3 ESP32 + Dashboard en un solo comando
.\.venv\Scripts\python.exe run_all.py
```

Al ejecutar `run_all.py` estarán disponibles:
- **Dashboard en Tiempo Real:** `http://127.0.0.1:8501`
- **Swagger / OpenAPI FastAPI:** `http://127.0.0.1:8000/docs`
- **Healthcheck del Sistema:** `http://127.0.0.1:8000/api/v1/health`

*(Presiona `Ctrl + C` en la terminal para detener ordenadamente los tres servicios).*

---

## 9. Guía de Pruebas en Vivo, Pytest y Calidad de Código

### Escenarios Interactivos desde el Dashboard
Desde la barra lateral de `http://127.0.0.1:8501` se pueden ejecutar cuatro pruebas de ingeniería en vivo:
1. **Detección y Escalamiento de Anomalías:** Seleccionar `motor-bomba-01` → *"Inyectar Sobrecalentamiento (96 °C)"*. Observar el cruce de umbral en Plotly, la generación de una única alerta `CRITICAL` deduplicada y su cierre con *"Resolver"* (si la falla física no se restablece con *"Restaurar Operación Nominal"*, el sistema reabrirá la alerta en el siguiente ciclo).
2. **Aduana de Contratos ante Tramas Corruptas:** Hacer clic en *"Inyectar Tramas Corruptas (Aduana)"* y abrir la pestaña *"Aduana Pydantic: Tramas Rechazadas"* para inspeccionar el motivo exacto del bloqueo mientras el consumidor MQTT permanece estable.
3. **Supresión de Alertas en Mantenimiento:** Cambiar el equipo a modo `MANTENIM.` e inyectar una falla: las curvas históricas continúan registrándose en SQLite sin disparar alarmas falsas en operaciones.
4. **Disparo Real de Last Will and Testament (LWT):** Presionar *"Simular Corte Súbito (LWT)"*. El nodo cierra su socket TCP sin enviar `DISCONNECT`; tras `~9 s` (`1.5 × keepalive`), Mosquitto publica automáticamente `OFFLINE` (`Retain=True`) y a los `~16 s` el *Watchdog* simulado reconecta el activo a `ONLINE`.

### Ejecución de Pruebas Automatizadas y Linting

```powershell
# Ejecutar la suite completa de pruebas unitarias y de integración
.\.venv\Scripts\pytest.exe

# Verificar cumplimiento de estilo PEP 8, imports y buenas prácticas
.\.venv\Scripts\ruff.exe check .

# Verificar formato uniforme del código
.\.venv\Scripts\ruff.exe format --check .
```

---

## Autor

**Jaime Eduardo Janer Acevedo**  
*Tecnólogo en Desarrollo de Software & Tecnólogo en Ingeniería Eléctrica*  
GitHub: [@JaimeJanerAcevedo](https://github.com/JaimeJanerAcevedo)
