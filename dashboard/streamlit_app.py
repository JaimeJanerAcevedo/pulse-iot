"""Dashboard SCADA/IoT en Tiempo Real (100% Python: Streamlit + Plotly + httpx).

Restricción arquitectónica cumplida estrictamente:
- CERO JavaScript, HTML o CSS manual. Toda la interfaz se construye con primitivas
  nativas de Python en Streamlit (`@st.fragment`, `st.badge`, `st.metric`, `Plotly`).
- Consume exclusivamente la API HTTP/REST de FastAPI (`/api/v1/...`), demostrando la
  separación limpia entre el protocolo de campo (MQTT) y el de visualización (HTTP).
"""

from typing import Any

import httpx
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from app.config import get_settings

ASSET_LABELS: dict[str, str] = {
    "motor-bomba-01": "Motor Trifásico de Bombeo (motor-bomba-01)",
    "compresor-aire-02": "Compresor Industrial de Tornillo (compresor-aire-02)",
    "tablero-dist-03": "Tablero Eléctrico Principal (tablero-dist-03)",
}


def api_get(path: str, params: dict[str, Any] | None = None) -> Any:
    """Realiza una petición HTTP GET contra el backend FastAPI.

    Args:
        path: Ruta relativa del endpoint (ej. `/api/v1/devices`).
        params: Parámetros query opcionales.

    Returns:
        Respuesta JSON deserializada.

    Raises:
        httpx.HTTPError: Si el backend no responde o devuelve código de error.
    """
    base_url = get_settings().api_url.rstrip("/")
    with httpx.Client(timeout=3.0) as client:
        response = client.get(f"{base_url}{path}", params=params)
        response.raise_for_status()
        return response.json()


def api_post_command(device_id: str, action: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Envía un comando operativo HTTP POST que FastAPI traduce a MQTT `QoS 2`.

    Args:
        device_id: Identificador del nodo ESP32 destino.
        action: Acción solicitada (`SET_MODE`, `INJECT_FAULT`, `RESET_FAULT`, `SIMULATE_CRASH`).
        payload: Diccionario de parámetros asociados a la acción.

    Returns:
        Confirmación JSON `CommandDispatchedRead` devuelta por FastAPI.
    """
    base_url = get_settings().api_url.rstrip("/")
    with httpx.Client(timeout=4.0) as client:
        response = client.post(
            f"{base_url}/api/v1/devices/{device_id}/commands",
            json={"action": action, "payload": payload},
        )
        response.raise_for_status()
        return response.json()


def api_resolve_alert(alert_id: int) -> dict[str, Any]:
    """Marca una alerta activa como resuelta vía `PATCH /api/v1/alerts/{id}/resolve`.

    Args:
        alert_id: ID numérico de la alerta abierta.

    Returns:
        Diccionario con la alerta actualizada a estado `RESOLVED`.
    """
    base_url = get_settings().api_url.rstrip("/")
    with httpx.Client(timeout=3.0) as client:
        response = client.patch(f"{base_url}/api/v1/alerts/{alert_id}/resolve")
        response.raise_for_status()
        return response.json()


def build_telemetry_figure(records: list[dict[str, Any]], device_id: str) -> go.Figure:
    """Construye un gráfico industrial Plotly de 2 paneles con líneas de umbral.

    Panel izquierdo: Temperatura (°C) + Vibración RMS (mm/s) con umbrales críticos.
    Panel derecho: Corriente de línea (A) + Voltaje de línea (V).

    Args:
        records: Serie cronológica devuelta por `GET /api/v1/devices/{id}/telemetry`.
        device_id: Identificador del activo graficado.

    Returns:
        Figura interactiva `plotly.graph_objects.Figure`.
    """
    cfg = get_settings()
    timestamps = [row["timestamp"] for row in records]
    temps = [row["temperature_c"] for row in records]
    vibs = [row["vibration_mm_s"] for row in records]
    currents = [row["current_a"] for row in records]
    voltages = [row["voltage_v"] for row in records]

    fig = make_subplots(
        rows=1,
        cols=2,
        subplot_titles=(
            f"Térmico y Vibración — {device_id}",
            f"Variables Eléctricas (A / V) — {device_id}",
        ),
        specs=[[{"secondary_y": True}, {"secondary_y": True}]],
        horizontal_spacing=0.11,
    )

    # Panel 1: Temperatura (eje primario) y Vibración RMS (eje secundario)
    fig.add_trace(
        go.Scatter(
            x=timestamps,
            y=temps,
            name="Temperatura (°C)",
            mode="lines+markers",
            marker={"size": 5},
            line={"width": 2.5, "color": "#ef4444"},
        ),
        row=1,
        col=1,
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=timestamps,
            y=vibs,
            name="Vibración RMS (mm/s)",
            mode="lines",
            line={"width": 2, "color": "#f59e0b", "dash": "dot"},
        ),
        row=1,
        col=1,
        secondary_y=True,
    )
    fig.add_hline(
        y=cfg.temp_critical_c,
        line_dash="dash",
        line_color="#dc2626",
        annotation_text=f"Crítico {cfg.temp_critical_c} °C",
        row=1,
        col=1,
        secondary_y=False,
    )
    fig.add_hline(
        y=cfg.temp_warning_c,
        line_dash="dot",
        line_color="#f97316",
        annotation_text=f"Alerta {cfg.temp_warning_c} °C",
        row=1,
        col=1,
        secondary_y=False,
    )

    # Panel 2: Corriente (eje primario) y Voltaje (eje secundario)
    fig.add_trace(
        go.Scatter(
            x=timestamps,
            y=currents,
            name="Corriente (A)",
            mode="lines+markers",
            marker={"size": 5},
            line={"width": 2.5, "color": "#3b82f6"},
        ),
        row=1,
        col=2,
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=timestamps,
            y=voltages,
            name="Voltaje (V)",
            mode="lines",
            line={"width": 2, "color": "#10b981"},
        ),
        row=1,
        col=2,
        secondary_y=True,
    )

    fig.update_yaxes(title_text="Temperatura (°C)", row=1, col=1, secondary_y=False)
    fig.update_yaxes(title_text="Vibración (mm/s)", row=1, col=1, secondary_y=True)
    fig.update_yaxes(title_text="Corriente (A)", row=1, col=2, secondary_y=False)
    fig.update_yaxes(title_text="Voltaje (V)", row=1, col=2, secondary_y=True)

    fig.update_layout(
        height=370,
        margin={"l": 20, "r": 20, "t": 45, "b": 20},
        legend={"orientation": "h", "yanchor": "bottom", "y": -0.25, "x": 0.0},
    )
    return fig


def render_sidebar_controls() -> tuple[str, int]:
    """Dibuja la barra lateral de selección de activo y envío de comandos MQTT `QoS 2`.

    Al estar fuera del fragmento auto-refrescable, los selectores y botones de la
    barra lateral nunca pierden foco mientras las gráficas se actualizan cada 1.5 s.

    Returns:
        Tupla `(selected_device_id, history_limit)` para filtrar la gráfica principal.
    """
    with st.sidebar:
        st.header("Centro de Control MQTT")
        st.caption("Las órdenes viajan por HTTP POST → FastAPI → Mosquitto (QoS 2).")

        device_options = list(ASSET_LABELS.keys())
        target_device = st.selectbox(
            "Activo eléctrico seleccionado",
            options=device_options,
            format_func=lambda dev_id: ASSET_LABELS.get(dev_id, dev_id),
        )
        history_limit = st.select_slider(
            "Ventana histórica a graficar (muestras)",
            options=[20, 40, 60, 120],
            value=60,
        )

        st.divider()
        st.subheader("1. Modo Operativo")
        col_norm, col_maint = st.columns(2)
        if col_norm.button("NORMAL", width="stretch"):
            _dispatch_ui_command(target_device, "SET_MODE", {"mode": "NORMAL"})
        if col_maint.button("MANTENIM.", width="stretch"):
            _dispatch_ui_command(target_device, "SET_MODE", {"mode": "MAINTENANCE"})

        st.divider()
        st.subheader("2. Laboratorio de Fallas")
        if st.button("Inyectar Sobrecalentamiento (96 °C)", width="stretch"):
            _dispatch_ui_command(target_device, "INJECT_FAULT", {"fault": "OVERHEAT"})
        if st.button("Inyectar Vibración Crítica (8.6 mm/s)", width="stretch"):
            _dispatch_ui_command(target_device, "INJECT_FAULT", {"fault": "HIGH_VIBRATION"})
        if st.button("Inyectar Tramas Corruptas (Aduana)", width="stretch"):
            _dispatch_ui_command(target_device, "INJECT_FAULT", {"fault": "CORRUPT_PAYLOAD"})
        if st.button("Restaurar Operación Nominal", type="primary", width="stretch"):
            _dispatch_ui_command(target_device, "RESET_FAULT", {})

        st.divider()
        st.subheader("3. Prueba de Last Will (LWT)")
        st.caption(
            "Corta el socket TCP del ESP32 sin enviar DISCONNECT. "
            "En ~9 s Mosquitto dispara OFFLINE y a los ~16 s el Watchdog lo reinicia."
        )
        if st.button("Simular Corte Súbito (LWT)", width="stretch"):
            _dispatch_ui_command(target_device, "SIMULATE_CRASH", {})

    return target_device, history_limit


def _dispatch_ui_command(device_id: str, action: str, payload: dict[str, Any]) -> None:
    """Ejecuta el comando HTTP y muestra notificación emergente (`st.toast`)."""
    try:
        res = api_post_command(device_id=device_id, action=action, payload=payload)
        cmd_id = res["command"]["command_id"]
        st.toast(f"Orden QoS 2 enviada a {device_id} ({action} | {cmd_id})")
    except httpx.HTTPStatusError as exc:
        st.error(f"Error HTTP {exc.response.status_code}: {exc.response.text}")
    except httpx.HTTPError as exc:
        st.error(f"No se pudo contactar a FastAPI: {exc}")


@st.fragment(run_every="1.5s")
def render_live_plant_panel(selected_device: str, history_limit: int) -> None:
    """Fragmento reactivo que refresca tarjetas, gráficas y alertas cada 1.5 segundos.

    Args:
        selected_device: Identificador del activo cuyas curvas se grafican en detalle.
        history_limit: Cantidad de lecturas recientes solicitadas al endpoint REST.
    """
    try:
        health = api_get("/api/v1/health")
        devices: list[dict[str, Any]] = api_get("/api/v1/devices")
        open_alerts: list[dict[str, Any]] = api_get("/api/v1/alerts", params={"status": "OPEN"})
        resolved_alerts: list[dict[str, Any]] = api_get(
            "/api/v1/alerts",
            params={"status": "RESOLVED", "limit": 30},
        )
        ingestion = api_get("/api/v1/metrics/ingestion", params={"recent_limit": 15})
    except httpx.HTTPError as exc:
        st.error(
            f"Esperando conexión con el Backend FastAPI ({get_settings().api_url})... "
            f"Detalle: {exc}"
        )
        return

    # --- Fila 1: KPIs globales del ecosistema IoT ---
    online_count = sum(1 for d in devices if d["state"] == "ONLINE")
    kpi1, kpi2, kpi3, kpi4, kpi5 = st.columns(5)
    kpi1.metric(
        "Broker MQTT",
        "CONECTADO" if health["mqtt_connected"] else "DESCONECTADO",
        delta="SQLite WAL OK" if health["database_ok"] else "DB Error",
    )
    kpi2.metric("Activos ONLINE", f"{online_count} / {len(devices)}")
    kpi3.metric("Alertas Abiertas", str(len(open_alerts)))
    kpi4.metric("Tramas Procesadas", str(ingestion["total_processed"]))
    kpi5.metric(
        "Tramas Rechazadas",
        str(ingestion["total_rejected"]),
        delta=f"Calidad {ingestion['success_rate_pct']}%",
    )

    st.divider()

    # --- Fila 2: Tarjetas de estado en vivo de cada activo eléctrico ---
    st.subheader("Estado en Vivo de Activos en Planta")
    if not devices:
        st.info("Aún no se han recibido paquetes MQTT de los nodos ESP32 simulados.")
    else:
        cols = st.columns(len(devices))
        for col, dev in zip(cols, devices, strict=False):
            with col, st.container(border=True):
                is_online = dev["state"] == "ONLINE"
                st.markdown(f"**{dev['device_id']}**")

                b1, b2 = st.columns(2)
                with b1:
                    st.badge(
                        "ONLINE" if is_online else "OFFLINE (LWT)",
                        color="green" if is_online else "red",
                    )
                with b2:
                    is_maint = dev["mode"] == "MAINTENANCE"
                    st.badge(
                        dev["mode"],
                        color="orange" if is_maint else "blue",
                    )

                m1, m2 = st.columns(2)
                temp_val = dev["last_temperature_c"]
                vib_val = dev["last_vibration_mm_s"]
                curr_val = dev["last_current_a"]
                volt_val = dev["last_voltage_v"]

                m1.metric(
                    "Temperatura",
                    f"{temp_val:.1f} °C" if temp_val is not None else "—",
                )
                m2.metric(
                    "Vibración RMS",
                    f"{vib_val:.2f} mm/s" if vib_val is not None else "—",
                )
                m3, m4 = st.columns(2)
                m3.metric(
                    "Corriente",
                    f"{curr_val:.1f} A" if curr_val is not None else "—",
                )
                m4.metric(
                    "Voltaje",
                    f"{volt_val:.1f} V" if volt_val is not None else "—",
                )

                alerts_cnt = dev["open_alerts_count"]
                rssi_txt = f"{dev['rssi_dbm']} dBm" if dev["rssi_dbm"] is not None else "—"
                st.caption(
                    f"FW v{dev['firmware_version']} | Wi-Fi {rssi_txt} | "
                    f"Alertas abiertas: {alerts_cnt}"
                )

    # --- Fila 3: Gráfica histórica en vivo con Plotly ---
    st.subheader(
        f"Telemetría en Tiempo Real — {ASSET_LABELS.get(selected_device, selected_device)}"
    )
    device_ids = {d["device_id"] for d in devices}
    if selected_device in device_ids:
        try:
            records = api_get(
                f"/api/v1/devices/{selected_device}/telemetry",
                params={"limit": history_limit},
            )
            if records:
                fig = build_telemetry_figure(records=records, device_id=selected_device)
                st.plotly_chart(fig, width="stretch")
            else:
                st.info("Esperando primeras muestras de telemetría para graficar...")
        except httpx.HTTPError as exc:
            st.warning(f"No fue posible cargar la serie histórica: {exc}")
    else:
        st.info(f"El activo '{selected_device}' aún no ha reportado datos al servidor.")

    # --- Fila 4: Bandeja de Alertas y Auditoría de Rechazos Pydantic ---
    tab_alerts, tab_rejected, tab_history = st.tabs(
        [
            f"Alertas Activas ({len(open_alerts)})",
            f"Aduana Pydantic: Tramas Rechazadas ({ingestion['total_rejected']})",
            f"Alertas Resueltas ({len(resolved_alerts)})",
        ]
    )

    with tab_alerts:
        if not open_alerts:
            st.success("Operación nominal: no hay alertas activas en planta.")
        else:
            for alert in open_alerts:
                with st.container(border=True):
                    c_info, c_btn = st.columns([5, 1])
                    sev_color = "red" if alert["severity"] == "CRITICAL" else "orange"
                    with c_info:
                        st.badge(alert["severity"], color=sev_color)
                        st.markdown(
                            f"**{alert['device_id']}** — `{alert['alert_type']}`: "
                            f"{alert['message']} *(Apertura: {alert['created_at']})*"
                        )
                    with c_btn:
                        if st.button(
                            "Resolver",
                            key=f"resolve-alert-{alert['id']}",
                            width="stretch",
                        ):
                            api_resolve_alert(alert["id"])
                            st.toast(f"Alerta #{alert['id']} marcada como RESOLVED.")
                            st.rerun()

    with tab_rejected:
        recent_rej = ingestion["recent_rejections"]
        if not recent_rej:
            st.info(
                "0 tramas rechazadas hasta ahora. Usa el botón 'Inyectar Tramas Corruptas' "
                "en la barra lateral para ver cómo la aduana Pydantic protege el servidor."
            )
        else:
            st.dataframe(
                recent_rej,
                width="stretch",
                hide_index=True,
                column_order=["id", "received_at", "topic", "reason", "raw_payload"],
            )

    with tab_history:
        if not resolved_alerts:
            st.caption("Aún no hay alertas resueltas en el historial.")
        else:
            st.dataframe(
                resolved_alerts,
                width="stretch",
                hide_index=True,
                column_order=[
                    "id",
                    "device_id",
                    "alert_type",
                    "severity",
                    "message",
                    "created_at",
                    "resolved_at",
                ],
            )


def main() -> None:
    """Punto de entrada principal de la aplicación Streamlit."""
    st.set_page_config(
        page_title="Pulse-IoT | Monitor Industrial en Tiempo Real",
        layout="wide",
    )
    st.title("Pulse-IoT — Centro de Telemetría y Control Industrial")
    st.caption(
        "Arquitectura 100% Python | Nodos ESP32 ⇄ MQTT (Mosquitto) ⇄ "
        "FastAPI + Pydantic + SQLite WAL ⇄ Streamlit + Plotly"
    )

    selected_device, history_limit = render_sidebar_controls()
    render_live_plant_panel(selected_device=selected_device, history_limit=history_limit)


if __name__ == "__main__":
    main()
