"""Orquestador local unificado para iniciar todo el ecosistema Pulse-IoT en 1 comando.

Levanta en orden y supervisa tres subprocesos usando el mismo intérprete `.venv`:
1. Servidor Backend **FastAPI + Worker MQTT** (`uvicorn app.main:app`).
2. Flota simulada de **3 Nodos ESP32** (`python -m simulator.esp32_nodes`).
3. Dashboard en Tiempo Real **Streamlit + Plotly** (`streamlit run ...`).

Uso normal (abre navegador automáticamente):
    python run_all.py

Modo verificación rápida (verifica salud de todos los servicios y cierra limpio):
    python run_all.py --smoke-test
"""

import argparse
import os
import socket
import subprocess
import sys
import time
import webbrowser

import httpx

from app.config import get_settings


def check_mosquitto_port(host: str, port: int, timeout: float = 2.0) -> bool:
    """Verifica que el Broker Eclipse Mosquitto acepte conexiones TCP."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def wait_for_http_ok(url: str, timeout_s: float = 15.0) -> bool:
    """Consulta repetidamente una URL HTTP hasta recibir código `200 OK`."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(url, timeout=1.5)
            if resp.status_code == 200:
                return True
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    return False


def terminate_processes(processes: list[tuple[str, subprocess.Popen[bytes]]]) -> None:
    """Detiene todos los subprocesos hijos en orden inverso de arranque."""
    for name, proc in reversed(processes):
        if proc.poll() is None:
            print(f"[STOP] Deteniendo {name} (PID={proc.pid})...")
            proc.terminate()
            try:
                proc.wait(timeout=4.0)
            except subprocess.TimeoutExpired:
                proc.kill()


def parse_args() -> argparse.Namespace:
    """Procesa argumentos de línea de comandos del orquestador."""
    parser = argparse.ArgumentParser(description="Lanzador unificado de Pulse-IoT")
    parser.add_argument(
        "--dashboard-port",
        type=int,
        default=8501,
        help="Puerto local para el Dashboard Streamlit (por defecto: 8501)",
    )
    parser.add_argument(
        "--no-browser",
        action="store_true",
        help="Inicia Streamlit en modo headless sin abrir pestaña automáticamente",
    )
    parser.add_argument(
        "--smoke-test",
        action="store_true",
        help="Arranca toda la pila, verifica salud HTTP/MQTT y apaga automáticamente",
    )
    return parser.parse_args()


def main() -> int:
    """Coordina el arranque, monitoreo y cierre limpio de toda la arquitectura."""
    args = parse_args()
    settings = get_settings()
    python_exe = sys.executable

    if not check_mosquitto_port(settings.mqtt_host, settings.mqtt_port):
        print(
            f"[ERROR] No se detectó Eclipse Mosquitto en "
            f"{settings.mqtt_host}:{settings.mqtt_port}.\n"
            "Verifica que el servicio 'mosquitto' de Windows esté en ejecución."
        )
        return 1

    print(f"[OK] Broker MQTT Mosquitto detectado en {settings.mqtt_host}:{settings.mqtt_port}.")

    env = os.environ.copy()
    env["PYTHONPATH"] = os.getcwd()
    processes: list[tuple[str, subprocess.Popen[bytes]]] = []

    try:
        # 1. Backend FastAPI + Consumidor MQTT
        api_cmd = [
            python_exe,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            settings.api_host,
            "--port",
            str(settings.api_port),
        ]
        print(f"[1/3] Iniciando FastAPI + Worker MQTT en {settings.api_url} ...")
        api_proc = subprocess.Popen(api_cmd, env=env)
        processes.append(("FastAPI Backend", api_proc))

        if not wait_for_http_ok(f"{settings.api_url}/api/v1/health", timeout_s=15.0):
            print("[ERROR] FastAPI no respondió a tiempo en /api/v1/health.")
            return 1

        # 2. Simulador de los 3 activos ESP32
        sim_cmd = [python_exe, "-m", "simulator.esp32_nodes"]
        print("[2/3] Iniciando flota simulada de 3 activos industriales ESP32 ...")
        sim_proc = subprocess.Popen(sim_cmd, env=env)
        processes.append(("Simulador ESP32", sim_proc))

        # 3. Dashboard interactivo Streamlit
        # Usamos `--server.headless true` + `stdin=DEVNULL` para que Streamlit jamás se
        # bloquee pidiendo correo de bienvenida ("Welcome to Streamlit! Email:") en una
        # máquina nueva, y abrimos el navegador nosotros mismos cuando ya esté listo.
        dash_url = f"http://127.0.0.1:{args.dashboard_port}"
        dash_cmd = [
            python_exe,
            "-m",
            "streamlit",
            "run",
            "dashboard/streamlit_app.py",
            "--server.address",
            "127.0.0.1",
            "--server.port",
            str(args.dashboard_port),
            "--server.headless",
            "true",
            "--browser.gatherUsageStats",
            "false",
        ]
        print(f"[3/3] Iniciando Dashboard Streamlit en {dash_url} ...")
        dash_proc = subprocess.Popen(
            dash_cmd,
            env=env,
            stdin=subprocess.DEVNULL,
        )
        processes.append(("Streamlit Dashboard", dash_proc))

        if not wait_for_http_ok(f"{dash_url}/_stcore/health", timeout_s=20.0):
            print("[ERROR] Streamlit no respondió a tiempo en /_stcore/health.")
            return 1

        if not (args.no_browser or args.smoke_test):
            webbrowser.open(dash_url)

        print("\n" + "=" * 68)
        print("  PULSE-IOT EN EJECUCIÓN (100% PYTHON)")
        print(f"  -> Dashboard en Tiempo Real : {dash_url}")
        print(f"  -> Documentación API (Docs) : {settings.api_url}/docs")
        print(f"  -> Broker MQTT Mosquitto    : {settings.mqtt_host}:{settings.mqtt_port}")
        print("  Presiona Ctrl+C en esta ventana para detener todos los servicios.")
        print("=" * 68 + "\n")

        if args.smoke_test:
            time.sleep(3.0)
            devices = httpx.get(f"{settings.api_url}/api/v1/devices", timeout=3.0).json()
            print(f"[SMOKE-TEST OK] Dispositivos activos en API: {len(devices)}")
            return 0

        while True:
            for name, proc in processes:
                exit_code = proc.poll()
                if exit_code is not None:
                    print(f"[WARN] El proceso '{name}' finalizó (código={exit_code}).")
                    return exit_code
            time.sleep(0.5)

    except KeyboardInterrupt:
        print("\n[INFO] Interrupción recibida (Ctrl+C). Cerrando servicios...")
        return 0
    finally:
        terminate_processes(processes)


if __name__ == "__main__":
    raise SystemExit(main())
