# service_healthcheck.py

import subprocess
import time
import re
import os
import socket
from pathlib import Path

from kafka_notifier import KafkaNotifier

SUPERVISOR_CONF_PATH = "/app/supervisord.conf"
CHECK_INTERVAL = 60

# Colores ANSI
COLOR_GREEN = '\033[0;32m'
COLOR_RED = '\033[0;31m'
COLOR_GRAY = '\033[1;30m'
COLOR_RESET = '\033[0m'

# Variables de entorno
COUNTRY_ID = os.getenv("COUNTRY_ID")
ENVIRONMENT = os.getenv("ENVIRONMENT")
DOCKER_ID = os.getenv("DOCKER_ID")
DOCKER_ID_OS = socket.gethostname()
DOCKER_KAFKA_TOPIC = os.getenv("DOCKER_KAFKA_TOPIC")
DOCKER_KAKFA_SERVER = os.getenv("DOCKER_KAKFA_SERVER")
KAFKA_TOPIC = f"{ENVIRONMENT}-docker-{DOCKER_ID}-{DOCKER_KAFKA_TOPIC}"


def extract_programs_from_conf(conf_path):
    conf_text = Path(conf_path).read_text()
    return re.findall(r"\[program:([^\]]+)\]", conf_text)

def get_log_paths_from_conf(conf_path):
    conf_text = Path(conf_path).read_text()
    service_logs = {}
    current_service = None

    for line in conf_text.splitlines():
        line = line.strip()
        if line.startswith("[program:"):
            current_service = re.match(r"\[program:([^\]]+)\]", line).group(1)
            service_logs[current_service] = {"stdout": None, "stderr": None}
        elif current_service:
            if line.startswith("stdout_logfile"):
                service_logs[current_service]["stdout"] = line.split("=", 1)[1].strip()
            elif line.startswith("stderr_logfile"):
                service_logs[current_service]["stderr"] = line.split("=", 1)[1].strip()

    return service_logs

def check_services(services):
    servicio_list = []
    log_paths = get_log_paths_from_conf(SUPERVISOR_CONF_PATH)

    print(f"\033[90m --------- -----------------------  -------- \033[0m")
    for service in services:
        try:
            result = subprocess.run(["supervisorctl", "status", service], capture_output=True, text=True)
            output = result.stdout.strip()
            print(f"[DEBUG] Supervisorctl output: {output}")
            status = "On" if "RUNNING" in output else "Off"

            if status == "On":
                print(f"\033[92mServicio :  {service} -> Running On\033[0m")
            else:
                print(f"\033[91mServicio : {service} -> Running Off\033[0m")

            stdout_path = log_paths.get(service, {}).get("stdout")
            stderr_path = log_paths.get(service, {}).get("stderr")

            stdout_mtime = time.ctime(os.path.getmtime(stdout_path)) if stdout_path and os.path.exists(stdout_path) else None
            stderr_mtime = time.ctime(os.path.getmtime(stderr_path)) if stderr_path and os.path.exists(stderr_path) else None

            servicio_list.append({
                "service": service,
                "status": status,
                "stdout_last_modified": stdout_mtime,
                "stderr_last_modified": stderr_mtime
            })
        except Exception as e:
            print(f"[ERROR] Failed to check {service}: {e}")
            servicio_list.append({
                "service": service,
                "status": "Error",
                "stdout_last_modified": None,
                "stderr_last_modified": None
            })

    return servicio_list


def send_status_to_kafka(servicio_list,kafka_notifier):
    mensaje = {
        "notification_type": "service_status",
        "docker_id": DOCKER_ID_OS,
        "servicioList": servicio_list,
        "timestamp": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime())
    }
    kafka_notifier.send_message(KAFKA_TOPIC, mensaje)



if __name__ == "__main__":
    services = extract_programs_from_conf(SUPERVISOR_CONF_PATH)
    print(f"[INFO] Monitoring services: {services}")
    kafka_notifier = KafkaNotifier()

    while True:
        servicio_list = check_services(services)
        send_status_to_kafka(servicio_list,kafka_notifier)
        time.sleep(CHECK_INTERVAL)