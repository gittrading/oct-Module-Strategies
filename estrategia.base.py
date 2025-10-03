# ****************************************************************************************
# estrategia.base.py ()
# - Version basica para aplicar estrategias
# ****************************************************************************************
import asyncio
import json
import time
import sys
import subprocess
import importlib
import redis
import os
import threading
import multiprocessing
import asyncio
import aiohttp
import multiprocessing
from multiprocessing import Manager
from datetime import datetime



# ========================
# Función Generales
# ========================
def ensure_package(package_name, import_name=None):
    try:
        return importlib.import_module(import_name or package_name)
    except ImportError:
        print(f"[INFO] Instalando paquete requerido: {package_name} ...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", package_name])
        return importlib.import_module(import_name or package_name)
    
def waitAndLauchProgram(): 
    countdown = 5
    for i in range(countdown, 0, -1):
        print(f"⏳ Comenzando programa en {i}...")
        time.sleep(1)
    print("🚀 ¡Iniciando programa!\n")

def print_running_processes():
    running = [key for key, p in processes.items() if p.is_alive()]
    # return len(running)
    print(f"{COLOR_GREEN}[PROC_RUNNING] = ({len(running)}): {running}")


def print_running_processes_loop():
    while True:
        running = [key for key, p in processes.items() if p.is_alive()]
        print(f"{COLOR_GREEN}[PROC_RUNNING] = ({len(running)}): {running}{COLOR_RESET}")
        time.sleep(3)  # espera 3 segundos antes de repetir



# ========================
# Cargar dependencias necesarias & Variables Globales
# ========================
aioredis = ensure_package("redis", "redis.asyncio")
pd = ensure_package("pandas")
pl = ensure_package("polars")
pa = ensure_package("pyarrow")
fl = ensure_package("pyarrow.flight")
talib = ensure_package("ta-lib", "talib")
ensure_package("asyncpg")
ensure_package("psycopg2")




INTERVAL_LISTEN = '1m' # Intervalo para escuchar en Redis ()
running_tasks = {} # Diccionario para controlar procesos en ejecución
running_processes = {} # Diccionario global de procesos en ejecución
processes = {}  # Diccionario global de procesos por table_name
manager = Manager()
flightserver_tasks = manager.dict()  # Diccionario compartido entre procesos

VELAS_MINIMAS = {
    "1m": 10000,
    "5m": 5000,
    "15m": 3000,
    "30m": 1500,
    "1h": 1000,
    "4h": 500,
    "6h": 400,
    "12h": 300,
    "1d": 365,
    "1w": 50,
    "1M": 60,
}



# ========================
# Colores ANSI
# ========================
COLOR_YELLOW       = '\033[1;33m'
COLOR_GREEN_BRIGHT = '\033[1;32m'
COLOR_PINK_BRIGHT  = '\033[38;5;219m'
COLOR_GREEN        = '\033[0;32m'
COLOR_RED          = '\033[0;31m'
COLOR_RESET        = '\033[0m'
COLOR_PURPLE       = '\033[0;35m'
COLOR_BLUE         = '\033[0;34m'
COLOR_BLUE_BRIGHT  = '\033[1;34m'
COLOR_ORANGE       = '\033[38;5;208m'
COLOR_CYAN         = "\033[96m"
COLOR_WHITE        = '\033[1;37m'
COLOR_GRAY         = '\033[90m'
COLOR_AQUA_BRIGHT = '\033[38;5;51m'
COLOR_MAGENTA_BRIGHT = '\033[38;5;201m'
COLOR_GOLD_BRIGHT = '\033[38;5;220m'



import asyncpg
from psycopg2 import sql

# ========================
# Flight Server Client Settings
# ========================

FLIGHT_SERVER_PORT = 8815
FLIGHT_SERVER_IP = "127.0.0.1"



# ========================
# REDIS SETTINGS
# ========================

# Conexión global y persistente
redis_client = None
redis_connected = False

# Configuración Redis
REDIS_HOST = '198.71.63.235'
REDIS_PORT = 6379
REDIS_DB = 0
CHANNEL_FLIGTHSERVER_EXECUTESTRATEGY = "flightserver-executestrategy"


def connect_redis():
    """Intenta conectar a Redis hasta que tenga éxito."""
    global redis_client, redis_connected
    attempt = 0
    while not redis_connected:
        try:
            redis_client = redis.Redis(
                host=REDIS_HOST,
                port=REDIS_PORT,
                db=REDIS_DB,
                decode_responses=True
            )
            # Ping para validar la conexión
            redis_client.ping()
            redis_connected = True
            print(f"✅ Conectado a Redis! - PID: {os.getpid()}")
        except Exception as e:
            attempt += 1
            delay = min(2 ** attempt, 30)
            print(f"❌ Error conectando a Redis: {e}. Reintentando en {delay}s...")
            time.sleep(delay)

def send_realtime_message_to_redis_pubsub(REDIS_CHANNEL_SELECTED, message: dict):
    """
    Publica un mensaje en Redis Pub/Sub en el canal [REDIS_CHANNEL_SELECTED].
    Reconecta si es necesario.
    """
    global redis_connected
    if not redis_connected:
        print("⚠️ Redis no conectado. Intentando reconectar...")
        connect_redis()

    try:
        redis_client.publish(REDIS_CHANNEL_SELECTED, json.dumps(message))
        print(f"{COLOR_PINK_BRIGHT} -- [REDIS] -> MSJ Enviado a Redis PUB/SUB: {REDIS_CHANNEL_SELECTED} {COLOR_RESET} 👌")
        # print(f"🔹 {COLOR_GREEN} Mensaje publicado en Redis Pub/Sub: {message['information']['symbol']} | Price: {message['information']['price']}{COLOR_RESET}")
    except Exception as e:
        redis_connected = False
        print(f"❌ Error publicando mensaje en Redis: {e}. La conexión se perdió, se intentará reconectar en el próximo mensaje.")




# ========================
# Lanzador de procesos únicos
# ========================
def launch_process(broker, ticker, timeframe):
    table_name = f"{broker.lower()}_{ticker}_{timeframe}"

    # ---------- Limpiar procesos muertos ----------
    for key, p in list(processes.items()):
        if not p.is_alive():
            processes.pop(key)

    # Evitar lanzar procesos duplicados
    if table_name in processes and processes[table_name].is_alive():
        print(f"{COLOR_RED}[SKIP]{COLOR_RESET} Proceso ya en ejecución para {table_name}")
        return

    # Crear proceso
    p = multiprocessing.Process(
        target=executeStrategy,
        args=(table_name, broker, ticker, timeframe)
    )
    p.start()
    processes[table_name] = p
    print(f"{COLOR_YELLOW}[EST-BASE] >> Proceso lanzado para [{table_name}] PID={p.pid}{COLOR_RESET}")

    # Mostrar procesos vivos (solo desde el padre)
    print_running_processes()


def executeStrategy(table_name, broker, ticker, timeframe):
    asyncio.run(executeStrategy_rangeprice(table_name, broker, ticker, timeframe))


async def executeStrategy_rangeprice(table_name, broker, ticker, timeframe):


        # Crear cliente Flight DENTRO del proceso/hilo asincrono
        try:
            clientFS = fl.connect(f"grpc://{FLIGHT_SERVER_IP}:{FLIGHT_SERVER_PORT}")
            print(f"{COLOR_GREEN}[FLIGHTCLIENT] ✅ Cliente conectado correctamente al FlightServer{COLOR_RESET}")
        except Exception as e:
            print(f"{COLOR_RED}[FLIGHTCLIENT] ❌ No se pudo conectar al FlightServer: {e}{COLOR_RESET}")
            import traceback; traceback.print_exc()
            return

        try:
            
            print(f"{COLOR_YELLOW}[STRATEGY-PRICE] >> Iniciando flujo Strategia - RANGE PRICE [{table_name}] {COLOR_RESET}")
            # AGREGAR CODIGO AQUI PARA EL FLUJO DE LA STRATEGIA

            df = fetch_table(clientFS, table_name)
            df = add_rsi(df, column="close_price", period=14)
            print(df.tail(5))
            # ⚡ Ahora df está listo para ser manipulado
            # Ejemplo: puedes filtrar, calcular medias, etc.
            # df_filtered = df.filter(df["close_price"] > 10000)

        finally:
            
            running_tasks.pop(table_name, None)
            finished_time = datetime.now().strftime("%H:%M:%S")
            print(f"{COLOR_ORANGE}[EST-BASE] >> Finalizado flujo para [{table_name}] : {finished_time}{COLOR_RESET}")


def fetch_table(client, tablename) -> pl.DataFrame:
    """
    Se conecta a un Arrow Flight Server y descarga el DataFrame solicitado.
    """
    # client = fl.FlightClient(f"grpc://{host}:{port}")
    # print(f"🔌 Conectado al Flight Server en {host}:{port}")

    # 1️⃣ Crear ticket con el descriptor (ejemplo: "btcusdt_1m")
    ticket = fl.Ticket(tablename.encode())

    # 2️⃣ Solicitar la tabla
    reader = client.do_get(ticket)

    # 3️⃣ Convertir a Arrow Table
    table = reader.read_all()

    # 4️⃣ Convertir a Polars DataFrame
    df = pl.from_arrow(table)

    print(f"✅ DataFrame recibido: {df.height} filas, {df.width} columnas")
    return df



def add_rsi(df: pl.DataFrame, column: str = "close_price", period: int = 14) -> pl.DataFrame:
    """
    Calcula RSI usando TA-Lib y lo agrega al DataFrame Polars.
    
    :param df: DataFrame de Polars con columna de precios.
    :param column: Nombre de la columna de precios (ej. 'close_price').
    :param period: Periodo del RSI (default=14).
    :return: Nuevo DataFrame de Polars con columna extra 'RSI_{period}'.
    """
    # 1️⃣ Convertir la columna a NumPy
    close_np = df[column].to_numpy()

    # 2️⃣ Calcular RSI
    rsi_values = talib.RSI(close_np, timeperiod=period)

    # 3️⃣ Agregar columna al DataFrame
    df = df.with_columns(
        pl.Series(f"RSI_{period}", rsi_values)
    )

    return df

# ========================
# Funciones Principales
# ========================


async def redis_listener(CHANNEL):
    redis = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pubsub = redis.pubsub()
    await pubsub.subscribe(CHANNEL)
    print(f"✅ Escuchando canal Redis: {CHANNEL}")

    async for message in pubsub.listen():
        if message['type'] == 'message':
            try:
                
                data = json.loads(message['data'])
                
                # Verificar que sea tipo "flightserver-pushdata"
                if data.get("type") == "flightserver-executestrategy":
                    table_name = data.get("table_name")
                    if table_name:
                        broker, ticker, timeframe = table_name.split("_")
                    
                    print(f"{COLOR_BLUE}[QUEUE] 📬 Mensaje Recibido de [{CHANNEL}] : {table_name}{COLOR_RESET}")
                    
                    # Lanzar proceso para manejar la solicitud                   
                    launch_process(broker,ticker,timeframe)



            except Exception as e:
                print(f"[ERROR] No se pudo procesar mensaje: {e}")



async def main():

    print(f"🚀 Inicio del Script Estrategia Base ")
    # waitAndLauchProgram()   

    # Conectar Redis global
    connect_redis()  # <- Inicializa la conexión global a Redis

    
    # Hilo daemon para que corra en paralelo sin bloquear el loop principal
    thread = threading.Thread(target=print_running_processes_loop, daemon=True)
    thread.start()

    await redis_listener(CHANNEL_FLIGTHSERVER_EXECUTESTRATEGY)


if __name__ == "__main__":
    asyncio.run(main())
