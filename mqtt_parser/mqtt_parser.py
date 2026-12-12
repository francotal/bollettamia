#!/usr/bin/env python3
"""
mqtt_parser.py
Daemon che riceve i messaggi MQTT e li registra nel db.
Porting Python di mqtt_parser.php (07/09/2025).

Uso:
  mqtt_parser.py               avvia come daemon (si stacca dal terminale)
  mqtt_parser.py --foreground  resta in primo piano (per systemd / debug)
  mqtt_parser.py --replace     sostituisce l'istanza attiva anche se aggiornata

Come la versione PHP gira in istanza singola: se ne trova una attiva con
una versione più vecchia dello script la chiude e subentra, altrimenti esce.
Si può quindi lanciare da cron ogni minuto come "watchdog".
"""
from __future__ import annotations

import argparse
import fcntl
import logging
import os
import re
import signal
import sys
import threading
import time
from pathlib import Path

import paho.mqtt.client as mqtt
import pymysql
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent

TOPIC_LOG    = 'STM/Log/P001'
TOPIC_COMM   = 'STM/Comm/P001'
TOPIC_STATUS = 'STM/Status/P001'
MQTT_PORT    = 8883
CLIENT_ID    = 'lettore-mqtt-parser'
LOG_FILE     = BASE_DIR / 'log.txt'
LOCK_FILE    = BASE_DIR / 'mqtt_parser.lock'
CA_FILE      = BASE_DIR.parent / 'vendor' / 'php-mqtt' / 'le.pem'
ENV_DIR      = Path('/home/francoah/public_html/sec')
DEBUG        = False   # True = log dettagliato di ogni messaggio

SKIP_RE = re.compile(r'U[123]_|PHP!|__')

# Come Dotenv::createImmutable: non sovrascrive variabili già presenti
load_dotenv(ENV_DIR / 'sp.env', override=False)
load_dotenv(ENV_DIR / 'heristal.env', override=False)
os.environ['TZ'] = os.environ['TIMEZONE']
time.tzset()

log = logging.getLogger('mqtt_parser')


def setup_logging() -> None:
    handler = logging.FileHandler(LOG_FILE, encoding='utf-8')
    handler.setFormatter(logging.Formatter('[%(asctime)s] %(message)s', '%Y-%m-%d %H:%M:%S'))
    log.addHandler(handler)
    log.setLevel(logging.DEBUG if DEBUG else logging.INFO)


# ---- Daemon ----

def daemonize() -> None:
    """Doppio fork classico: si stacca dal terminale e dal processo padre."""
    if os.fork() > 0:
        os._exit(0)
    os.setsid()
    if os.fork() > 0:
        os._exit(0)
    os.chdir('/')
    os.umask(0o022)
    sys.stdout.flush()
    sys.stderr.flush()
    devnull = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(devnull, fd)
    os.close(devnull)


# ---- Istanza singola con subentro della nuova versione ----

def is_parser_process(pid: int) -> bool:
    """True se pid è un'istanza di questo script (protegge da PID riciclati)."""
    if pid <= 0 or pid == os.getpid():
        return False
    try:
        cmd = Path(f'/proc/{pid}/cmdline').read_bytes()
    except OSError:
        return False
    return Path(__file__).name.encode() in cmd


def send_signal(pid: int, sig: int) -> None:
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        pass


def try_lock(fd: int) -> bool:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False


def wait_for_lock(fd: int, seconds: int) -> bool:
    for _ in range(seconds * 10):
        if try_lock(fd):
            return True
        time.sleep(0.1)
    return False


def acquire_instance_lock(force_replace: bool) -> int:
    """Prende il lock di istanza singola; restituisce il fd da tenere aperto."""
    script_mtime = int(Path(__file__).stat().st_mtime)
    fd = os.open(LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o644)

    if not try_lock(fd):
        # C'è un'istanza attiva: leggo "PID data_modifica" che ha scritto all'avvio
        info = os.pread(fd, 64, 0).decode(errors='ignore').split()
        old_pid = int(info[0]) if len(info) > 0 and info[0].isdigit() else 0
        old_mtime = int(info[1]) if len(info) > 1 and info[1].isdigit() else 0

        if not force_replace and script_mtime <= old_mtime:
            log.debug('Istanza aggiornata già attiva (PID %d), esco.', old_pid)
            sys.exit(0)

        log.info('Nuova versione: chiudo la vecchia istanza PID %d', old_pid)
        if is_parser_process(old_pid):
            send_signal(old_pid, signal.SIGTERM)          # uscita pulita
        if not wait_for_lock(fd, 15):
            if is_parser_process(old_pid):
                send_signal(old_pid, signal.SIGKILL)      # forzata
            if not wait_for_lock(fd, 5):
                log.info('Impossibile chiudere la vecchia istanza PID %d, esco.', old_pid)
                sys.exit(1)
        log.info('Vecchia istanza PID %d terminata.', old_pid)

    # Registro chi sono e quale versione dello script sto eseguendo
    os.ftruncate(fd, 0)
    os.pwrite(fd, f'{os.getpid()} {script_mtime}'.encode(), 0)
    os.fsync(fd)
    return fd


# ---- DB: connessione persistente con riconnessione automatica ----

class LogDb:
    def __init__(self) -> None:
        self.db: pymysql.connections.Connection | None = None

    def _connect(self) -> None:
        self.db = pymysql.connect(
            host=os.environ['hHOST'],
            user=os.environ['hUSER'],
            password=os.environ['hPASSWORD'],
            database=os.environ['hDATABASE'],
            charset='utf8mb4',
            autocommit=True,
            connect_timeout=10,
        )

    def insert(self, topic: str, msg: str) -> None:
        for attempt in (1, 2):                 # un solo nuovo tentativo
            try:
                if self.db is None:
                    self._connect()
                with self.db.cursor() as cur:
                    cur.execute('INSERT INTO mqtt_Log (topic, msg) VALUES (%s, %s)', (topic, msg))
                return
            except pymysql.MySQLError:
                self.close()                   # forza la riconnessione al prossimo giro
                if attempt == 2:
                    raise

    def close(self) -> None:
        if self.db is not None:
            try:
                self.db.close()
            except Exception:
                pass
            self.db = None


# ---- MQTT ----

def run() -> int:
    db = LogDb()
    stop = threading.Event()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID)

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.info('Connessione MQTT rifiutata: %s', reason_code)
            return
        # Ad ogni (ri)connessione: stato online e nuova sottoscrizione
        client.publish(TOPIC_STATUS, 'online', qos=1, retain=True)
        client.subscribe(TOPIC_LOG, qos=1)
        log.info('Connesso, in ascolto su %s', TOPIC_LOG)

    def on_disconnect(client, userdata, flags, reason_code, properties):
        if not stop.is_set():
            log.info('Disconnesso (%s), riconnessione in corso...', reason_code)

    def on_message(client, userdata, msg):
        message = msg.payload.decode('utf-8', errors='replace')
        log.debug('Ricevuto su [%s]: %s', msg.topic, message)

        if SKIP_RE.search(message):
            return
        try:
            db.insert(msg.topic, message)
        except Exception as e:
            log.info('Errore DB: %s', e)
            return
        client.publish(TOPIC_COMM, f'Messaggio ricevuto su [{msg.topic}]: {message}', qos=0)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    # Arresto pulito su kill / Ctrl+C
    def handle_signal(signum, frame):
        stop.set()
    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    exit_code = 0
    try:
        client.username_pw_set(os.environ['MQTT_US'], os.environ['MQTT_PW'])
        client.tls_set(ca_certs=str(CA_FILE))  # verifica certificato e hostname
        client.will_set(TOPIC_STATUS, 'offline', qos=1, retain=True)
        client.reconnect_delay_set(min_delay=2, max_delay=60)
        # connect_async + loop_start: il thread di rete si connette e si
        # riconnette da solo all'infinito (anche se il broker è giù all'avvio)
        client.connect_async(os.environ['MQTT_HOST'], MQTT_PORT, keepalive=60)
        client.loop_start()
        while not stop.wait(1):
            pass
    except Exception as e:
        log.info('Errore MQTT: %s', e)
        exit_code = 1
    finally:
        try:
            if client.is_connected():
                client.publish(TOPIC_STATUS, 'offline', qos=1, retain=True).wait_for_publish(5)
            client.disconnect()
        except Exception:
            pass
        client.loop_stop()
        db.close()
        log.info('Uscita dal loop MQTT.')
    return exit_code


def main() -> None:
    ap = argparse.ArgumentParser(description='Daemon MQTT -> DB')
    ap.add_argument('--foreground', '-f', action='store_true', help='non si stacca dal terminale')
    ap.add_argument('--replace', action='store_true', help="sostituisce l'istanza attiva")
    args = ap.parse_args()

    if not args.foreground:
        daemonize()
    setup_logging()

    lock_fd = acquire_instance_lock(args.replace)   # resta aperto per tutta la vita del processo
    log.info('Avvio processo PID %d', os.getpid())
    try:
        sys.exit(run())
    finally:
        os.close(lock_fd)


if __name__ == '__main__':
    main()
