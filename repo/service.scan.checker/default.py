import json
import time
import uuid

import certifi
import db_scan
import websocket
import xbmc
import xbmcaddon
import xbmcgui

db_params = db_scan.get_db_params()
# WebSocket JSON-RPC del Kodi centrale (es. ws://host:9090/jsonrpc o wss://dominio/jsonrpc), sul centrale
# va abilitato "Consenti controllo remoto da applicazioni su altri sistemi"
notification_server = db_params.get('notificationserver')

# Backoff tra i tentativi di riconnessione (secondi)
initial_delay = 5
max_delay = 60

# notifica custom emessa sul centrale a fine pipeline (scan, refresh artisti, loghi label, art server) con
# JSONRPC.NotifyAll {"sender": ..., "message": "OnCentralSyncFinished", "data": {"operation": "scan"|"align", "paths": [...]}}
# arriva come metodo Other.<message>; senza data si assume un sync completo
sync_finished_method = 'Other.OnCentralSyncFinished'

# Kodi non manda keepalive: dopo ping_after secondi di silenzio mando un ping (tiene viva
# anche la connessione verso proxy come Cloudflare, che chiudono dopo 100s di inattività),
# se non arriva nulla entro dead_after la connessione è considerata morta (es. half-open)
ping_after = 30
dead_after = 60
ping_payload = json.dumps({"jsonrpc": "2.0", "method": "JSONRPC.Ping", "id": "scan.checker"})

# Property sulla Home window (condivisa tra tutti gli interpreti Python di Kodi)
# che identifica l'istanza attiva: l'ultima avviata subentra, le precedenti
# se ne accorgono e chiudono la propria connessione.
home_window = xbmcgui.Window(10000)
instance_property = 'service.scan.checker.instance'


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def execute_addon_with_builtin(addon_id, params=None):
    builtin_cmd = f'RunAddon({addon_id},{params})' if params else f'RunAddon({addon_id})'
    xbmc.executebuiltin(builtin_cmd, True)


def claim_instance():
    token = uuid.uuid4().hex
    previous = home_window.getProperty(instance_property)
    if previous:
        log(f"Trovata istanza precedente ({previous}), subentro e la faccio terminare")
    home_window.setProperty(instance_property, token)
    return token


def is_active_instance(token):
    return home_window.getProperty(instance_property) == token


def release_instance(token):
    # libera la property solo se nel frattempo non è subentrata un'altra istanza
    if is_active_instance(token):
        home_window.clearProperty(instance_property)


def handle_message(message):
    # Verifica che non ci sia già una scansione in corso
    if xbmc.getCondVisibility('Library.IsScanningMusic'):
        log("Scansione già in corso, ignoro il comando")
        return
    operation = message.get('operation')
    paths = message.get('paths')
    if operation == "scan":
        log('È stata effettuata una scansione, procediamo ad effettuare la scansione')
        execute_addon_with_builtin('service.autoexec.library.sync')
    elif operation == "align":
        log('È stato richiesto un allineamento dei dati col db centrale')
        params = db_scan.encode_string('?mode=init', safe_chars='()!')
        if paths:
            query_string = ';'.join([f"path={path}" for path in paths if path])
            params = db_scan.encode_string(f'?{query_string};mode={operation}', safe_chars='()!')
        execute_addon_with_builtin('script.scanner.trigger', params)
    else:
        log(f"Comando sconosciuto: {message}")


def open_central_channel():
    if not notification_server:
        raise ValueError("notificationserver mancante in centralsettings.json")
    # certificati di certifi (già presente tramite requests): su alcune piattaforme (es. Android)
    # Python non trova i certificati di sistema e le connessioni wss fallirebbero
    channel = websocket.create_connection(notification_server, timeout=10, sslopt={'ca_certs': certifi.where()})
    channel.settimeout(1)  # recv a passi di 1s per controllare chiusura e ping
    log(f"Servizio avviato, in ascolto su {notification_server}")
    return channel


def listen_central_events(channel, should_stop):
    last_received = time.monotonic()
    pinged = False

    while not should_stop():
        now = time.monotonic()
        try:
            frame = channel.recv()
            last_received = now
            pinged = False
            # Kodi manda una notifica per messaggio WebSocket
            try:
                message = json.loads(frame)
            except ValueError as e:
                log(f"Messaggio JSON-RPC non valido: {e}")
                continue
            if message.get('method') == sync_finished_method:
                data = (message.get('params') or {}).get('data') or {'operation': 'scan'}
                if isinstance(data, dict):
                    handle_message(data)
                else:
                    log(f"Dati della notifica non validi: {data!r}")
        except websocket.WebSocketTimeoutException:
            idle = now - last_received
            if idle > dead_after:
                raise ConnectionError(f"Nessuna risposta dal Kodi centrale da {int(idle)}s")
            if idle > ping_after and not pinged:
                channel.send(ping_payload)
                pinged = True


def close_central_channel(channel):
    try:
        channel.close()
    except Exception:
        pass


def execute_service():
    addon_name = xbmcaddon.Addon().getAddonInfo('name')
    log(addon_name)
    monitor = xbmc.Monitor()
    delay = initial_delay
    token = claim_instance()

    def should_stop():
        return monitor.abortRequested() or not is_active_instance(token)

    while not should_stop():
        channel = None
        try:
            channel = open_central_channel()
            delay = initial_delay  # connessione riuscita: reset del backoff
            listen_central_events(channel, should_stop)
            if not is_active_instance(token):
                log("Subentrata una nuova istanza, chiudo la connessione")
                break
        except Exception as e:
            log(f"Errore ricezione notifiche dal Kodi centrale: {e}")
        finally:
            if channel is not None:
                close_central_channel(channel)

        # attesa prima della riconnessione, interrompibile alla chiusura di Kodi
        log(f"Riconnessione con il Kodi centrale tra {delay}s")
        waited = 0
        while waited < delay and not should_stop():
            if monitor.waitForAbort(1):
                break
            waited += 1
        delay = min(delay * 2, max_delay)

    release_instance(token)
    log("Servizio terminato")


if __name__ == "__main__":
    execute_service()
