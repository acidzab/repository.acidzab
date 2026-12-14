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

# attesa senza nuovi OnUpdate prima di lanciare un unico align con tutto il raccolto
quiet_seconds = 5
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


class CentralEvents:
    """
    Traduce le notifiche del Kodi centrale nelle operazioni da eseguire:
    - scansione che ha aggiunto, aggiornato o rimosso brani o album -> 'scan' (sync completo);
    - OnUpdate fuori da una scansione (Set*Details) o di soli artisti (RefreshArtist,
      che per Kodi è anch'esso una scansione) -> raccolti e restituiti da take_pending.
    """

    def __init__(self):
        self.scanning = False
        self.library_changed = False
        self.pending = {}
        self.last_update = 0

    def on_notification(self, method, data, now):
        if method == 'AudioLibrary.OnScanStarted':
            self.scanning = True
            self.library_changed = False
        elif method == 'AudioLibrary.OnScanFinished':
            self.scanning = False
            if self.library_changed:
                self.library_changed = False
                # il sync completo copre anche gli aggiornamenti raccolti nel frattempo
                self.pending.clear()
                return 'scan'
        elif method == 'AudioLibrary.OnUpdate':
            media_type = data.get('type')
            if data.get('transaction'):
                # connessione aperta a scansione già avviata: OnScanStarted perso
                self.scanning = True
            if self.scanning and media_type in ('song', 'album'):
                self.library_changed = True
            elif media_type in ('song', 'album', 'artist') and data.get('id') is not None:
                self.pending.setdefault(media_type, set()).add(data.get('id'))
                self.last_update = now
        elif method == 'AudioLibrary.OnRemove':
            # clean via scansione su path inesistente (cleanOnUpdate): arrivano solo OnRemove dei brani
            if data.get('transaction'):
                self.scanning = True
            if self.scanning and data.get('type') in ('song', 'album'):
                self.library_changed = True
        return None

    def take_pending(self, now):
        if self.scanning or not self.pending or now - self.last_update < quiet_seconds:
            return None
        pending, self.pending = self.pending, {}
        return pending


def get_song_folders(songs):
    return {song.get('file').rsplit('/', 1)[0] + '/' for song in songs if song.get('file')}


def get_paths_to_align(pending):
    paths = set()
    for song_id in pending.get('song', ()):
        payload = {"jsonrpc": "2.0", "id": "1", "method": "AudioLibrary.GetSongDetails",
                   "params": {"songid": song_id, "properties": ["file"]}}
        song = db_scan.execute_from_central_kodi_webserver(db_params, payload).get('result', {}).get('songdetails')
        paths |= get_song_folders([song or {}])
    for filter_key, media_type in (('albumid', 'album'), ('artistid', 'artist')):
        for media_id in pending.get(media_type, ()):
            payload = {"jsonrpc": "2.0", "id": "1", "method": "AudioLibrary.GetSongs",
                       "params": {"filter": {filter_key: media_id}, "properties": ["file"]}}
            songs = db_scan.execute_from_central_kodi_webserver(db_params, payload).get('result', {}).get('songs')
            paths |= get_song_folders(songs or [])
    return sorted(paths)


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


def align_pending(pending):
    try:
        paths = get_paths_to_align(pending)
    except Exception as e:
        log(f"Impossibile ricavare i percorsi da allineare per {pending}: {e}")
        return
    if not paths:
        # senza percorsi handle_message farebbe un init completo: non è quello che è cambiato
        log(f"Nessun percorso da allineare per {pending}")
        return
    handle_message({'operation': 'align', 'paths': paths})


def open_central_channel():
    if not notification_server:
        raise ValueError("notificationserver mancante in centralsettings.json")
    # certificati di certifi (già presente tramite requests): su alcune piattaforme (es. Android)
    # Python non trova i certificati di sistema e le connessioni wss fallirebbero
    channel = websocket.create_connection(notification_server, timeout=10, sslopt={'ca_certs': certifi.where()})
    channel.settimeout(1)  # recv a passi di 1s per controllare chiusura, ping e align in attesa
    log(f"Servizio avviato, in ascolto su {notification_server}")
    return channel


def listen_central_events(channel, should_stop):
    events = CentralEvents()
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
            method = message.get('method')
            if method:  # le risposte (es. al ping) non hanno method
                data = (message.get('params') or {}).get('data') or {}
                if events.on_notification(method, data, now) == 'scan':
                    handle_message({'operation': 'scan'})
        except websocket.WebSocketTimeoutException:
            idle = now - last_received
            if idle > dead_after:
                raise ConnectionError(f"Nessuna risposta dal Kodi centrale da {int(idle)}s")
            if idle > ping_after and not pinged:
                channel.send(ping_payload)
                pinged = True

        pending = events.take_pending(time.monotonic())
        if pending:
            align_pending(pending)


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
