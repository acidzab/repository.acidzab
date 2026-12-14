import codecs
import json
import socket
import time
import uuid
from urllib.parse import urlparse

import db_scan
import xbmc
import xbmcaddon
import xbmcgui

db_params = db_scan.get_db_params()
# server delle notifiche JSON-RPC del Kodi centrale (es. tcp://host:9090), sul centrale
# va abilitato "Consenti controllo remoto da applicazioni su altri sistemi"
notification_server = urlparse(db_params.get('notificationserver') or '')
central_host = notification_server.hostname
central_port = notification_server.port

# Backoff tra i tentativi di riconnessione (secondi)
initial_delay = 5
max_delay = 60

# attesa senza nuovi OnUpdate prima di lanciare un unico align con tutto il raccolto
quiet_seconds = 5
# Kodi non manda keepalive: dopo ping_after secondi di silenzio mando un ping,
# se non arriva nulla entro dead_after la connessione è considerata morta (es. half-open)
ping_after = 30
dead_after = 60
ping_payload = json.dumps({"jsonrpc": "2.0", "method": "JSONRPC.Ping", "id": "scan.checker"}).encode('utf-8')
max_buffer = 1024 * 1024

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


def parse_messages(buffer, decoder):
    # Kodi manda oggetti JSON concatenati senza separatori
    messages = []
    buffer = buffer.lstrip()
    while buffer:
        try:
            message, end = decoder.raw_decode(buffer)
        except ValueError:
            break  # oggetto incompleto, aspetta altri byte
        messages.append(message)
        buffer = buffer[end:].lstrip()
    return messages, buffer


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
    if not central_host or not central_port:
        raise ValueError(f"notificationserver non valido in centralsettings.json: {db_params.get('notificationserver')!r}")
    sock = socket.create_connection((central_host, central_port), timeout=5)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    sock.settimeout(1)  # recv a passi di 1s per controllare chiusura, ping e align in attesa
    log(f"Servizio avviato, in ascolto su {central_host}:{central_port}")
    return sock


def listen_central_events(sock, should_stop):
    events = CentralEvents()
    decoder = json.JSONDecoder()
    text_decoder = codecs.getincrementaldecoder('utf-8')()
    buffer = ''
    last_received = time.monotonic()
    pinged = False

    while not should_stop():
        now = time.monotonic()
        try:
            chunk = sock.recv(65536)
            if not chunk:
                log("Connessione chiusa dal Kodi centrale")
                return
            last_received = now
            pinged = False
            buffer += text_decoder.decode(chunk)
            messages, buffer = parse_messages(buffer, decoder)
            if len(buffer) > max_buffer:
                log("Buffer JSON-RPC non valido, lo scarto")
                buffer = ''
            for message in messages:
                method = message.get('method')
                if not method:
                    continue  # risposte (es. al ping)
                data = (message.get('params') or {}).get('data') or {}
                if events.on_notification(method, data, now) == 'scan':
                    handle_message({'operation': 'scan'})
        except socket.timeout:
            idle = now - last_received
            if idle > dead_after:
                raise ConnectionError(f"Nessuna risposta dal Kodi centrale da {int(idle)}s")
            if idle > ping_after and not pinged:
                sock.sendall(ping_payload)
                pinged = True

        pending = events.take_pending(time.monotonic())
        if pending:
            align_pending(pending)


def close_central_channel(sock):
    try:
        sock.close()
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
        sock = None
        try:
            sock = open_central_channel()
            delay = initial_delay  # connessione riuscita: reset del backoff
            listen_central_events(sock, should_stop)
            if not is_active_instance(token):
                log("Subentrata una nuova istanza, chiudo la connessione")
                break
        except Exception as e:
            log(f"Errore ricezione notifiche dal Kodi centrale: {e}")
        finally:
            if sock is not None:
                close_central_channel(sock)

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
