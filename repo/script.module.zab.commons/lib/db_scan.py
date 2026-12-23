import json
import re
import sqlite3
import sys
from contextlib import contextmanager
from urllib.parse import unquote, quote, parse_qs

import requests
import xbmc
import xbmcvfs
from requests import auth

kodi_local_db_path = xbmcvfs.translatePath('special://userdata/Database/')
view_modes_db = 'viewmodes'
texture_db = 'textures'
music_db = 'music'
addons_db = 'addons'
video_db = 'videos'
epg_db = 'epg'
tv_db = 'tv'

def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def convert_from_davs_to_smb(davs_path):
    db_params = get_db_params()
    smb_source_base = db_params.get('sambasource')
    webdav_source_base = db_params.get('webdavsource')
    unquoted_davs = unquote(davs_path)
    # fuori dalla sorgente webdav (o già samba) il path resta com'è invece di subire sostituzioni a metà
    if not webdav_source_base or not unquoted_davs.startswith(webdav_source_base):
        return davs_path
    return f'{smb_source_base}{unquoted_davs[len(webdav_source_base):]}'


# Funzione per dividere in chunk
def split_json(data, max_size=40960):
    chunks = []
    current_chunk = []
    current_size = 0

    for item in data:
        item_size = len(json.dumps(item).encode('utf-8'))
        if current_size + item_size >= max_size:
            chunks.append(current_chunk)
            current_chunk = []
            current_size = 0
        current_chunk.append(item)
        current_size += item_size

    if current_chunk:
        chunks.append(current_chunk)

    return chunks


# fa l'encoding di una stringa nel modo che piace a Kodi
# considerando lo slash come carattere da codificare a differenza di () e !
# inoltre i parametri di codifica degli uri devono essere in minuscolo
def encode_string(string_to_encode, safe_chars='()=!$,*+:@/&\''):
    encoded_string = re.sub(r'%[0-9A-F]{2}', lambda mo: mo.group().lower(), quote(string_to_encode, safe_chars))
    # Sostituisci manualmente il carattere `~` con la sua codifica
    # encoded_string = encoded_string.replace('~', '%7e')
    return encoded_string


# come URIUtils::URLEncode di Kodi (Piers, RFC1738): restano solo ASCII alfanumerici e -._!(),
# il resto byte per byte UTF-8 in %xx minuscolo
def kodi_url_encode(value):
    return ''.join(chr(b) if chr(b).isascii() and (chr(b).isalnum() or chr(b) in '-._!()') else f'%{b:02x}'
                   for b in value.encode('utf-8'))


# come CImageFileURL::ToString di Kodi: image://[tipo@]<path codificato>/ (es. tipo 'music' per le art embedded)
def to_kodi_image_url(file_path, special_type=''):
    user = f'{kodi_url_encode(special_type)}@' if special_type else ''
    return f'image://{user}{kodi_url_encode(file_path)}/'


def convert_from_smb_to_davs(smb_path):
    db_params = get_db_params()
    smb_source_base = db_params.get('sambasource')
    webdav_source_base = db_params.get('webdavsource')
    # fuori dalla sorgente samba (o già webdav) il path resta com'è invece di finire codificato sotto la base dav
    if not smb_source_base or not smb_path.startswith(smb_source_base):
        return smb_path
    dav_path = encode_string(smb_path[len(smb_source_base):])
    dav_path = f'{webdav_source_base}{dav_path}'
    return dav_path


def read_params():
    # Leggi i parametri passati
    parsed_params = {}
    params_string = sys.argv[1] if len(sys.argv) > 1 else None
    if params_string:
        # Estrai i parametri dalla query string
        # devo fare doppia codifica sulle + perchè parse_qs me le traduce poi come spazi
        params_string = params_string.replace('%2b', encode_string('%2b', safe_chars='()!'))
        params_string = unquote(params_string)
        parsed_params = parse_qs(params_string.lstrip('?'), separator=';')
    return parsed_params


def get_exec_mode():
    # exec mode possono essere o scan o init
    exec_mode = None
    parsed_params = read_params()
    if parsed_params and parsed_params.get('mode'):
        exec_mode = parsed_params.get('mode')[0]
    return exec_mode


def get_paths_from_params():
    paths_from_params = []
    parsed_params = read_params()
    if parsed_params and parsed_params.get('path'):
        paths_from_params = parsed_params.get('path')
    return paths_from_params


def execute_from_central_kodi_webserver(db_params, payload):
    headers = {
        'content-type': 'application/json;'
    }
    central_kodi_host = db_params.get('serverhost')
    central_kodi_server_user = db_params.get('rpcserveruser')
    central_kodi_server_password = db_params.get('rpcserverpass')
    basic_auth = auth.HTTPBasicAuth(central_kodi_server_user, central_kodi_server_password)
    kodi_instance = f'{central_kodi_host}'
    response = requests.post(kodi_instance, headers=headers, json=payload, auth=basic_auth)
    response.raise_for_status()
    return response.json()


def execute_from_db_gateway(db_params, api_path, http_verb, payload=None, query_params=None):
    headers = {
        'content-type': 'application/json;'
    }
    db_gateway_host = db_params.get('dbgateway')
    db_gateway_user = db_params.get('dbgatewayuser')
    db_gateway_password = db_params.get('dbgatewaypass')
    basic_auth = auth.HTTPBasicAuth(db_gateway_user, db_gateway_password)
    api_to_call = f'{db_gateway_host}{api_path}'
    if http_verb == 'GET':
        response = requests.get(api_to_call, headers=headers, auth=basic_auth, params=query_params)
        response.raise_for_status()
        return response.json()
    elif http_verb == 'POST':
        response = requests.post(api_to_call, headers=headers, json=payload, auth=basic_auth, params=query_params)
        response.raise_for_status()
        return response.json()
    elif http_verb == 'DELETE':
        response = requests.delete(api_to_call, headers=headers, json=payload, auth=basic_auth, params=query_params)
        response.raise_for_status()
        return response.json()
    return None


# --- Gateway OpenSubsonic (playlist centrali) ---
# centralplaylist: abilita le playlist centrali,
# centralplaylisthost: indirizzo del gateway (es. http://host:4040),
# centralplaylistapikey: API key dell'utente,
# centralplaylistuser: utente proprietario delle playlist (serve a riconoscere le proprie tra quelle pubbliche)
subsonic_client_name = 'kodi-client'
subsonic_api_version = '1.16.1'
playlist_invalid_chars = re.compile(r'[\\/:*?"<>|\x00-\x1f]')


class SubsonicError(Exception):
    def __init__(self, code, message):
        super().__init__(f'Errore OpenSubsonic {code}: {message}')
        self.code = code


def is_central_playlist_enabled(db_params):
    return bool(db_params.get('centralplaylist') and db_params.get('centralplaylisthost')
                and db_params.get('centralplaylistapikey') and db_params.get('centralplaylistuser'))


def _subsonic_url(db_params, endpoint):
    base_url = db_params.get('centralplaylisthost').rstrip('/').removesuffix('/rest')
    return f'{base_url}/rest/{endpoint}'


def _check_subsonic_response(response):
    response.raise_for_status()
    if 'json' not in response.headers.get('content-type', ''):
        return None
    body = response.json().get('subsonic-response', {})
    if body.get('status') != 'ok':
        error = body.get('error') or {}
        raise SubsonicError(error.get('code'), error.get('message'))
    return body


def execute_from_subsonic_gateway(db_params, endpoint, params=None, raw=False):
    """
    Chiama un endpoint OpenSubsonic del gateway delle playlist, autenticandosi con l'API key.
    I parametri viaggiano come form (estensione formPost), così le liste di brani non hanno limiti di lunghezza.
    Con raw=True restituisce il testo della risposta (es. exportPlaylist), altrimenti il subsonic-response.
    """
    form = {'apiKey': db_params.get('centralplaylistapikey'), 'c': subsonic_client_name,
            'v': subsonic_api_version, 'f': 'json'}
    form.update({key: value for key, value in (params or {}).items() if value is not None})
    response = requests.post(_subsonic_url(db_params, endpoint), data=form, timeout=60)
    body = _check_subsonic_response(response)
    if raw:
        if body is not None:
            raise SubsonicError(None, f'Risposta inattesa da {endpoint}')
        response.encoding = 'utf-8'
        return response.text
    return body


def playlist_file_name(playlist_name):
    """Nome del file della playlist (senza estensione) come lo scrive l'export del gateway."""
    return playlist_invalid_chars.sub('_', playlist_name).strip(' .') or 'playlist'


def get_central_playlists(db_params):
    """
    Playlist del gateway visibili all'utente, una per nome di file: a parità di nome vince quella dell'utente
    configurato (o comunque una modificabile) su quelle pubbliche degli altri.
    """
    user = (db_params.get('centralplaylistuser') or '').lower()
    body = execute_from_subsonic_gateway(db_params, 'getPlaylists')
    playlists = (body.get('playlists') or {}).get('playlist') or []

    def is_own(playlist):
        return playlist.get('owner', '').lower() == user if user else not playlist.get('readonly')

    by_name = {}
    for playlist in sorted(playlists, key=is_own):
        by_name[playlist_file_name(playlist.get('name'))] = playlist
    for playlist in by_name.values():
        playlist['own'] = is_own(playlist)
    return by_name


def get_central_song_ids(db_params, paths):
    """ID OpenSubsonic (mf-<songid del Kodi centrale>) dei brani per percorso smb, con una chiamata JSON-RPC in batch."""
    if not paths:
        return {}
    calls = []
    for index, path in enumerate(paths):
        cut = path.rfind('/') + 1
        calls.append({'jsonrpc': '2.0', 'id': index, 'method': 'AudioLibrary.GetSongs',
                      'params': {'filter': {'and': [{'field': 'path', 'operator': 'is', 'value': path[:cut]},
                                                    {'field': 'filename', 'operator': 'is', 'value': path[cut:]}]},
                                 'limits': {'start': 0, 'end': 1}}})
    responses = execute_from_central_kodi_webserver(db_params, calls)
    by_index = {response.get('id'): response for response in responses} if isinstance(responses, list) else {}
    song_ids = {}
    for index, path in enumerate(paths):
        songs = (by_index.get(index, {}).get('result') or {}).get('songs')
        if songs:
            song_ids[path] = f"mf-{songs[0]['songid']}"
        else:
            log(f'Brano non trovato nella libreria: {path}')
    return song_ids


def get_db_params():
    central_settings_path = xbmcvfs.translatePath('special://userdata/centralsettings.json')
    with xbmcvfs.File(central_settings_path) as f:
        central_settings = json.load(f)
    return central_settings


def get_latest_kodi_dbs():
    """
    Restituisce i database più aggiornati di Kodi presenti nella cartella Database.

    :return: dict con {Db: Nome db aggiornato}
    """
    results = {}
    results[addons_db] = xbmc.getDatabaseName(addons_db)
    results[epg_db] = xbmc.getDatabaseName(epg_db)
    results[music_db] = xbmc.getDatabaseName(music_db)
    results[texture_db] = xbmc.getDatabaseName(texture_db)
    results[tv_db] = xbmc.getDatabaseName(tv_db)
    results[video_db] = xbmc.getDatabaseName(video_db)
    results[view_modes_db] = xbmc.getDatabaseName(view_modes_db)
    return results


def get_db_path(db_name):
    db_versions = get_latest_kodi_dbs()
    db_name = db_versions.get(db_name)
    db_path = f'special://userdata/Database/{db_name}.db'
    return xbmcvfs.translatePath(db_path)


@contextmanager
def open_local_db(db_type):
    # connessione unica per un blocco di lavoro: commit all'uscita, rollback in caso di eccezione, chiusura sempre
    pragma_synchronous = 'PRAGMA synchronous=NORMAL;'
    db_path = get_db_path(db_type)
    sqlite_db = sqlite3.connect(db_path)
    sqlite_db.row_factory = sqlite3.Row
    sqlite_db.set_trace_callback(log)
    try:
        sqlite_db.execute(pragma_synchronous)
        yield sqlite_db
        sqlite_db.commit()
    except Exception:
        sqlite_db.rollback()
        raise
    finally:
        sqlite_db.close()


def execute_on_db(sqlite_db, query, params=None, execute_many=False):
    sqlite_db_cursor = sqlite_db.cursor()
    try:
        if params:
            if execute_many:
                sqlite_db_cursor.executemany(query, params)
            else:
                sqlite_db_cursor.execute(query, params)
        else:
            sqlite_db_cursor.execute(query)
        return sqlite_db_cursor.fetchall()
    finally:
        sqlite_db_cursor.close()


def connect_and_execute_to_local_db(db_type, query, params=None, execute_many=False):
    with open_local_db(db_type) as sqlite_db:
        return execute_on_db(sqlite_db, query, params, execute_many)


def get_album_ids_by_paths(paths):
    """Id degli album con brani nelle cartelle indicate (sottocartelle comprese), dal db e senza elencare i file."""
    query = '''
            SELECT DISTINCT song.idAlbum
            FROM song
                     JOIN path ON path.idPath = song.idPath
            WHERE INSTR(path.strPath, ?) = 1'''
    id_albums = {}
    with open_local_db(music_db) as sqlite_db:
        for path in paths:
            id_albums.update(dict.fromkeys(row['idAlbum'] for row in execute_on_db(sqlite_db, query, (path,))))
    return list(id_albums)


def configure_local_dbs():
    kodi_dbs = get_latest_kodi_dbs()
    pragma_wal_query = 'PRAGMA journal_mode=WAL;'
    for db_type in kodi_dbs:
        with open_local_db(db_type) as sqlite_db:
            sqlite_db.execute(pragma_wal_query)


# una bella compattata al db non guasta dopo tutto questo smarmellaio
def compact_db(db_type):
    db_path = get_db_path(db_type)
    db = sqlite3.connect(db_path)
    db.set_trace_callback(log)
    db_cursor = db.cursor()
    query = '''VACUUM'''
    db_cursor.execute(query)
    db.commit()
    db_cursor.close()
    db.close()
