import json
import os.path
import sqlite3
from datetime import datetime, timedelta

import xbmc
import xbmcaddon
import xbmcgui
import xbmcvfs

import db_scan

addon_name = xbmcaddon.Addon().getAddonInfo('name')
sqlite_params_limit = 999
mariadb_params_limit = 1000
# oltre questa soglia allo scanner trigger si passano le sorgenti coinvolte invece delle singole cartelle
max_single_paths = 100


class ScanMonitor(xbmc.Monitor):
    def __init__(self):
        super(ScanMonitor, self).__init__()
        self.scan_finished = False

    def onNotification(self, sender, method, data):
        if sender == 'script.scanner.trigger' and method == 'Other.OnScanAndAlignFinished':
            self.scan_finished = True

    def wait_for_scan(self):
        """Attende il completamento della scansione"""
        while not self.scan_finished and not self.abortRequested():
            self.waitForAbort(0.5)  # controlla ogni 500ms
        return not self.abortRequested()

    def reset(self):
        """Reset per la prossima scansione"""
        self.scan_finished = False


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def execute_addon_with_builtin(addon_id, params=None):
    builtin_cmd = f'RunAddon({addon_id},{params})' if params else f'RunAddon({addon_id})'
    xbmc.executebuiltin(builtin_cmd, True)


def get_properties(call_central, db_params):
    json_payload = {
        "id": "1",
        "jsonrpc": "2.0",
        "method": "AudioLibrary.GetProperties",
        "params": {
            "properties": [
                "librarylastupdated"
            ]
        }
    }
    if call_central:
        props = db_scan.execute_from_central_kodi_webserver(db_params, json_payload).get('result')
    else:
        props = json.loads(xbmc.executeJSONRPC(json.dumps(json_payload, ensure_ascii=False))).get('result')
    return props


def get_central_paths(db_params):
    query_results = db_scan.execute_from_db_gateway(db_params, '/kodi-clients/library-paths', 'GET')
    paths = {result.get('strPath') for result in query_results}
    return paths


def get_album_infos(use_central, db_params, sources, central_paths):
    album_infos = []
    query = '''SELECT idAlbum, strMusicBrainzAlbumID
               FROM album'''
    if use_central:
        query_results = db_scan.execute_from_db_gateway(db_params, '/kodi-clients/albums-info', 'GET')
    else:
        query_results = db_scan.connect_and_execute_to_local_db(db_scan.music_db, query)
    if query_results:
        paths_by_id_album = get_album_path_by_id(list(), use_central, db_params, True, sources, central_paths)
        for result in query_results:
            album_info = {'mbid': result['strMusicBrainzAlbumID'], 'path': paths_by_id_album.get(result['idAlbum'])}
            album_infos.append(album_info)
    return album_infos


def read_local_playlist(playlist_path):
    if not xbmcvfs.exists(playlist_path):
        return None
    with xbmcvfs.File(playlist_path) as f:
        return f.read()


def sync_playlists_from_central(db_params):
    """Allinea le playlist musicali locali a quelle del gateway OpenSubsonic (export M3U8 con i percorsi di Kodi)."""
    # si lavora sul percorso tradotto: su Kodi 22 la lettura di xbmcvfs.File su special:// può restituire 0 byte
    playlist_folder = xbmcvfs.translatePath('special://profile/playlists/music/')
    if not xbmcvfs.exists(playlist_folder):
        xbmcvfs.mkdirs(playlist_folder)
    central_playlists = db_scan.get_central_playlists(db_params)
    central_files = set()
    for file_name, playlist in central_playlists.items():
        local_file = f'{file_name}.m3u8'
        central_files.add(local_file)
        content = db_scan.execute_from_subsonic_gateway(db_params, 'exportPlaylist', {'id': playlist.get('id')},
                                                        raw=True)
        local_path = f'{playlist_folder}{local_file}'
        # si riscrive solo ciò che è cambiato
        if read_local_playlist(local_path) != content:
            with xbmcvfs.File(local_path, 'w') as f:
                f.write(content)
            log(f'Playlist aggiornata dal gateway: {local_file}')
    dirs, files = xbmcvfs.listdir(playlist_folder)
    for local_playlist in [*dirs, *files]:
        is_m3u = os.path.splitext(local_playlist)[1].lower() in ('.m3u', '.m3u8')
        if is_m3u and local_playlist not in central_files:
            xbmcvfs.delete(f'{playlist_folder}{local_playlist}')
            log(f'Playlist rimossa perché non più presente sul gateway: {local_playlist}')


def get_incomplete_albums(db_params):
    """MBID degli album presenti in locale con un numero di tracce diverso dal centrale: {mbid: (locali, centrali)}"""
    query = '''
            SELECT album.strMusicBrainzAlbumID AS mbid, COUNT(*) AS tracks
            FROM song
                     JOIN album ON album.idAlbum = song.idAlbum
            GROUP BY album.strMusicBrainzAlbumID'''
    central_results = db_scan.execute_from_db_gateway(db_params, '/kodi-clients/albums-tracks-count', 'GET')
    central_tracks = {row.get('mbid'): row.get('tracks') for row in central_results}
    local_tracks = {row['mbid']: row['tracks'] for row in
                    db_scan.connect_and_execute_to_local_db(db_scan.music_db, query)}
    return {mbid: (local_tracks[mbid], tracks) for mbid, tracks in central_tracks.items()
            if mbid and mbid in local_tracks and local_tracks[mbid] != tracks}


def reset_paths_hash(paths, db_params):
    # senza azzerare l'hash Kodi salta le cartelle i cui file non sono cambiati, anche se i tag non erano stati letti
    if not paths or xbmc.getCondVisibility('Library.IsScanningMusic'):
        return
    use_webdav = db_params.get('sourcetype') == 'webdav'
    local_paths = [(db_scan.convert_from_smb_to_davs(path) if use_webdav else path,) for path in paths]
    query = "UPDATE path SET strHash = '' WHERE INSTR(strPath, ?) = 1"
    with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
        db_scan.execute_on_db(sqlite_db, query, local_paths, True)


def get_local_paths(db_params):
    use_webdav = db_params.get('sourcetype') == 'webdav'
    results = db_scan.connect_and_execute_to_local_db(db_scan.music_db, 'SELECT strPath FROM path')
    return {db_scan.convert_from_davs_to_smb(result['strPath']) if use_webdav else result['strPath'] for result in
            results}


def find_moved_folder(old_paths, new_paths, sources, local_paths, central_paths):
    """Cartella vecchia e nuova di un album spostato sul centrale, None se non è uno spostamento dell'intera cartella."""
    old_folder = get_album_common_path(old_paths, sources)
    new_folder = get_album_common_path(new_paths, sources)
    if not old_folder or not new_folder:
        return None
    # se sul centrale c'è ancora qualcosa nella vecchia cartella, spostarla trascinerebbe anche altri album
    if any(path.startswith(old_folder) for path in central_paths):
        return None
    # le sottocartelle devono ritrovarsi tutte nella nuova posizione
    moved_paths = {new_folder + path[len(old_folder):] for path in local_paths if path.startswith(old_folder)}
    return (old_folder, new_folder) if moved_paths and moved_paths <= central_paths else None


def relocate_path(old_path, new_path, db_params):
    """
    Sposta una cartella nel db locale senza passare dalla scansione, così id, ascolti e voti restano.
    Stessa logica della patch AudioLibrary.Relocate del centrale, che sui client non c'è; le copertine le allinea
    poi lo scanner trigger. Se non riesce ci pensa la scansione, come per un album nuovo.
    """
    if db_params.get('sourcetype') == 'webdav':
        old_path, new_path = db_scan.convert_from_smb_to_davs(old_path), db_scan.convert_from_smb_to_davs(new_path)
    if xbmc.getCondVisibility('Library.IsScanningMusic') or not xbmcvfs.exists(new_path):
        return False
    moved_query = 'SELECT idPath, ? || SUBSTR(strPath, LENGTH(?) + 1) AS strPath FROM path WHERE INSTR(strPath, ?) = 1'
    existing_query = '''
            SELECT idPath, EXISTS (SELECT 1 FROM song WHERE song.idPath = path.idPath) AS hasSongs
            FROM path
            WHERE strPath = ? AND INSTR(strPath, ?) <> 1'''
    # la cartella può essere finita sotto un'altra sorgente
    delete_sources_query = 'DELETE FROM album_source WHERE idAlbum IN (SELECT idAlbum FROM song WHERE idPath = ?)'
    insert_sources_query = '''
            INSERT OR IGNORE INTO album_source (idSource, idAlbum)
            SELECT DISTINCT source_path.idSource, song.idAlbum
            FROM song
                     JOIN path ON path.idPath = song.idPath
                     JOIN source_path ON INSTR(path.strPath, source_path.strPath) = 1
            WHERE song.idAlbum IN (SELECT idAlbum FROM song WHERE idPath = ?)'''
    try:
        with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
            moved = db_scan.execute_on_db(sqlite_db, moved_query, (new_path, old_path, old_path))
            existing = [row for path in moved
                        for row in db_scan.execute_on_db(sqlite_db, existing_query, (path['strPath'], old_path))]
            if not moved or any(row['hasSongs'] for row in existing):
                xbmc.log(f'Percorso non aggiornato da {old_path} a {new_path}: cartella di origine assente o '
                         f'destinazione già censita', xbmc.LOGWARNING)
                return False
            moved_ids = [(path['idPath'],) for path in moved]
            if existing:
                db_scan.execute_on_db(sqlite_db, 'DELETE FROM path WHERE idPath = ?',
                                      [(row['idPath'],) for row in existing], True)
            db_scan.execute_on_db(sqlite_db, 'UPDATE path SET strPath = ? WHERE idPath = ?',
                                  [(path['strPath'], path['idPath']) for path in moved], True)
            db_scan.execute_on_db(sqlite_db, delete_sources_query, moved_ids, True)
            db_scan.execute_on_db(sqlite_db, insert_sources_query, moved_ids, True)
    except sqlite3.Error as e:
        xbmc.log(f'Percorso non aggiornato da {old_path} a {new_path}: {e}', xbmc.LOGWARNING)
        return False
    xbmc.log(f'Percorso aggiornato da {old_path} a {new_path}', xbmc.LOGINFO)
    return True


def get_releases_to_align(db_params, sources, central_paths):
    central_albums = get_album_infos(True, db_params, sources, central_paths)
    local_albums = get_album_infos(False, db_params, sources, central_paths)
    # Crea dizionari con mbid come chiave e set di path come valore
    central_dict = {}
    for album in central_albums:
        mbid = album.get('mbid')
        if mbid not in central_dict:
            central_dict[mbid] = set()
        if album.get('path'):
            central_dict[mbid].update(album.get('path'))

    local_dict = {}
    for album in local_albums:
        mbid = album.get('mbid')
        if mbid not in local_dict:
            local_dict[mbid] = set()
        if album.get('path'):
            local_dict[mbid].update(album.get('path'))

    # Trova path da aggiungere e rimuovere per ogni mbid
    albums_to_add = []
    albums_to_remove = []

    # Path da aggiungere: presenti in central ma non in local
    for mbid, central_dirs in central_dict.items():
        local_paths = local_dict.get(mbid, set())
        paths_to_add = central_dirs - local_paths
        if paths_to_add:
            albums_to_add.append({'mbid': mbid, 'path': list(paths_to_add)})

    # Path da rimuovere: presenti in local ma non in central
    added_paths_by_mbid = {album.get('mbid'): album.get('path') for album in albums_to_add}
    all_local_paths = get_local_paths(db_params)
    for mbid, local_paths in local_dict.items():
        central_dirs = central_dict.get(mbid, set())
        paths_to_remove = local_paths - central_dirs
        if paths_to_remove:
            # album spostato: la nuova cartella resta tra quelle da scansionare, per allineare tag e artwork
            moved_folder = find_moved_folder(paths_to_remove, added_paths_by_mbid.get(mbid), sources, all_local_paths,
                                             central_paths) if mbid else None
            if moved_folder and relocate_path(*moved_folder, db_params):
                continue
            albums_to_remove.append({'mbid': mbid, 'path': list(paths_to_remove)})

    # Path degli album incompleti: stesso album su entrambe le istanze ma numero di tracce diverso
    incomplete_paths = set()
    for mbid, (local_tracks, central_tracks) in get_incomplete_albums(db_params).items():
        album_paths = central_dict.get(mbid, set())
        incomplete_paths.update(album_paths)
        xbmc.log(f'Album incompleto {mbid}: {local_tracks} tracce su {central_tracks} in '
                 f'{sorted(album_paths) or "cartella condivisa con altri album, da riscansionare a mano"}', xbmc.LOGINFO)
    reset_paths_hash(incomplete_paths, db_params)

    # Raccogli tutti i paths da scansionare
    paths_to_scan = [p for album in albums_to_add + albums_to_remove for p in album.get('path')]
    paths_to_scan.extend(incomplete_paths)

    message = f'Mancano i seguenti album {albums_to_add}'
    log(message)
    message = f'I seguenti album sono da rimuovere nel db locale {albums_to_remove}'
    log(message)
    return paths_to_scan


def get_sources(db_params):
    use_webdav = db_params.get('sourcetype') == 'webdav'
    json_payload = {
        "jsonrpc": "2.0",
        "method": "AudioLibrary.GetSources",
        "id": "1",
        "params": {
            "properties": [
                "file"
            ]
        }
    }
    sources = []
    get_sources_req = xbmc.executeJSONRPC(json.dumps(json_payload))
    response = json.loads(get_sources_req)
    if response.get('result'):
        sources = response.get('result').get('sources')
    return {db_scan.convert_from_davs_to_smb(source.get('file')) if use_webdav else source.get('file') for source in
            sources}


def build_scanner_params(paths, exec_mode, db_params, central_paths):
    paths = [path for path in paths if path]
    scope = ''
    if len(paths) > max_single_paths:
        sources = get_sources(db_params)
        # i path spariti dal centrale restano singoli: Kodi (con cleanonupdate) toglie dal db solo una cartella
        # inesistente passata direttamente, scansionando la sorgente non la visita.
        # Gli altri vengono sostituiti dalla loro sorgente; quelli fuori da ogni sorgente restano singoli
        paths = sorted({path if path not in central_paths
                        else next((source for source in sources if path.startswith(source)), path)
                        for path in paths})
        scope = ';scope=sources'
    query_string = ';'.join([f"path={path}" for path in paths])
    return db_scan.encode_string(f'?{query_string};mode={exec_mode}{scope}', safe_chars='()!')


def init_music_database():
    db_params = db_scan.get_db_params()
    paths_to_scan, central_paths = sync_paths_to_scan(db_params)
    params = '?mode=init'
    if paths_to_scan and not xbmc.getCondVisibility('Library.IsScanningMusic'):
        params = build_scanner_params(paths_to_scan, 'init', db_params, central_paths)
    execute_addon_with_builtin('script.scanner.trigger', params)
    monitor = ScanMonitor()
    if monitor.wait_for_scan():
        monitor.reset()
        xbmc.log(f"Sincronizzazione libreria completata", xbmc.LOGINFO)
        emit_final_dialog(addon_name)
        execute_addon_with_builtin('service.scan.checker')


def common_url_prefix(urls):
    parts = [u.split("/") for u in urls]
    common = []
    for segs in zip(*parts):
        if all(s == segs[0] for s in segs):
            common.append(segs[0])
        else:
            break
    return "/".join(common)


def get_album_common_path(song_paths, sources):
    if not song_paths:
        return None

    # confronto per componenti: non taglia a metà un nome e preserva il protocollo.
    # Si parte dalle cartelle dei brani, così anche con un solo brano
    # (o brani identici) si ottiene la cartella e non il file.
    common_prefix = common_url_prefix([p.rsplit('/', 1)[0] for p in song_paths])

    if '/' not in common_prefix:
        return None
    common_prefix += '/'

    if any(common_prefix.startswith(source) and common_prefix != source for source in sources):
        return common_prefix

    return None


def get_album_path_by_id(id_albums, use_central, db_params,fetch_all_albums, sources, central_paths):
    use_webdav = db_params.get('sourcetype') == 'webdav'
    query = '''
            SELECT DISTINCT song.idAlbum,
                            strPath,
                            song.idPath
            FROM song
                     JOIN path ON song.idPath = path.idPath
            WHERE song.idAlbum IN (%s)
              AND (SELECT COUNT(DISTINCT (idAlbum))
                   FROM song AS song2
                   WHERE idPath = song.idPath) = 1
            ORDER BY strPath ASC'''
    id_albums_subquery = 'SELECT idAlbum FROM album'
    query_results = []
    if use_central:
        if fetch_all_albums:
            query_results = db_scan.execute_from_db_gateway(db_params, '/kodi-clients/albums-paths', 'POST')
        elif id_albums:
            payload = {'ids': id_albums}
            query_results = db_scan.execute_from_db_gateway(db_params, '/kodi-clients/albums-paths', 'POST', payload)
    else:
        if fetch_all_albums:
            query_results.extend(db_scan.connect_and_execute_to_local_db(db_scan.music_db, query % id_albums_subquery))
        elif id_albums:
            chunks = [id_albums[i:i + sqlite_params_limit] for i in range(0, len(id_albums), sqlite_params_limit)]
            with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
                for chunk in chunks:
                    placeholders = ','.join(['?'] * len(chunk))
                    query_results.extend(db_scan.execute_on_db(sqlite_db, query % placeholders, chunk))
    album_path_by_id = {}
    if query_results:
        paths_by_album = {}
        for result in query_results:
            paths = paths_by_album.get(result['idAlbum'])
            if not paths:
                paths = list()
            if use_central or not use_webdav:
                path = result['strPath']
            else:
                path = db_scan.convert_from_davs_to_smb(result['strPath'])
            paths.append(path)
            paths_by_album[result['idAlbum']] = paths
        for id_album in paths_by_album.keys():
            paths_to_update = []
            paths = paths_by_album.get(id_album)
            if paths:
                album_common_path = get_album_common_path(paths, sources)
                if album_common_path and album_common_path in central_paths:
                    paths_to_update.append(album_common_path)
                    album_path_by_id[id_album] = paths_to_update
                else:
                    # passo i path duplicati e via per evitare danni grossi
                    album_path_by_id[id_album] = paths
    return album_path_by_id


def get_albums_to_sync(dt_last_scanned_local, db_params, sources, central_paths):
    query = '''
            SELECT dateAdded,
                   idAlbum,
                   strMusicBrainzAlbumID
            FROM album
            WHERE dateAdded BETWEEN %s AND %s
            ORDER BY dateAdded'''
    from_date_str_local = datetime.strptime(dt_last_scanned_local, "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d")
    to_date = datetime.now() + timedelta(days=1)
    to_date_str = to_date.strftime('%Y-%m-%d')
    query_params = {'last_scan': from_date_str_local}
    central_results = db_scan.execute_from_db_gateway(db_params, '/kodi-clients/albums-diff-sync', 'GET', query_params=query_params)
    albums_to_sync = []
    central_dt_added_by_mbid = {}
    if central_results:
        album_ids = [result.get('idAlbum') for result in central_results]
        paths_by_id_album = get_album_path_by_id(album_ids, True, db_params, False, sources, central_paths)
        central_dt_added_by_mbid = {
            result.get('strMusicBrainzAlbumID'): {'paths': paths_by_id_album.get(result.get('idAlbum')),
                                                  'dateAdded': result.get('dateAdded')} for result in central_results
        }
    query = query.replace('%s', '?')
    local_results = db_scan.connect_and_execute_to_local_db(db_scan.music_db, query, (from_date_str_local, to_date_str))

    local_dt_added_by_mbid = {}
    if local_results:
        album_ids = [result['idAlbum'] for result in local_results]
        paths_by_id_album = get_album_path_by_id(album_ids, False, db_params, False, sources, central_paths)
        local_dt_added_by_mbid = {
            result['strMusicBrainzAlbumID']: {'paths': paths_by_id_album.get(result['idAlbum']),
                                              'dateAdded': result['dateAdded']} for result in local_results
        }

    for mbid in central_dt_added_by_mbid.keys():
        central_info = central_dt_added_by_mbid.get(mbid)
        local_info = local_dt_added_by_mbid.get(mbid)
        local_dt_added = local_info.get('dateAdded') if local_info else None
        central_dt_added = central_info.get('dateAdded') if central_info else None
        if central_dt_added and (not local_dt_added or local_dt_added != central_dt_added):
            albums_to_sync.extend(central_info.get('paths'))
    return albums_to_sync


def sync_paths_to_scan(db_params):
    local_props = get_properties(False, db_params)
    local_last_scanned = local_props.get('librarylastupdated')
    if db_scan.is_central_playlist_enabled(db_params):
        try:
            sync_playlists_from_central(db_params)
        except Exception as e:
            # le playlist non devono bloccare l'allineamento della libreria
            xbmc.log(f'Sincronizzazione delle playlist non riuscita: {e}', xbmc.LOGERROR)
    sources = get_sources(db_params)
    central_paths = get_central_paths(db_params)
    albums_to_sync = get_albums_to_sync(local_last_scanned, db_params, sources, central_paths)
    albums_to_align = get_releases_to_align(db_params, sources, central_paths)
    paths_to_scan = set()
    paths_to_scan.update(albums_to_sync)
    paths_to_scan.update(albums_to_align)
    local_paths_to_clean = get_paths_to_clean_on_update(paths_to_scan, db_params, central_paths)
    paths_to_scan.update(local_paths_to_clean)
    return paths_to_scan, central_paths


def emit_final_dialog(addon_name):
    dialog = xbmcgui.Dialog()
    icon_path = xbmcaddon.Addon().getAddonInfo('path') + '/' + 'icon.png'
    dialog.notification(addon_name, 'Sincronizzazione completata', icon_path)


def get_paths_to_clean_on_update(paths, db_params, central_paths):
    use_webdav = db_params.get('sourcetype') == 'webdav'
    query = '''
            SELECT path.strPath
            FROM path
            WHERE %s
            '''
    local_results = []
    paths_to_check = [db_scan.convert_from_smb_to_davs(path) if use_webdav else path for path in paths]
    # each OR adds a level to SQLite's expression tree (max depth 1000), so chunk well below that
    chunk_size = 500
    chunks = [paths_to_check[i:i + chunk_size] for i in range(0, len(paths_to_check), chunk_size)]
    with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
        for chunk in chunks:
            placeholders = ' OR '.join(['path.strPath LIKE ?||\'%\''] * len(chunk))
            local_results.extend(db_scan.execute_on_db(sqlite_db, query % placeholders, chunk))
    local_paths = {db_scan.convert_from_davs_to_smb(result['strPath']) if use_webdav else result['strPath'] for result
                   in local_results}
    paths_to_clean = local_paths - central_paths
    message = f'I seguenti path sono da rimuovere nel db locale {paths_to_clean}'
    log(message)
    return list(paths_to_clean)


def sync_library():
    log(addon_name)
    db_params = db_scan.get_db_params()
    exec_mode = 'scan'
    current_scans, central_paths = sync_paths_to_scan(db_params)
    if current_scans and not xbmc.getCondVisibility('Library.IsScanningMusic'):
        params = build_scanner_params(current_scans, exec_mode, db_params, central_paths)
        execute_addon_with_builtin('script.scanner.trigger', params)
        monitor = ScanMonitor()
        if monitor.wait_for_scan():
            monitor.reset()
            xbmc.log(f"Sincronizzazione libreria completata", xbmc.LOGINFO)
            emit_final_dialog(addon_name)


if __name__ == "__main__":
    sync_library()
