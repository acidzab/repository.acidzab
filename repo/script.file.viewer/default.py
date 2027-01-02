import json
import os
import re
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import unquote

import xbmc
import xbmcaddon
import xbmcgui
import xbmcvfs

import db_scan

audio_extensions = ['.mp3', '.wav', '.wma', '.aac', '.flac', '.ogg', '.m4a', '.aiff', '.aif', '.alac', '.amr', '.ape',
                    '.au', '.mpc', '.tta', '.wv', '.opus']
addon_name = xbmcaddon.Addon().getAddonInfo('name')
addon_id = xbmcaddon.Addon().getAddonInfo('id')
sqlite_params_limit = 999
# Semaforo per non sovraccaricare Kodi con troppe richieste simultanee
_texture_semaphore = threading.Semaphore(4)
confluence_skin_dir = 'skin.confluence.zabarchives'
playlist_manager_url = 'plugin://context.playlist.manager/playlists/'
# percorsi così come li salva Kodi sul db delle view mode: i nodi di tipo folder usano il path di destinazione
music_library_paths = [
    '/',  # menu principale della libreria musicale
    'library://music/albumalfabetici/',
    'plugin://plugin.audio.artistdisco/',
    'library://music/etichette/',
    'library://music/compilationalfabetiche/',
    'library://music/genres/',
    'library://music/musicroles/',
    'library://music/musicvideos/',
    'library://music/top100/',
    'musicdb://albums/?boxset=true',
    'musicdb://years/',
    'musicdb://sources/',
    'special://musicplaylists/',
    playlist_manager_url,
    'sources://music/',
]
extended_thumbs_paths = [
    'musicdb://recentlyaddedalbums/',
    'musicdb://recentlyplayedalbums/',
]


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def natural_key(s):
    """Chiave di ordinamento naturale: 'thumb2' < 'thumb10'"""
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r'(\d+)', s)]


def get_sources():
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
    return sources


def get_id_albums(paths):
    chunks = [paths[i:i + sqlite_params_limit] for i in range(0, len(paths), sqlite_params_limit)]
    results = []
    with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
        for chunk in chunks:
            placeholders = ' OR '.join(['vsong.strPath LIKE ?||\'%\''] * len(chunk))
            query = '''
                    SELECT DISTINCT vsong.idAlbum
                    FROM songview vsong
                    WHERE %s
                    ''' % placeholders
            results.extend(db_scan.execute_on_db(sqlite_db, query, chunk))
    album_ids = list(dict.fromkeys(idAlbum for (idAlbum,) in results))
    return album_ids


def get_view_paths(paths, exec_mode):
    results = []
    query = "SELECT path FROM VIEW vista WHERE vista.path IN (%s)"
    full_fetch_sub_query = 'SELECT path FROM view'
    if exec_mode == 'init':
        results.extend(db_scan.connect_and_execute_to_local_db(db_scan.view_modes_db, query % full_fetch_sub_query))
    else:
        chunks = [paths[i:i + sqlite_params_limit] for i in range(0, len(paths), sqlite_params_limit)]
        with db_scan.open_local_db(db_scan.view_modes_db) as sqlite_db:
            for chunk in chunks:
                placeholders = ','.join(['?'] * len(chunk))
                results.extend(db_scan.execute_on_db(sqlite_db, query % placeholders, chunk))
    return {path for (path,) in results}


def get_ids_to_refresh(paths_from_params, use_webdav):
    paths = []
    if paths_from_params:
        for path in paths_from_params:
            if use_webdav and not path.startswith('dav'):
                path = db_scan.convert_from_smb_to_davs(path)
            if path not in paths:
                paths.append(path)
    id_albums = get_id_albums(paths)
    return id_albums


def get_scanned_albums_paths(id_albums, exec_mode):
    results = []
    query = '''
            SELECT DISTINCT path.strPath
            FROM song
                     JOIN path path ON song.idPath = path.idPath
            WHERE song.idAlbum IN (%s)'''
    if exec_mode == 'init':
        id_album_subquery = 'SELECT idAlbum FROM album'
        results.extend(db_scan.connect_and_execute_to_local_db(db_scan.music_db, query % id_album_subquery))
    elif id_albums:
        chunks = [id_albums[i:i + sqlite_params_limit] for i in range(0, len(id_albums), sqlite_params_limit)]
        with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
            for chunk in chunks:
                placeholders = ','.join(['?'] * len(chunk))
                results.extend(db_scan.execute_on_db(sqlite_db, query % placeholders, chunk))
    album_paths = [strPath for (strPath,) in results if strPath is not None]
    return album_paths


def add_new_view_record(sqlite_db, directory, view_mode, sort_method, exsisting_paths, skin_dir, sort_order=1):
    directory_to_add = directory not in exsisting_paths
    if directory_to_add:
        # inserisco il record sul db delle view mode
        insert_query = "INSERT INTO view (window, path, viewMode, sortMethod, sortOrder, sortAttributes, skin) VALUES (?,?,?,?,?,?,?)"
        insert_values = (10502, directory, view_mode, sort_method, sort_order, 0, skin_dir,)
        db_scan.execute_on_db(sqlite_db, insert_query, insert_values)


def remove_stale_view_records(sqlite_db, valid_paths, view_mode, managed_prefixes):
    # tocca solo i record creati dall'addon (stessa skin/window/viewMode, sotto i prefissi gestiti),
    # non le viste impostate a mano né quelle dei nodi di libreria (musicdb://, library://...)
    select_query = "SELECT path FROM view WHERE skin = ? AND window = 10502 AND viewMode = ?"
    rows = db_scan.execute_on_db(sqlite_db, select_query, (confluence_skin_dir, view_mode))
    stale_records = [(path, confluence_skin_dir, view_mode) for (path,) in rows
                     if path not in valid_paths and path.startswith(managed_prefixes)]
    if stale_records:
        delete_query = "DELETE FROM view WHERE path = ? AND skin = ? AND window = 10502 AND viewMode = ?"
        db_scan.execute_on_db(sqlite_db, delete_query, stale_records, True)


def force_confluence_wall_view_for_files(sqlite_db, directory, exsisting_paths):
    add_new_view_record(sqlite_db, directory, 66036, 1, exsisting_paths, confluence_skin_dir)


def get_textures_path_by_url():
    query = '''SELECT id, url, texture
               FROM path
               WHERE type = 'thumb' '''
    results = db_scan.connect_and_execute_to_local_db(db_scan.texture_db, query)
    return {result['url']: (result['id'], result['texture']) for result in results}


def get_paths_to_convert(albums_by_source):
    paths_to_convert = []
    for source in albums_by_source.keys():
        if source not in paths_to_convert:
            paths_to_convert.append(source)
        album_paths = albums_by_source.get(source)
        for album_path in album_paths:
            # calcolo i path
            # step 1: rimuovo la sorgente dal path
            path_without_source = album_path.replace(source, '')
            # step 2: splitto il path filtrato, con lo strip per togliere l'ultimo elemento vuoto a causa dello / finale
            splitted_path = [path for path in path_without_source.split('/') if path.strip()]
            # step 3: se il path splittato è maggiore di 1, vuol dire che la cartella finale è una sottocartella
            if len(splitted_path) > 1:
                splitted_path.pop()
                constructed_path = f'{source}'
                for split in splitted_path:
                    constructed_path = constructed_path + split + '/'
                    if constructed_path not in paths_to_convert:
                        paths_to_convert.append(constructed_path)
    return paths_to_convert


def update_texture_path(dir_path, img_vfs_url, texture_by_dir):
    update_query = "update path set texture= ? where id = ?"
    insert_query = "insert into path (url, type, texture) values(?, ?, ?)"
    texture_path_result = texture_by_dir.get(dir_path)
    if not texture_path_result:
        db_scan.connect_and_execute_to_local_db(db_scan.texture_db, insert_query, (dir_path, 'thumb', img_vfs_url))
    elif texture_path_result[1] != img_vfs_url:
        id_texture_path = texture_path_result[0]
        db_scan.connect_and_execute_to_local_db(db_scan.texture_db, update_query, (img_vfs_url, id_texture_path,))


def clean_texture_path(sources):
    query = "SELECT strPath FROM path"
    results = db_scan.connect_and_execute_to_local_db(db_scan.music_db, query)
    # valide anche le cartelle antenate (es. cartella comune di un album multi-disco, sottocartelle della sorgente)
    valid_paths = set()
    for (strPath,) in results:
        if strPath is None:
            continue
        i = strPath.find('/')
        while i != -1:
            valid_paths.add(strPath[:i + 1])
            i = strPath.find('/', i + 1)
    textures_paths_query = "SELECT url FROM path WHERE type = 'thumb'"
    textures_results = db_scan.connect_and_execute_to_local_db(db_scan.texture_db, textures_paths_query)
    textures_paths = set([url for (url,) in textures_results if url is not None])
    # solo i path sotto le sorgenti: i record della libreria (musicdb://, library://...) non vanno toccati
    sources_prefixes = tuple(sources)
    paths_to_remove = [(texture_path,) for texture_path in textures_paths
                       if texture_path.startswith(sources_prefixes) and texture_path not in valid_paths]
    if paths_to_remove:
        delete_query = "DELETE FROM path WHERE url=? and type='thumb'"
        db_scan.connect_and_execute_to_local_db(db_scan.texture_db, delete_query, paths_to_remove, True)


def convert_to_thumb_view(paths_to_convert, use_webdav, id_albums, exec_mode, sources, texture_by_dir):
    if paths_to_convert:
        progress = xbmcgui.DialogProgressBG()
        total_dirs_to_process = len(paths_to_convert)
        progress.create(addon_name, message='Imposto la vista di default per i file')
        try:
            exsisting_paths = get_view_paths(paths_to_convert, exec_mode)
            with db_scan.open_local_db(db_scan.view_modes_db) as sqlite_db:
                for (step, directory) in enumerate(paths_to_convert, 1):
                    force_confluence_wall_view_for_files(sqlite_db, directory, exsisting_paths)
                    percentuale = (step / total_dirs_to_process) * 100
                    progress.update(message=directory, percent=int(percentuale))
                # solo in init paths_to_convert contiene tutte le cartelle: in scan cancellerebbe quelle non rescansionate
                if exec_mode == 'init':
                    remove_stale_view_records(sqlite_db, set(paths_to_convert), 66036, tuple(sources))
        finally:
            progress.close()
        progress.create(addon_name, message='Precarico le miniature sui file')
        try:
            paths_by_id_album = get_album_paths_by_id(id_albums, exec_mode == 'init')
            paths_to_cache = get_thumbs_to_cache(id_albums, exec_mode, paths_by_id_album, use_webdav, sources)
            cache_thumbs(paths_to_cache, progress, texture_by_dir)
            clean_texture_path(sources)
        finally:
            progress.close()


def get_kodi_image_path(art_url):
    return db_scan.to_kodi_image_url(art_url)


# ottengo gli art album da esporre quando si consultano le cartelle dalla vista per sorgenti (File su Kodi)
def get_thumbs_to_cache(id_albums, exec_mode,
                        paths_by_id_album, use_webdav, sources):
    thumbs_to_cache = {}
    query = '''
            SELECT album.idAlbum, art.type AS artType, art.url
            FROM art
                     JOIN album on album.idAlbum = art.media_id
            WHERE art.media_id IN (%s)
              AND art.media_type = 'album'
            '''
    info_album_query = '''
                       SELECT iTrack >> 16 AS iDisc, albumview.idAlbum, songview.strPath
                       FROM albumview
                           JOIN songview
                       ON songview.idAlbum = albumview.idAlbum
                       WHERE albumview.idAlbum IN (%s)
                       GROUP BY albumview.idAlbum,
                           iDisc
                       ORDER BY albumview.idAlbum,
                           iDisc
                       '''
    results = []
    info_album_results = []
    with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
        if exec_mode == 'init':
            id_albums_subquery = 'SELECT idAlbum FROM album'
            results.extend(db_scan.execute_on_db(sqlite_db, query % id_albums_subquery))
            info_album_results.extend(db_scan.execute_on_db(sqlite_db, info_album_query % id_albums_subquery))
        elif id_albums:
            chunks = [id_albums[i:i + 999] for i in range(0, len(id_albums), 999)]
            for chunk in chunks:
                placeholders = ','.join(['?'] * len(chunk))
                results.extend(db_scan.execute_on_db(sqlite_db, query % placeholders, chunk))
                info_album_results.extend(db_scan.execute_on_db(sqlite_db, info_album_query % placeholders, chunk))
    if results:
        arts_by_id_album = {}
        for (idAlbum, artType, url) in results:
            arts = arts_by_id_album.get(idAlbum)
            if not arts:
                arts = {}
            arts[artType] = url
            arts_by_id_album[idAlbum] = arts
        infos_album_by_path = {}
        for (iDisc, idAlbum, strPath) in info_album_results:
            infos_album = infos_album_by_path.get(strPath)
            if not infos_album:
                infos_album = []
            infos_album.append(iDisc)
            infos_album_by_path[strPath] = infos_album
        for id_album in arts_by_id_album.keys():
            paths = paths_by_id_album.get(id_album, [])
            arts = arts_by_id_album.get(id_album)
            common_path = get_album_common_path(paths, sources)
            # None se l'album sta fuori dalle sorgenti configurate: restano le sue cartelle
            paths_to_check = [common_path] if common_path else []
            if common_path not in paths:
                paths_to_check.extend(paths)
            for path in paths_to_check:
                infos_album = infos_album_by_path.get(path)
                if infos_album and len(infos_album) == 1 and not len(paths_to_check) <= 1:
                    art_type = f'thumb{infos_album[0]}'
                else:
                    art_type = 'thumb'
                url = arts.get(art_type) or arts.get('thumb')
                if not url:
                    continue
                encoded_image = get_kodi_image_path(url)
                message = f'{path}' if not use_webdav else f'{unquote(path)}'
                # chiave la cartella e non l'immagine: più cartelle dello stesso album possono avere la stessa copertina
                thumbs_to_cache[path] = (message, encoded_image)
    return thumbs_to_cache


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


def get_album_paths_by_id(id_albums, fetch_all_albums):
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
    if fetch_all_albums:
        query_results.extend(db_scan.connect_and_execute_to_local_db(db_scan.music_db, query % id_albums_subquery))
    elif id_albums:
        chunks = [id_albums[i:i + 999] for i in range(0, len(id_albums), 999)]
        with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
            for chunk in chunks:
                placeholders = ','.join(['?'] * len(chunk))
                query_results.extend(db_scan.execute_on_db(sqlite_db, query % placeholders, chunk))
    paths_by_album = {}
    if query_results:
        for result in query_results:
            paths = paths_by_album.get(result['idAlbum'])
            if not paths:
                paths = list()
            path = result['strPath']
            paths.append(path)
            paths_by_album[result['idAlbum']] = paths
    return paths_by_album


def _cache_single_thumb(path_to_cache, dir_path, img_vfs_url, texture_by_dir):
    """Cacha una singola texture in modo thread-safe"""
    with _texture_semaphore:
        try:
            update_texture_path(dir_path, img_vfs_url, texture_by_dir)
            with xbmcvfs.File(path_to_cache):
                pass
            return path_to_cache, True
        except Exception as e:
            log(f'Errore caching texture {path_to_cache}: {e}')
            return path_to_cache, False


def cache_thumbs(paths_to_cache, progress_bar, texture_by_dir):
    # si lavora solo sulle cartelle con copertina cambiata o non ancora in cache: riaprirle tutte è lento
    cached_results = db_scan.connect_and_execute_to_local_db(db_scan.texture_db, 'SELECT url FROM texture')
    cached_images = {get_kodi_image_path(url) for (url,) in cached_results}
    paths_to_cache = {dir_path: (message, img_vfs_url) for dir_path, (message, img_vfs_url) in paths_to_cache.items()
                      if img_vfs_url not in cached_images or texture_by_dir.get(dir_path, ('', ''))[1] != img_vfs_url}
    total = len(paths_to_cache)
    completed = 0
    lock = threading.Lock()

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {
            executor.submit(
                _cache_single_thumb,
                img_vfs_url,
                dir_path,
                img_vfs_url,
                texture_by_dir
            ): message
            for dir_path, (message, img_vfs_url) in paths_to_cache.items()
        }

        for future in as_completed(futures):
            message = futures[future]

            with lock:
                completed += 1
                percent = int((completed / total) * 100)
                progress_bar.update(message=message, percent=percent)


def get_playlist_view_path(playlist):
    playlist_path = f'special://profile/playlists/music/{playlist}'
    if playlist.lower().endswith(('.m3u', '.m3u8')):
        # le apre Playlist Manager: Kodi salva la vista sotto l'url ricodificato a modo suo
        return f'{playlist_manager_url}?file={db_scan.kodi_url_encode(playlist_path)}'
    return f'{playlist_path}/'


def convert_playlists_to_info_media_view():
    progress = xbmcgui.DialogProgressBG()
    playlists = xbmcvfs.listdir(os.path.join('special://profile/playlists/music'))[1]
    playlists_paths = [get_playlist_view_path(playlist) for playlist in playlists]
    exsisting_playlists = get_view_paths(playlists_paths, 'scan')
    progress.create(addon_name, message='Imposto la vista di default per le playlist')
    try:
        with db_scan.open_local_db(db_scan.view_modes_db) as sqlite_db:
            for (step, (playlist, playlist_path)) in enumerate(zip(playlists, playlists_paths), 1):
                add_new_view_record(sqlite_db, playlist_path, 66042, 22, exsisting_playlists, confluence_skin_dir)
                percentuale = (step / len(playlists)) * 100
                progress.update(message=playlist, percent=int(percentuale))
            remove_stale_view_records(sqlite_db, set(playlists_paths), 66042,
                                      ('special://profile/playlists/music/', f'{playlist_manager_url}?'))
    finally:
        progress.close()


def get_top100_path(content):
    # deve coincidere col path che Kodi genera dai nodi top100albums.xml e top100songs.xml (chiavi in ordine alfabetico)
    xsp = {
        'limit': 100,
        'order': {'direction': 'descending', 'ignorefolders': 0, 'method': 'playcount'},
        'rules': {'and': [{'field': 'playcount', 'operator': 'greaterthan', 'value': ['0']}]},
        'type': content
    }
    return f"musicdb://{content}/?xsp={db_scan.kodi_url_encode(json.dumps(xsp, separators=(',', ':')))}"


def force_music_library_views(sources):
    select_query = 'SELECT path FROM view WHERE window = 10502 AND skin = ?'
    # (vista, sortMethod, sortOrder) per path; con sortMethod e sortOrder a 0 Kodi usa l'ordinamento predefinito del nodo
    views = {path: (66036, 0, 0) for path in music_library_paths}  # 500 = miniature
    views.update({path: (66037, 0, 0) for path in extended_thumbs_paths})  # 501 = miniature estese
    # top 100: 42 = numero di riproduzioni, 2 = decrescente
    views[get_top100_path('albums')] = (66037, 42, 2)
    views[get_top100_path('songs')] = (66042, 42, 2)  # 506 = info media
    # elenco artisti di ogni sorgente: 512 = info media artisti, ordinati per artista crescente
    views.update({f"musicdb://sources/{source['sourceid']}/?sourceid={source['sourceid']}": (66048, 10, 1)
                  for source in sources})
    with db_scan.open_local_db(db_scan.view_modes_db) as sqlite_db:
        existing_paths = {path for (path,) in db_scan.execute_on_db(sqlite_db, select_query, (confluence_skin_dir,))}
        # inserisco solo i record mancanti: vista e ordinamento di quelli già presenti restano invariati
        for path, (view_mode, sort_method, sort_order) in views.items():
            add_new_view_record(sqlite_db, path, view_mode, sort_method, existing_paths, confluence_skin_dir, sort_order)


def switch_to_thumb_view_for_files():
    db_params = db_scan.get_db_params()
    paths_from_params = db_scan.get_paths_from_params()
    exec_mode = db_scan.get_exec_mode()
    use_webdav = db_params.get('sourcetype') == 'webdav'
    sources = get_sources()
    texture_by_dir = get_textures_path_by_url()
    sources_paths = [source.get('file') for source in sources]
    id_albums = []
    ## exec mode non valorizzato -> lancio secco dagli addon
    if exec_mode and exec_mode != 'init':
        id_albums = get_ids_to_refresh(paths_from_params, use_webdav)
    elif not exec_mode:
        exec_mode = 'init'
    album_paths = get_scanned_albums_paths(id_albums, exec_mode)
    albums_by_source = {}
    for source_path in sources_paths:
        source_into_album = [album_path for album_path in album_paths if source_path in album_path]
        if source_into_album:
            albums_by_source[source_path] = source_into_album
    paths_to_convert = get_paths_to_convert(albums_by_source)
    convert_to_thumb_view(paths_to_convert, use_webdav, id_albums, exec_mode, sources_paths, texture_by_dir)
    convert_playlists_to_info_media_view()
    force_music_library_views(sources)


if __name__ == '__main__':
    log(addon_name)
    try:
        switch_to_thumb_view_for_files()
    finally:
        # texture refresh attende questa notifica senza timeout: va inviata anche in caso di errore
        xbmc.executebuiltin(f'NotifyAll({addon_id}, OnViewSwitched)')
