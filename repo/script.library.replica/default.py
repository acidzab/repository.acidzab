import json
import os
import sqlite3
import sys
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import requests
import xbmc
import xbmcaddon
import xbmcgui
import xbmcvfs
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import db_scan

# solo stringhe: con un Monitor gli oggetti di Kodi tenuti a livello di modulo restano in memoria a fine script
addon_name = xbmcaddon.Addon().getAddonInfo('name')
addon_id = xbmcaddon.Addon().getAddonInfo('id')
running_property = 'script.library.replica.running'
page_size = 1000
# ampiezza in id dei blocchi con cui si confrontano art e path
block_size = 1000
# quota di pagine vuote oltre la quale conviene compattare il db dopo una replica differenziale
max_free_ratio = 0.1
# oltre questa soglia si riallineano viste, copertine e voci di tutta la libreria invece che delle singole cartelle
max_single_paths = 100

# entità del gateway -> tabella principale e chiave.
# I figli vengono prima dei genitori: ciò che nasce sul centrale durante il download trova sempre album e path
entities = {
    'songs': ('song', 'idSong'),
    'albums': ('album', 'idAlbum'),
    'artists': ('artist', 'idArtist'),
    'paths': ('path', 'idPath'),
    'genres': ('genre', 'idGenre'),
    'roles': ('role', 'idRole'),
    'arts': ('art', 'art_id'),
}
# entità con dateModified, le uniche scaricabili in modo differenziale
delta_entities = ('songs', 'albums', 'artists')
# tabelle collegate -> entità a cui appartengono: di un'entità modificata si riscrivono tutte le righe
children = {
    'song_artist': 'songs',
    'song_genre': 'songs',
    'album_artist': 'albums',
    'discography': 'artists',
}

# date che cambiano anche a parità di dati: quando rilegge un artista (UpdateArtist -> DeleteArtistVideoLinks)
# Kodi aggiorna dateModified di tutti i brani dei suoi album
ignored_columns = ('dateAdded', 'dateNew', 'dateModified', 'lastScraped')


class ReplicaError(Exception):
    pass


class RefreshMonitor(xbmc.Monitor):
    def __init__(self):
        super(RefreshMonitor, self).__init__()
        self.refresh_running = False

    def onNotification(self, sender, method, data):
        if sender == 'script.texture.refresh' and method == 'Other.OnTextureRefreshed':
            self.refresh_running = False

    def wait_for_refresh(self):
        """Attende copertine, viste e voci della libreria, se il loro aggiornamento è stato avviato"""
        while self.refresh_running and not self.abortRequested():
            self.waitForAbort(0.5)  # controlla ogni 500ms
        return not self.abortRequested()


def log(msg, level=xbmc.LOGINFO):
    xbmc.log(f'{addon_name}: {msg}', level)


class Gateway:
    def __init__(self, db_params):
        self.base_url = f"{db_params.get('dbgateway')}/kodi-clients/replica"
        self.monitor = xbmc.Monitor()
        # una sola connessione per tutte le pagine, con nuovi tentativi se cade
        self.session = requests.Session()
        self.session.auth = (db_params.get('dbgatewayuser'), db_params.get('dbgatewaypass'))
        adapter = HTTPAdapter(max_retries=Retry(total=5, backoff_factor=1, status_forcelist=(502, 503, 504)))
        self.session.mount('http://', adapter)
        self.session.mount('https://', adapter)

    def get(self, path, **params):
        if self.monitor.abortRequested():
            raise ReplicaError('Kodi in chiusura')
        response = self.session.get(f'{self.base_url}/{path}', params=params, timeout=(15, 120))
        response.raise_for_status()
        return response.json()

    def pages(self, entity, modified_since):
        table, id_col = entities[entity]
        params = {'limit': page_size, 'after_id': 0}
        if modified_since and entity in delta_entities:
            params['modified_since'] = modified_since
        while True:
            page = self.get(entity, **params)
            yield page
            if len(page[table]) < page_size:
                return
            params['after_id'] = page[table][-1][id_col]


def check_no_scan(db_params):
    # durante una scansione Kodi toglie e rimette i brani delle cartelle: si copierebbe una libreria a metà
    if xbmc.getCondVisibility('Library.IsScanningMusic'):
        raise ReplicaError('Scansione locale in corso')
    condition = 'Library.IsScanningMusic'
    payload = {'jsonrpc': '2.0', 'id': '1', 'method': 'XBMC.GetInfoBooleans', 'params': {'booleans': [condition]}}
    if db_scan.execute_from_central_kodi_webserver(db_params, payload)['result'][condition]:
        raise ReplicaError('Scansione in corso sul Kodi centrale')


def get_saved_state(sqlite_db, schema_version):
    # lo stato sta nel db musicale: se il db viene ricreato sparisce con lui e si riparte da una copia completa
    if not sqlite_db.execute("SELECT 1 FROM sqlite_master WHERE name = 'zab_replica'").fetchone():
        return {}
    row = sqlite_db.execute('SELECT * FROM zab_replica WHERE schemaVersion = ?', (schema_version,)).fetchone()
    return dict(row) if row else {}


def get_checksums(gateway, use_webdav, db_params):
    checksums = {table: str(checksum) for table, checksum in gateway.get('checksums').items()}
    if use_webdav:
        # i path salvati dipendono anche dalle sorgenti: se cambiano vanno riscaricati
        checksums['path'] += f" {db_params.get('sambasource')} {db_params.get('webdavsource')}"
    return checksums


def get_local_art_checksums(sqlite_db):
    """Stessa somma di replica_art_checksums.sql del gateway."""
    sqlite_db.create_function('CRC32', 1, lambda text: zlib.crc32(text.encode()))
    return {(row['media_type'], row['block']): row['checksum'] for row in sqlite_db.execute(f'''
            SELECT media_type, media_id / {block_size} AS block,
                   SUM(CRC32(media_id || '|' || type || '|' || COALESCE(url, ''))) AS checksum
            FROM art
            GROUP BY media_type, block''')}


def get_unchanged_ids(sqlite_db, central_checksums):
    """Id delle entità identiche al centrale, da non riscaricare. Stessa somma di replica_id_checksums.sql del gateway."""
    unchanged_ids = {}
    for entity in delta_entities:
        table, id_col = entities[entity]
        ids = [row[0] for row in sqlite_db.execute(f'SELECT {id_col} FROM {table}')]
        if central_checksums.get(entity) == f"{len(ids)}-{sum(zlib.crc32(b'%d' % local_id) for local_id in ids)}":
            unchanged_ids[entity] = ids
    return unchanged_ids


def download_changed_arts(gateway, stage, columns, local_checksums):
    """Scarica solo i blocchi di art diversi da quelli locali: gli altri li aggiunge add_unchanged_blocks."""
    central_checksums = {(row['media_type'], row['block']): row['checksum']
                         for row in gateway.get('arts/checksums', block_size=block_size)}
    if not central_checksums:
        raise ReplicaError('Il gateway non ha restituito arts')
    stage.execute('CREATE TABLE art_block (media_type, block)')
    for media_type, block in sorted(central_checksums.keys() | local_checksums.keys()):
        if central_checksums.get((media_type, block)) == local_checksums.get((media_type, block)):
            continue
        stage.execute('INSERT INTO art_block VALUES (?, ?)', (media_type, block))
        if (media_type, block) in central_checksums:
            insert_rows(stage, columns, 'art', gateway.get('arts/block', media_type=media_type, block=block,
                                                           block_size=block_size))


def get_path_blocks(gateway, use_webdav, db_params):
    checksums = {str(row['block']): row['checksum']
                 for row in gateway.get('paths/checksums', block_size=block_size)}
    if not checksums:
        raise ReplicaError('Il gateway non ha restituito paths')
    # su webdav i path salvati dipendono anche dalle sorgenti
    sources = [db_params.get('sambasource'), db_params.get('webdavsource')] if use_webdav else []
    return {'sources': sources, 'checksums': checksums}


def download_changed_paths(gateway, stage, columns, blocks, saved_blocks, use_webdav, db_params):
    """
    Scarica solo i blocchi di path cambiati sul centrale: gli altri li aggiunge add_unchanged_blocks.
    Si confrontano i checksum salvati e non i path locali, che su webdav sono diversi da quelli del centrale.
    """
    stage.execute('CREATE TABLE path_block (block)')
    central_checksums, saved_checksums = blocks['checksums'], saved_blocks['checksums']
    for block in central_checksums.keys() | saved_checksums.keys():
        if central_checksums.get(block) == saved_checksums.get(block):
            continue
        stage.execute('INSERT INTO path_block VALUES (?)', (int(block),))
        if block in central_checksums:
            rows = gateway.get('paths/block', block=block, block_size=block_size)
            for row in rows:
                adapt_row('path', row, use_webdav, db_params)
            insert_rows(stage, columns, 'path', rows)


def add_unchanged_blocks(sqlite_db, columns):
    """Completa art e path scaricate a blocchi con le righe locali dei blocchi non cambiati."""
    for table, key, block_key in (('art', f'media_type, media_id / {block_size}', 'media_type, block'),
                                  ('path', f'idPath / {block_size}', 'block')):
        if sqlite_db.execute('SELECT 1 FROM stage.sqlite_master WHERE name = ?', (f'{table}_block',)).fetchone():
            names = ', '.join(columns[table])
            sqlite_db.execute(f'''INSERT INTO stage.{table} ({names})
                                  SELECT {names} FROM main.{table}
                                  WHERE ({key}) NOT IN (SELECT {block_key} FROM stage.{table}_block)''')


def adapt_row(table, row, use_webdav, db_params):
    """Adatta una riga del centrale al client."""
    if table == 'song':
        # gli ascolti sono del singolo client
        row.update(iTimesPlayed=0, lastplayed=None)
        if use_webdav:
            # nei path webdav Kodi salva codificato anche il nome del file
            row['strFileName'] = db_scan.encode_string(row['strFileName'])
    elif table in ('album', 'artist'):
        # impostazioni dello scraper del centrale, che non vengono copiate, ed elenco delle immagini che ha trovato:
        # quelle in uso sono in art, l'elenco peserebbe un terzo del db
        row.update(idInfoSetting=0, strImage=None)
    elif table == 'path' and use_webdav:
        # l'hash dipende dal protocollo: quello del centrale vale solo per samba
        row.update(strPath=db_scan.convert_from_smb_to_davs(row['strPath'], db_params), strHash=None)


def insert_rows(stage, columns, table, rows):
    placeholders = ', '.join('?' * len(columns[table]))
    # nel db locale i testi vuoti diventano NULL
    stage.executemany(f'INSERT INTO {table} VALUES ({placeholders})',
                      [[None if row[name] == '' else row[name] for name in columns[table]] for row in rows])


def download(gateway, stage, columns, modified_since, saved_checksums, local_art_checksums, unchanged_ids, use_webdav,
             db_params, progress):
    """Restituisce i checksum di art e path; quelle uguali a saved_checksums non vengono scaricate."""
    checksums, small_pages = {}, {}
    for table, names in columns.items():
        stage.execute(f"CREATE TABLE {table} ({', '.join(names)})")
    stage.execute('CREATE TABLE ids (entity, id, PRIMARY KEY (entity, id)) WITHOUT ROWID')
    if modified_since:
        # prima delle pagine: un id mancante sia in locale sia tra le modifiche indica un client disallineato
        with ThreadPoolExecutor(max_workers=len(delta_entities)) as executor:
            all_ids = list(executor.map(lambda name: unchanged_ids.get(name) or gateway.get(f'{name}/ids'),
                                        delta_entities))
        for entity, ids in zip(delta_entities, all_ids):
            if not ids:
                raise ReplicaError(f'Il gateway non ha restituito {entity}')
            stage.executemany('INSERT INTO ids VALUES (?, ?)', ((entity, central_id) for central_id in ids))
    for index, entity in enumerate(entities):
        progress.update(index * 90 // len(entities), message=f'Scarico {entity}')
        if entity == 'paths':
            # letti dopo i brani: se nel frattempo ne sono nati in cartelle nuove, il checksum di path è già cambiato
            # generi e ruoli, poche righe e indipendenti tra loro, si scaricano nel frattempo
            with ThreadPoolExecutor(max_workers=2) as executor:
                small_pages = {name: executor.submit(lambda name=name: list(gateway.pages(name, None)))
                               for name in ('genres', 'roles')}
                checksums = get_checksums(gateway, use_webdav, db_params)
        table = entities[entity][0]
        if table in checksums and checksums[table] == saved_checksums.get(table):
            if table == 'path':
                checksums['pathBlocks'] = saved_checksums.get('pathBlocks')
            continue
        if entity == 'paths':
            blocks = get_path_blocks(gateway, use_webdav, db_params)
            checksums['pathBlocks'] = json.dumps(blocks)
            saved_blocks = json.loads(saved_checksums.get('pathBlocks') or '{}')
            if saved_blocks.get('sources') == blocks['sources']:
                download_changed_paths(gateway, stage, columns, blocks, saved_blocks, use_webdav, db_params)
                continue
        if entity == 'arts' and modified_since:
            download_changed_arts(gateway, stage, columns, local_art_checksums)
            continue
        pages = small_pages[entity].result() if entity in small_pages else gateway.pages(entity, modified_since)
        for page in pages:
            for table, rows in page.items():
                # le art si copiano dalla loro entità: possono cambiare senza toccare dateModified
                if table == 'art' and entity != 'arts':
                    continue
                for row in rows:
                    adapt_row(table, row, use_webdav, db_params)
                insert_rows(stage, columns, table, rows)
    required = ['genre', 'role'] + ([] if modified_since else ['song', 'album', 'artist'])
    for table in required:
        if not stage.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone():
            raise ReplicaError(f'Il gateway non ha restituito righe per {table}')
    stage.execute('CREATE INDEX stage_song_path ON song (idPath, strFileName)')
    stage.execute('CREATE INDEX stage_path ON path (strPath)')
    stage.commit()
    return checksums


def is_diverged(sqlite_db):
    """True se in locale mancano elementi che il centrale non considera modificati."""
    return any(sqlite_db.execute(f'''
            SELECT 1 FROM stage.ids
            WHERE entity = ?
              AND id NOT IN (SELECT {id_col} FROM main.{table})
              AND id NOT IN (SELECT {id_col} FROM stage.{table})
            LIMIT 1''', (entity,)).fetchone()
               for entity, (table, id_col) in entities.items() if entity in delta_entities)


def keep_local_data(sqlite_db, full, use_webdav):
    """Mette da parte ascolti e voti locali delle righe che verranno riscritte."""
    sqlite_db.execute('CREATE TEMP TABLE kept_song (idSong INTEGER PRIMARY KEY, iTimesPlayed, lastplayed, userrating)')
    sqlite_db.execute('CREATE TEMP TABLE kept_album (idAlbum INTEGER PRIMARY KEY, iUserrating)')
    if full:
        # gli id locali possono non essere quelli del centrale: i brani si riconoscono dal file, gli album dall'mbid
        song_join = '''JOIN main.path old_path ON old_path.idPath = old.idPath
                       JOIN stage.path new_path ON new_path.strPath = old_path.strPath
                       JOIN stage.song new ON new.idPath = new_path.idPath AND new.strFileName = old.strFileName
                           AND new.iStartOffset = old.iStartOffset'''
        album_join = 'JOIN stage.album new ON new.strMusicBrainzAlbumID = old.strMusicBrainzAlbumID'
    else:
        song_join = 'JOIN stage.song new ON new.idSong = old.idSong'
        album_join = 'JOIN stage.album new ON new.idAlbum = old.idAlbum'
    sqlite_db.execute(f'''INSERT OR IGNORE INTO kept_song
                          SELECT new.idSong, old.iTimesPlayed, old.lastplayed, old.userrating
                          FROM main.song old {song_join}''')
    sqlite_db.execute(f'''INSERT OR IGNORE INTO kept_album
                          SELECT new.idAlbum, old.iUserrating FROM main.album old {album_join}''')
    if use_webdav:
        sqlite_db.execute('''
                UPDATE stage.path SET strHash =
                    (SELECT NULLIF(old.strHash, '') FROM main.path old WHERE old.strPath = path.strPath)''')


def compared_columns(columns, table):
    return ', '.join(name for name in columns[table] if name not in ignored_columns)


def keep_old_rows(sqlite_db, columns):
    """Mette da parte le righe che verranno riscritte, per riconoscere poi quelle davvero cambiate."""
    for table, id_col in (entities['songs'], entities['albums']):
        sqlite_db.execute(f'''CREATE TEMP TABLE old_{table} AS
                              SELECT {compared_columns(columns, table)} FROM main.{table}
                              WHERE {id_col} IN (SELECT {id_col} FROM stage.{table})''')
    sqlite_db.execute('CREATE TEMP TABLE changed_art (media_id, media_type)')
    if 'art' in columns:
        names = 'media_id, media_type, type, url'
        for new, old in (('stage', 'main'), ('main', 'stage')):
            sqlite_db.execute(f'''INSERT INTO changed_art SELECT media_id, media_type FROM (
                                      SELECT {names} FROM {new}.art EXCEPT SELECT {names} FROM {old}.art)''')


def replace_rows(sqlite_db, columns, full):
    owners = {table: (entity, id_col) for entity, (table, id_col) in entities.items() if entity in delta_entities}
    owners.update({table: (entity, entities[entity][1]) for table, entity in children.items()})
    for table, names in columns.items():
        # art_id lo assegna il db locale: nessuno vi fa riferimento
        names = ', '.join(name for name in names if name != 'art_id')
        if table not in owners and not full:
            # scaricate per intero: si toccano solo le righe diverse, per non riscrivere tutto a ogni replica
            key = 'media_id, media_type, type' if table == 'art' else names.split(', ')[0]
            sqlite_db.execute(f'''DELETE FROM main.{table} WHERE ({key}) IN (
                                      SELECT {key} FROM (SELECT {names} FROM main.{table}
                                                         EXCEPT SELECT {names} FROM stage.{table}))''')
            sqlite_db.execute(f'''INSERT INTO main.{table} ({names})
                                  SELECT {names} FROM stage.{table} EXCEPT SELECT {names} FROM main.{table}''')
            continue
        condition, params = '', ()
        if table in owners and not full:
            entity, id_col = owners[table]
            condition = f'''WHERE {id_col} IN (SELECT {id_col} FROM stage.{entities[entity][0]})
                               OR {id_col} NOT IN (SELECT id FROM stage.ids WHERE entity = ?)'''
            params = (entity,)
        sqlite_db.execute(f'DELETE FROM main.{table} {condition}', params)
        sqlite_db.execute(f'INSERT INTO main.{table} ({names}) SELECT {names} FROM stage.{table}')


def restore_local_data(sqlite_db):
    sqlite_db.execute('''
            UPDATE main.song SET (iTimesPlayed, lastplayed, userrating) =
                (SELECT iTimesPlayed, lastplayed, userrating FROM kept_song WHERE kept_song.idSong = song.idSong)
            WHERE idSong IN (SELECT idSong FROM kept_song)''')
    sqlite_db.execute('''
            UPDATE main.album SET iUserrating =
                (SELECT iUserrating FROM kept_album WHERE kept_album.idAlbum = album.idAlbum)
            WHERE idAlbum IN (SELECT idAlbum FROM kept_album)''')


def apply_stage(sqlite_db, columns, full, use_webdav, state, checksums):
    # attende fino a un minuto se Kodi sta scrivendo, poi blocca le altre scritture fino al commit
    sqlite_db.execute('PRAGMA busy_timeout = 60000')
    # come Kodi: 4096 pagine da 4 KB
    sqlite_db.execute('PRAGMA cache_size = 4096')
    sqlite_db.execute('BEGIN IMMEDIATE')
    if xbmc.getCondVisibility('Library.IsScanningMusic'):
        raise ReplicaError('Scansione locale in corso')
    # i trigger di Kodi cancellerebbero a cascata i brani degli album riscritti e altererebbero dateModified.
    # Il DDL di SQLite è transazionale: con un errore il rollback li ripristina
    triggers = sqlite_db.execute("SELECT name, sql FROM main.sqlite_master WHERE type = 'trigger'").fetchall()
    for trigger in triggers:
        sqlite_db.execute(f"DROP TRIGGER main.{trigger['name']}")
    add_unchanged_blocks(sqlite_db, columns)
    # il relocate del centrale cambia i path ma non dateModified dei brani
    sqlite_db.execute('CREATE TEMP TABLE new_path AS SELECT strPath FROM stage.path EXCEPT SELECT strPath FROM main.path')
    keep_local_data(sqlite_db, full, use_webdav)
    if not full:
        keep_old_rows(sqlite_db, columns)
    replace_rows(sqlite_db, columns, full)
    restore_local_data(sqlite_db)
    # le sorgenti sono quelle del client. CROSS JOIN fissa l'ordine e l'intervallo (path che iniziano con la sorgente)
    # usa l'indice su strPath: altrimenti SQLite confronta ogni brano con ogni sorgente
    sqlite_db.execute('DELETE FROM main.album_source')
    sqlite_db.execute('''
            INSERT OR IGNORE INTO main.album_source (idSource, idAlbum)
            SELECT DISTINCT source_path.idSource, song.idAlbum
            FROM main.source_path
                     CROSS JOIN main.path ON path.strPath >= source_path.strPath
                         AND path.strPath < source_path.strPath || CHAR(0x10FFFF)
                     CROSS JOIN main.song ON song.idPath = path.idPath''')
    # sul centrale non tutti i cofanetti sono marcati: almeno tre dischi, tutti con un titolo diverso
    sqlite_db.execute('''
            UPDATE main.album SET bBoxedSet = 1
            WHERE bBoxedSet IS NOT 1
              AND idAlbum IN (SELECT idAlbum
                              FROM (SELECT idAlbum, MIN(strDiscSubtitle) AS title
                                    FROM main.song
                                    WHERE strDiscSubtitle <> ''
                                    GROUP BY idAlbum, iTrack >> 16)
                              GROUP BY idAlbum
                              HAVING COUNT(*) >= 3 AND COUNT(*) = COUNT(DISTINCT title))''')
    # date da cui Kodi e le skin capiscono che la libreria è cambiata
    sqlite_db.execute('''UPDATE main.versiontagscan SET lastscanned = DATETIME('now'),
                             artistlinksupdated = DATETIME('now'), genresupdated = DATETIME('now')''')
    # ricreata ogni volta: le versioni precedenti dell'addon non avevano i checksum
    sqlite_db.execute('DROP TABLE IF EXISTS main.zab_replica')
    sqlite_db.execute('CREATE TABLE main.zab_replica (schemaVersion INTEGER, modifiedSince TEXT, art TEXT, path TEXT, '
                      'pathBlocks TEXT)')
    sqlite_db.execute('INSERT INTO main.zab_replica VALUES (?, ?, ?, ?, ?)',
                      (state['schemaVersion'], state['nextModifiedSince'], checksums['art'], checksums['path'],
                       checksums['pathBlocks']))
    for trigger in triggers:
        sqlite_db.execute(trigger['sql'])


def get_changed_paths(sqlite_db, columns):
    """Cartelle con brani, album o copertine diversi da prima. Da usare dopo una replica differenziale."""
    changed = {}
    for table, id_col in (entities['songs'], entities['albums']):
        names = compared_columns(columns, table)
        changed[table] = f'''
                SELECT media_id FROM changed_art WHERE media_type = '{table}'
                UNION
                SELECT {id_col} FROM (
                    SELECT {names} FROM main.{table} WHERE {id_col} IN (SELECT {id_col} FROM stage.{table})
                    EXCEPT SELECT {names} FROM old_{table})'''
    # di un artista con una nuova immagine basta una cartella: texture refresh aggiorna gli artisti degli album ricevuti
    return [row['strPath'] for row in sqlite_db.execute(f'''
            SELECT path.strPath
            FROM main.song
                     JOIN main.path ON path.idPath = song.idPath
            WHERE song.idSong IN ({changed['song']})
               OR song.idAlbum IN ({changed['album']})
               OR path.strPath IN (SELECT strPath FROM new_path)
            UNION
            SELECT MIN(path.strPath)
            FROM main.song_artist
                     JOIN main.song ON song.idSong = song_artist.idSong
                     JOIN main.path ON path.idPath = song.idPath
            WHERE song_artist.idArtist IN (SELECT media_id FROM changed_art WHERE media_type = 'artist')
            GROUP BY song_artist.idArtist''')]


def count_songs(sqlite_db):
    return sqlite_db.execute('SELECT COUNT(*) FROM main.song').fetchone()[0]


def refresh_library_views(changed_paths, central_paths, refresh_all, db_params, monitor):
    """
    Texture refresh aggiorna copertine, viste e voci musicali (etichette, generi, lettere). Avvia anche una scansione
    fittizia: solo a fine scansione Kodi ricontrolla se la libreria ha contenuti e mostra la musica nella home.
    """
    # i parametri degli addon usano i path del centrale
    paths = {*(db_scan.convert_from_davs_to_smb(path, db_params) for path in changed_paths), *central_paths}
    if refresh_all or len(paths) > max_single_paths:
        params = '?mode=init'
    else:
        query_string = ';'.join(f'path={path}' for path in sorted(paths))
        params = db_scan.encode_string(f'?{query_string};mode=scan', safe_chars='()!')
    monitor.refresh_running = True
    xbmc.executebuiltin(f'RunAddon(script.texture.refresh,{params})', True)


def count_local_only_songs(sqlite_db):
    return sqlite_db.execute('''
            SELECT COUNT(*)
            FROM main.song old
                     JOIN main.path old_path ON old_path.idPath = old.idPath
            WHERE NOT EXISTS (SELECT 1
                              FROM stage.path new_path
                                       JOIN stage.song new ON new.idPath = new_path.idPath
                              WHERE new_path.strPath = old_path.strPath
                                AND new.strFileName = old.strFileName)''').fetchone()[0]


def backup_local_db(sqlite_db, profile_path):
    # sovrascritto a ogni copia completa
    with closing(sqlite3.connect(os.path.join(profile_path, 'music-backup.db'))) as backup:
        sqlite_db.backup(backup)


def enable_wal():
    """Con il WAL Kodi continua a leggere i db mentre gli addon scrivono. L'impostazione resta nel file del db."""
    for db_type in (db_scan.music_db, db_scan.texture_db, db_scan.view_modes_db):
        try:
            with db_scan.open_local_db(db_type) as sqlite_db:
                sqlite_db.execute('PRAGMA journal_mode = WAL')
        except sqlite3.Error as e:
            # il passaggio richiede il db libero: la replica funziona anche senza, si riprova alla prossima
            log(f'WAL non attivato su {db_type}: {e}', xbmc.LOGWARNING)


def compact_local_db(full):
    """Recupera lo spazio lasciato dalle righe riscritte, come fa Kodi dopo le scansioni."""
    try:
        with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
            free_pages = sqlite_db.execute('PRAGMA freelist_count').fetchone()[0]
            pages = sqlite_db.execute('PRAGMA page_count').fetchone()[0]
        if full or free_pages > pages * max_free_ratio:
            db_scan.compact_db(db_scan.music_db)
    except sqlite3.Error as e:
        # la replica è già salvata: se Kodi sta usando il db si compatterà la prossima volta
        log(f'Compattazione rimandata: {e}', xbmc.LOGWARNING)


def replicate(full, refresh_all, central_paths, progress, monitor):
    db_params = db_scan.get_db_params()
    use_webdav = db_params.get('sourcetype') == 'webdav'
    gateway = Gateway(db_params)
    with ThreadPoolExecutor(max_workers=1) as executor:
        state_request = executor.submit(gateway.get, 'state')
        check_no_scan(db_params)
    state = state_request.result()
    local_db_name = os.path.basename(db_scan.get_db_path(db_scan.music_db))
    if local_db_name != f"MyMusic{state['schemaVersion']}.db":
        raise ReplicaError(f"Versioni diverse: centrale {state['schemaVersion']}, locale {local_db_name}")

    enable_wal()
    tables = [table for table, _ in entities.values()] + list(children)
    with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
        saved_state = {} if full else get_saved_state(sqlite_db, state['schemaVersion'])
        columns = {table: [column['name'] for column in sqlite_db.execute(f'PRAGMA table_info({table})')]
                   for table in tables}
        local_art_checksums = get_local_art_checksums(sqlite_db)
        # i gateway non aggiornati non mandano idChecksums: si scaricano tutti gli id
        unchanged_ids = get_unchanged_ids(sqlite_db, state.get('idChecksums') or {})
    modified_since = saved_state.get('modifiedSince')
    full = not modified_since
    # la copia completa e l'allineamento di una cartella riscaricano tutto, così correggono anche le differenze locali.
    # Con init no: è la modalità usata a ogni avvio di Kodi
    saved_checksums = {} if full or central_paths else saved_state

    profile_path = xbmcvfs.translatePath(xbmcaddon.Addon().getAddonInfo('profile'))
    xbmcvfs.mkdirs(profile_path)
    stage_path = os.path.join(profile_path, 'stage.db')
    if os.path.exists(stage_path):
        os.remove(stage_path)
    try:
        # si scarica tutto prima di toccare il db musicale, che così resta bloccato solo per la copia finale
        with closing(sqlite3.connect(stage_path)) as stage:
            checksums = download(gateway, stage, columns, modified_since, saved_checksums, local_art_checksums,
                                 unchanged_ids, use_webdav, db_params, progress)
        # le tabelle non scaricate sono vuote nello stage: vanno lasciate come sono
        columns = {table: names for table, names in columns.items()
                   if table not in checksums or checksums[table] != saved_checksums.get(table)}
        check_no_scan(db_params)
        progress.update(90, message='Aggiorno la libreria')
        with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
            sqlite_db.execute('ATTACH DATABASE ? AS stage', (stage_path,))
            if not full and is_diverged(sqlite_db):
                return False
            if full:
                local_only = count_local_only_songs(sqlite_db)
                if local_only and not xbmcgui.Dialog().yesno(
                        addon_name, f'{local_only} brani locali non risultano sul centrale e verranno tolti dalla '
                                    f'libreria (i file non vengono toccati). Continuare?'):
                    raise ReplicaError('Annullata')
                backup_local_db(sqlite_db, profile_path)
            songs_before = count_songs(sqlite_db)
            apply_stage(sqlite_db, columns, full, use_webdav, state, checksums)
            # dopo una copia completa si riallinea comunque tutta la libreria
            changed_paths = [] if full else get_changed_paths(sqlite_db, columns)
            songs_removed = count_songs(sqlite_db) < songs_before
        progress.update(95, message='Compatto il database')
        compact_local_db(full)
    finally:
        if os.path.exists(stage_path):
            os.remove(stage_path)
    log(f"Replica {'completa' if full else 'differenziale'} terminata")
    if full or refresh_all or changed_paths or central_paths or songs_removed:
        refresh_library_views(changed_paths, central_paths, full or refresh_all, db_params, monitor)
    return True


def notify_result(success):
    # library installer attende questa notifica senza timeout: va inviata anche in caso di errore
    xbmc.executebuiltin(f"NotifyAll({addon_id}, {'OnReplicaFinished' if success else 'OnReplicaFailed'})")


def main():
    home_window = xbmcgui.Window(10000)
    if home_window.getProperty(running_property):
        log('Replica già in corso')
        notify_result(False)
        return
    home_window.setProperty(running_property, 'true')
    success = False
    monitor = RefreshMonitor()
    progress = xbmcgui.DialogProgressBG()
    progress.create(addon_name, message='Contatto il server centrale')
    try:
        # RunAddon(script.library.replica,full) forza la copia completa.
        # Con init si riallineano copertine e voci di tutta la libreria anche se non è cambiato nulla
        refresh_all = 'init' in sys.argv[1:]
        # cartelle di cui il centrale segnala nuove copertine, che potrebbero non risultare tra le modifiche
        central_paths = db_scan.get_paths_from_params()
        if not replicate('full' in sys.argv[1:], refresh_all, central_paths, progress, monitor):
            log('Libreria locale disallineata, eseguo una copia completa')
            replicate(True, refresh_all, central_paths, progress, monitor)
        success = True
        message = 'Sincronizzazione completata'
        xbmc.executebuiltin('Container.Refresh')
    except (ReplicaError, requests.RequestException, sqlite3.Error) as e:
        log(f'Replica non riuscita: {e}', xbmc.LOGERROR)
        message = str(e) if isinstance(e, ReplicaError) else 'Replica non riuscita, dettagli nel log'
    finally:
        progress.close()
        home_window.clearProperty(running_property)
        notify_result(success)
    # la replica è già libera: un nuovo avviso del centrale non va perso mentre si attendono le copertine
    if monitor.wait_for_refresh():
        xbmcgui.Dialog().notification(addon_name, message, xbmcaddon.Addon().getAddonInfo('icon'))


if __name__ == '__main__':
    main()
