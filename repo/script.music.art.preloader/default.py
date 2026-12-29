import json
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import db_scan
import xbmc
import xbmcaddon
import xbmcgui
import xbmcvfs

addon_name = xbmcaddon.Addon().getAddonInfo('name')
addon_id = xbmcaddon.Addon().getAddonInfo('id')
_texture_semaphore = threading.Semaphore(4)


class CacheCleanerMonitor(xbmc.Monitor):
    def __init__(self):
        super(CacheCleanerMonitor, self).__init__()
        self.cache_clean_finished = False

    def onNotification(self, sender, method, data):
        if sender == 'script.texture.cache.cleaner' and method == 'Other.OnTextureCacheCleaned':
            self.cache_clean_finished = True

    def wait_for_cache_clean(self):
        """Attende il completamento della scansione"""
        while not self.cache_clean_finished and not self.abortRequested():
            self.waitForAbort(0.5)  # controlla ogni 500ms
        return not self.abortRequested()


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def execute_addon_with_rpc(addon_id):
    execute_addon = {
        "jsonrpc": "2.0",
        "method": "Addons.ExecuteAddon",
        "id": "1",
        "params": {
            "addonid": addon_id,
            "wait": True
        }
    }
    json_result = xbmc.executeJSONRPC(json.dumps(execute_addon))
    json_result = json.loads(json_result).get('result')
    return json_result


def get_missing_arts():
    """Copertine della libreria non ancora in cache, una sola volta ciascuna, divise per tipo di media."""
    arts_query = '''
                 SELECT art.media_type, art.url, COALESCE(album.strAlbum, artist.strArtist, song.strTitle, '') AS label
                 FROM art
                          LEFT JOIN album ON art.media_type = 'album' AND album.idAlbum = art.media_id
                          LEFT JOIN artist ON art.media_type = 'artist' AND artist.idArtist = art.media_id
                          LEFT JOIN song ON art.media_type = 'song' AND song.idSong = art.media_id
                 WHERE art.type LIKE 'thumb%'
                   AND art.media_type IN ('album', 'artist', 'song')
                   AND art.url != ''
                 GROUP BY art.url'''
    # dal db e non da Textures.GetTextures: gli url sono in chiaro come in art e ci sono anche quelli esterni
    cached_results = db_scan.connect_and_execute_to_local_db(db_scan.texture_db, 'SELECT url FROM texture')
    cached_urls = {url for (url,) in cached_results}
    missing_arts = {}
    for (media_type, url, label) in db_scan.connect_and_execute_to_local_db(db_scan.music_db, arts_query):
        if url not in cached_urls:
            thumbnail = url if url.startswith('image://') else db_scan.to_kodi_image_url(url)
            missing_arts.setdefault(media_type, []).append({'label': label, 'thumbnail': thumbnail})
    return missing_arts


def _cache_single_texture(entity_name, thumbnail):
    """Cacha una singola texture in modo thread-safe"""
    with _texture_semaphore:
        try:
            with xbmcvfs.File(thumbnail):
                pass
            return entity_name, thumbnail, True
        except Exception as e:
            log(f'Errore caching texture {entity_name} - {thumbnail}: {e}')
            return entity_name, thumbnail, False


def cache_medias_textures(entities_by_type):
    progress = xbmcgui.DialogProgressBG()
    progress.create(addon_name)
    lock = threading.Lock()

    try:
        for entity_type in entities_by_type.keys():
            msg = {
                'album': 'Processing Albums',
                'song': 'Processing Songs',
                'artist': 'Processing Artists'
            }.get(entity_type, 'Processing Music')

            progress.update(message=msg)
            entities = entities_by_type.get(entity_type)

            # Costruisce il dizionario futures: (entity_name, thumbnail)
            tasks = {}
            for entity in entities:
                for field in entity.keys():
                    if field.startswith('thumb'):
                        thumbnail = entity.get(field)
                        if thumbnail:
                            tasks[(entity.get('label'), thumbnail)] = entity.get('label')

            total = len(tasks)
            if total == 0:
                continue

            completed = 0

            with ThreadPoolExecutor(max_workers=4) as executor:
                futures = {
                    executor.submit(_cache_single_texture, entity_name, thumbnail): (entity_name, thumbnail)
                    for (entity_name, thumbnail) in tasks.keys()
                }
                for future in as_completed(futures):
                    entity_name, thumbnail, success = future.result()
                    with lock:
                        completed += 1
                        percent = int((completed / total) * 100)
                        progress.update(percent=percent, message=entity_name)
    finally:
        progress.close()


def preload_music_cache():
    # anche dopo una scansione: texture refresh ha già tolto dalla cache le copertine da ricaricare
    cache_medias_textures(get_missing_arts())
    # creato prima di avviare il cleaner, per non perderne la notifica
    monitor = CacheCleanerMonitor()
    execute_addon_with_rpc("script.texture.cache.cleaner")
    if monitor.wait_for_cache_clean():
        xbmc.log('Pulizia della cache delle texture completata', xbmc.LOGINFO)


if __name__ == '__main__':
    log(addon_name)
    try:
        preload_music_cache()
    finally:
        # texture refresh attende questa notifica senza timeout: va inviata anche in caso di errore
        xbmc.executebuiltin(f'NotifyAll({addon_id}, OnArtsPreloaded)')
