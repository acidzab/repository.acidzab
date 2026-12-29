import json
import sqlite3

import xbmc
import xbmcaddon
import xbmcgui
import db_scan


# percorso delle copertine versionate (<host>/image/<image://... codificato>?v=<sha>|auth=basic)
KODI_IMAGE_MARKER = '/image/image%3a'
# quota di pagine vuote oltre la quale conviene compattare il db, come nella replica
max_free_ratio = 0.1


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def get_textures():
    json_get_texture_payload = {
        "jsonrpc": "2.0",
        "method": "Textures.GetTextures",
        "id": "1",
        "params": {
            "properties": [
                "url"
            ],
            "filter": {
                "and": [
                    {
                        "or": [
                            {
                                "field": "url",
                                "operator": "startswith",
                                "value": "image://"
                            },
                            # copertine versionate servite dal webserver del Kodi centrale
                            {
                                "field": "url",
                                "operator": "contains",
                                "value": KODI_IMAGE_MARKER
                            }
                        ]
                    },
                    {
                        "field": "url",
                        "operator": "doesnotcontain",
                        "value": "addons"
                    },
                    {
                        "field": "url",
                        "operator": "doesnotcontain",
                        "value": "etichette"
                    }
                ]
            }
        }
    }
    json_result = xbmc.executeJSONRPC(json.dumps(json_get_texture_payload))
    textures = json.loads(json_result).get('result').get('textures')
    return textures


def encode_to_kodi_image_url(art_url, img_url_prefix):
    encoded_url = art_url
    # Textures.GetTextures restituisce gli url incapsulati (IMAGE_FILES::URLFromFile): anche gli http vanno incapsulati
    if not art_url.startswith('image://'):
        encoded_url = img_url_prefix.format(db_scan.kodi_url_encode(art_url))
    return encoded_url


def get_arts():
    query = '''SELECT DISTINCT URL AS art_url FROM art WHERE TYPE LIKE 'thumb%' '''
    results = db_scan.connect_and_execute_to_local_db(db_scan.music_db, query)
    arts = [encode_to_kodi_image_url(result['art_url'], 'image://{0}/') for result in results if result['art_url'] is not None]
    return arts


def remove_textures(id_textures):
    textures_requests = []
    for (id_rpc, id_texture) in enumerate(id_textures, 1):
        json_texture_remove_payload = {"jsonrpc": "2.0", "method": "Textures.RemoveTexture", "id": id_rpc,
                                       "params": {"textureid": id_texture}}
        textures_requests.append(json_texture_remove_payload)
    json_result = xbmc.executeJSONRPC(json.dumps(textures_requests))
    json_result = json.loads(json_result)
    return json_result


def compact_texture_db():
    try:
        with db_scan.open_local_db(db_scan.texture_db) as sqlite_db:
            free_pages = sqlite_db.execute('PRAGMA freelist_count').fetchone()[0]
            pages = sqlite_db.execute('PRAGMA page_count').fetchone()[0]
        if free_pages > pages * max_free_ratio:
            db_scan.compact_db(db_scan.texture_db)
    except sqlite3.Error as e:
        # le texture sono già state rimosse: se Kodi sta usando il db si compatterà la prossima volta
        xbmc.log(f'Compattazione delle texture rimandata: {e}', xbmc.LOGWARNING)


def has_unused_textures():
    """Controllo veloce sui db: quasi sempre non c'è nulla da rimuovere e si evita di farsi elencare le texture da Kodi."""
    textures_query = "SELECT url FROM texture WHERE url NOT LIKE '%addons%' AND url NOT LIKE '%etichette%'"
    arts_query = "SELECT DISTINCT url FROM art WHERE type LIKE 'thumb%'"
    art_urls = {url for (url,) in db_scan.connect_and_execute_to_local_db(db_scan.music_db, arts_query)}
    textures = db_scan.connect_and_execute_to_local_db(db_scan.texture_db, textures_query)
    return any(url not in art_urls for (url,) in textures)


def clean_texture_cache():
    if not has_unused_textures():
        return
    textures = get_textures()
    artworks = set(get_arts())
    id_textures_to_remove = [texture.get('textureid') for texture in textures if texture.get('url') not in artworks]
    if id_textures_to_remove:
        remove_textures(id_textures_to_remove)
        compact_texture_db()
        msg = f'Rimosse {len(id_textures_to_remove)} texture dalla cache locale'
        log(msg)
        dialog = xbmcgui.Dialog()
        icon_path = xbmcaddon.Addon().getAddonInfo('path') + '/' + 'icon.png'
        dialog.notification(addon_name, msg, icon_path)


if __name__ == '__main__':
    addon_name = xbmcaddon.Addon().getAddonInfo('name')
    addon_id = xbmcaddon.Addon().getAddonInfo('id')
    log(addon_name)
    try:
        clean_texture_cache()
    finally:
        # music art preloader attende questa notifica senza timeout: va inviata anche in caso di errore
        xbmc.executebuiltin(f'NotifyAll({addon_id}, OnTextureCacheCleaned)')
