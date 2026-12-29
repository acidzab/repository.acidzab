import json

import db_scan
import xbmc
import xbmcaddon

addon_name = xbmcaddon.Addon().getAddonInfo('name')
addon_id = xbmcaddon.Addon().getAddonInfo('id')


class AlignMonitor(xbmc.Monitor):
    def __init__(self):
        super(AlignMonitor, self).__init__()
        self.align_finished = False
        self.file_viewer_done = False
        self.label_preloader_done = False
        self.arts_preloader_done = False

    def onNotification(self, sender, method, data):
        is_label_preloader_installed = xbmc.getCondVisibility('System.HasAddon(script.label.preloader)')
        file_viewer_executed = sender == 'script.file.viewer' and method == 'Other.OnViewSwitched'
        arts_preloader_executed = sender == 'script.music.art.preloader' and method == 'Other.OnArtsPreloaded'
        label_preloader_executed = sender == 'script.label.preloader' and method == 'Other.OnLabelsPreloaded'
        if file_viewer_executed:
            self.file_viewer_done = True
        if arts_preloader_executed:
            self.arts_preloader_done = True
        if label_preloader_executed or not is_label_preloader_installed:
            self.label_preloader_done = True
        if self.file_viewer_done and self.arts_preloader_done and self.label_preloader_done:
            self.align_finished = True

    def wait_for_align(self):
        """Attende il completamento della scansione"""
        while not self.align_finished and not self.abortRequested():
            self.waitForAbort(0.5)  # controlla ogni 500ms
        return not self.abortRequested()

    def reset(self):
        """Reset per la prossima scansione"""
        self.align_finished = False


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def execute_addon_with_builtin(addon_id, params=None):
    builtin_cmd = f'RunAddon({addon_id})'
    if params:
        builtin_cmd = f'RunAddon({addon_id},{params})'
    xbmc.executebuiltin(builtin_cmd, True)


def remove_textures(id_textures):
    textures_requests = []
    for (id_rpc, id_texture) in enumerate(id_textures, 1):
        json_texture_remove_payload = {"jsonrpc": "2.0", "method": "Textures.RemoveTexture", "id": id_rpc,
                                       "params": {"textureid": id_texture}}
        textures_requests.append(json_texture_remove_payload)
    splitted_requests = db_scan.split_json(textures_requests)
    for splitted_request in splitted_requests:
        xbmc.executeJSONRPC(json.dumps(splitted_request))


def get_textures_id(id_albums):
    """Id in cache delle copertine di album e brani da rileggere. Quelle con la versione nell'url (?v=hash) restano:
    se l'immagine cambia cambia anche l'url, e quello nuovo lo scarica art preloader."""
    arts_query = '''
                 SELECT art.url, COALESCE(song.idAlbum, art.media_id) AS idAlbum
                 FROM art
                          LEFT JOIN song ON art.media_type = 'song' AND song.idSong = art.media_id
                 WHERE art.media_type IN ('album', 'song')
                   AND art.type LIKE 'thumb%'
                   AND art.url NOT LIKE '%?v=%' '''
    id_albums = set(id_albums)
    urls = {url for (url, id_album) in db_scan.connect_and_execute_to_local_db(db_scan.music_db, arts_query)
            if id_album in id_albums}
    textures = db_scan.connect_and_execute_to_local_db(db_scan.texture_db, 'SELECT id, url FROM texture')
    return [id_texture for (id_texture, url) in textures if url in urls]


def refresh_textures(paths, exec_mode, paths_from_params):
    id_albums = db_scan.get_album_ids_by_paths(paths)
    # con init non ci sono album da ricaricare. Ai loghi delle etichette pensa label preloader
    textures_id = get_textures_id(id_albums) if id_albums else []
    if textures_id:
        remove_textures(textures_id)
    # cartella inesistente: Kodi non legge file, ma a fine scansione ricontrolla se la libreria ha contenuti
    scan_payload = {"jsonrpc": "2.0", "method": "AudioLibrary.Scan", "id": "1",
                    "params": {"directory": "/script.texture.refresh", "showdialogs": False}}
    xbmc.executeJSONRPC(json.dumps(scan_payload))
    query_string = ';'.join([f"path={path}" for path in paths_from_params if path])
    base_params = db_scan.encode_string(f'?{query_string}', safe_chars='()!')
    params_with_exec_mode = db_scan.encode_string(f'?{query_string};mode={exec_mode}', safe_chars='()!')
    # creato prima di avviare gli addon, per non perderne le notifiche
    monitor = AlignMonitor()
    execute_addon_with_builtin("script.file.viewer", params_with_exec_mode)
    execute_addon_with_builtin("script.music.art.preloader")
    execute_addon_with_builtin("script.label.preloader", base_params)
    execute_addon_with_builtin("script.alphabetic.library")
    execute_addon_with_builtin("script.genres.preloader")
    if monitor.wait_for_align():
        monitor.reset()
        builtin_cmd = f'NotifyAll({addon_id}, OnTextureRefreshed)'
        xbmc.executebuiltin(builtin_cmd)


def execute_texture_refresh():
    db_params = db_scan.get_db_params()
    paths_from_params = db_scan.get_paths_from_params()
    # avviato a mano, senza parametri, riallinea tutta la libreria
    exec_mode = db_scan.get_exec_mode() or ('scan' if paths_from_params else 'init')
    use_webdav = db_params.get('sourcetype') == 'webdav'
    added_paths = []
    if paths_from_params:
        for path in paths_from_params:
            path = db_scan.convert_from_smb_to_davs(path) if use_webdav else path
            if path not in added_paths:
                added_paths.append(path)
    refresh_textures(added_paths, exec_mode, paths_from_params)


if __name__ == '__main__':
    log(addon_name)
    execute_texture_refresh()
