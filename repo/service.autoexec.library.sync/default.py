import os.path
from concurrent.futures import ThreadPoolExecutor

import xbmc
import xbmcaddon
import xbmcvfs

import db_scan

addon_name = xbmcaddon.Addon().getAddonInfo('name')


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def execute_addon_with_builtin(addon_id, params=None):
    builtin_cmd = f'RunAddon({addon_id},{params})' if params else f'RunAddon({addon_id})'
    xbmc.executebuiltin(builtin_cmd, True)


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

    def export_playlist(playlist):
        return db_scan.execute_from_subsonic_gateway(db_params, 'exportPlaylist', {'id': playlist.get('id')}, raw=True)

    # vanno scaricate tutte: la data del gateway non cambia se un brano viene spostato o rinominato.
    # Più di una alla volta, così ci sono già quando file viewer, a fine replica, ne imposta le viste
    with ThreadPoolExecutor(max_workers=8) as executor:
        contents = executor.map(export_playlist, central_playlists.values())
        for file_name, content in zip(central_playlists, contents):
            local_file = f'{file_name}.m3u8'
            central_files.add(local_file)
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


def sync_library(replica_mode=None):
    log(addon_name)
    db_params = db_scan.get_db_params()
    # copia i dati dal db centrale senza leggere i file, poi aggiorna copertine e voci della libreria.
    # RunAddon non ne attende la fine: intanto si scaricano le playlist, che alla replica non servono
    execute_addon_with_builtin('script.library.replica', replica_mode)
    if db_scan.is_central_playlist_enabled(db_params):
        try:
            sync_playlists_from_central(db_params)
        except Exception as e:
            # le playlist non devono bloccare l'allineamento della libreria
            xbmc.log(f'Sincronizzazione delle playlist non riuscita: {e}', xbmc.LOGERROR)


def init_music_database():
    sync_library('init')
    execute_addon_with_builtin('service.scan.checker')


if __name__ == "__main__":
    sync_library()
