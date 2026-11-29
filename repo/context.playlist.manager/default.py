import os
from urllib.parse import quote

import xbmc
import xbmcaddon
import xbmcgui
import xbmcvfs

import db_scan


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def encode_playlist_name(playlist_name):
    return quote(playlist_name, safe='()=!$,*+:@/&\'')


def media_paths(media):
    return [line.strip() for line in media.splitlines() if line.strip() and not line.startswith('#')]


def notify_central_error(error):
    log(f'Errore nella sincronizzazione della playlist centralizzata: {error}')
    xbmcgui.Dialog().notification(xbmcaddon.Addon().getAddonInfo('name'), 'Playlist centralizzata non aggiornata',
                                  xbmcgui.NOTIFICATION_ERROR, 5000)


def get_own_central_playlist(playlist_path, db_params):
    playlist_name = os.path.splitext(os.path.basename(playlist_path))[0]
    central_playlist = db_scan.get_central_playlists(db_params).get(db_scan.playlist_file_name(playlist_name))
    if central_playlist and not central_playlist.get('own'):
        log(f"Playlist centralizzata di un altro utente: {central_playlist.get('owner')}")
        central_playlist = None
    return playlist_name, central_playlist


def append_to_central_playlist(playlist_path, added_paths, db_params):
    playlist_name, central_playlist = get_own_central_playlist(playlist_path, db_params)
    if central_playlist:
        song_ids = db_scan.get_central_song_ids(db_params, added_paths)
        songs_to_add = [song_ids[path] for path in added_paths if path in song_ids]
        if songs_to_add:
            db_scan.execute_from_subsonic_gateway(db_params, 'updatePlaylist', {
                'playlistId': central_playlist.get('id'), 'songIdToAdd': songs_to_add})
    else:
        # playlist nuova (o non ancora sul gateway): si crea con tutti i brani del file locale
        all_paths = media_paths(read_playlist(playlist_path))
        song_ids = db_scan.get_central_song_ids(db_params, all_paths)
        db_scan.execute_from_subsonic_gateway(db_params, 'createPlaylist', {
            'name': playlist_name, 'songId': [song_ids[path] for path in all_paths if path in song_ids]})


def remove_from_central_playlist(playlist_path, removed_paths, db_params, is_playlist_deletable):
    _, central_playlist = get_own_central_playlist(playlist_path, db_params)
    if not central_playlist:
        return
    playlist_id = central_playlist.get('id')
    if is_playlist_deletable:
        db_scan.execute_from_subsonic_gateway(db_params, 'deletePlaylist', {'id': playlist_id})
        return
    # gli indici da rimuovere sono le posizioni dei brani nella playlist come la esporta il gateway
    central_paths = media_paths(db_scan.execute_from_subsonic_gateway(db_params, 'exportPlaylist',
                                                                      {'id': playlist_id}, raw=True))
    indexes_to_remove = [index for index, path in enumerate(central_paths) if path in removed_paths]
    if indexes_to_remove:
        db_scan.execute_from_subsonic_gateway(db_params, 'updatePlaylist', {
            'playlistId': playlist_id, 'songIndexToRemove': indexes_to_remove})


def remove_from_playlist(media_to_remove, db_params):
    upload_to_central = db_scan.is_central_playlist_enabled(db_params)
    lines_to_remove = media_to_remove.split('\n')
    # porkaround tremendo: cancello anche con un solo brano dentro
    lines_with_one_track = 3
    is_playlist_deletable = False
    folder_path = xbmcvfs.translatePath(xbmc.getInfoLabel('Container.FolderPath'))
    with xbmcvfs.File(folder_path, 'r') as fr:
        lines = fr.read().split('\n')
    with xbmcvfs.File(folder_path, 'w') as fw:
        written_lines = 0
        for line in lines:
            if line.strip('\n') not in lines_to_remove:
                fw.write(line + '\n')
                written_lines += 1
        if written_lines == lines_with_one_track:
            is_playlist_deletable = True

    if upload_to_central:
        if is_playlist_deletable:
            xbmcvfs.delete(folder_path)
        try:
            remove_from_central_playlist(folder_path, media_paths(media_to_remove), db_params, is_playlist_deletable)
        except Exception as e:
            notify_central_error(e)


def write_playlist(folder, playlist, media, mode, db_params):
    upload_to_central = db_scan.is_central_playlist_enabled(db_params)
    if not folder:
        folder_list = ['music']
        result = xbmcgui.Dialog().select('Seleziona la tipologia di playlist', folder_list)
        if result > -1:
            folder = folder_list[result]
    log(f'Folder: {folder}')
    if mode == 'w':
        playlist_name = xbmcgui.Dialog().input('Inserisci il nome della playlist da creare',
                                               type=xbmcgui.INPUT_ALPHANUM)
        if len(playlist_name) > 1:
            playlist = xbmcvfs.translatePath(os.path.join(f'special://profile/playlists/{folder}',
                                                          f'{playlist_name}.m3u8'))
        else:
            return None
        media = f'#EXTM3U\n{media}'
    else:
        playlist = xbmcvfs.translatePath(os.path.join(f'special://profile/playlists/{folder}', playlist))
    log(f'Path: {playlist}')
    playlist_content = None
    media_added = True
    if mode == 'a':
        # simulo un append
        playlist_content = read_playlist(playlist)
        media_added = media not in playlist_content
        if media_added:
            playlist_content += media
    try:
        with xbmcvfs.File(playlist, 'w') as f:
            if mode == 'a' and playlist_content is not None:
                f.write(playlist_content)
                log(f'Added: {playlist_content}')
            else:
                f.write(media)
                log(f'Added: {media}')
    except Exception as e:
        log(f'Error: {e}')
        return False
    # il file locale va chiuso prima di sincronizzarlo: se nuova, la playlist centrale si crea dal suo contenuto
    if upload_to_central and media_added:
        try:
            append_to_central_playlist(playlist, media_paths(media), db_params)
        except Exception as e:
            notify_central_error(e)
    return True


def read_playlist(playlist_path):
    with xbmcvfs.File(playlist_path) as f:
        playlist_content = f.read()
    return playlist_content


def filter_playlist(playlists):
    basic_playlists = []
    for p in playlists:
        is_playlist = p.find('.m3u8') > 0 or p.find('.m3u') > 0
        if is_playlist:
            basic_playlists.append(p)
    return sorted(basic_playlists)
