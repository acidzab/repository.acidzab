import json
import os
import re
import sys
from urllib.parse import urlencode, parse_qsl

import xbmc
import xbmcgui
import xbmcplugin
import xbmcvfs

import db_scan
from default import is_m3u, log, playlist_url, playlists_url, read_playlist

NATIVE_PLAYLISTS = 'special://musicplaylists/'
# come CPlayListFactory di Kodi, più le smart playlist
PLAYLIST_EXTENSIONS = ('.m3u', '.m3u8', '.b4s', '.pls', '.strm', '.wpl', '.asx', '.ram', '.url', '.pxml', '.xspf', '.xsp')
SQLITE_PARAMS_LIMIT = 999
# copertina del brano, poi quella del suo disco, poi quella dell'album
SONGS_QUERY = '''
    SELECT songview.*, COALESCE(
        (SELECT url FROM art WHERE media_id = idSong AND media_type = 'song' AND type = 'thumb'),
        (SELECT url FROM art WHERE media_id = idAlbum AND media_type = 'album' AND type = 'thumb' || (iTrack >> 16)),
        (SELECT url FROM art WHERE media_id = idAlbum AND media_type = 'album' AND type = 'thumb')) AS thumb
    FROM songview
    WHERE strPath IN (%s)'''


def rpc(method, params):
    response = json.loads(xbmc.executeJSONRPC(json.dumps(
        {'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params})))
    if 'error' in response:
        log(f"{method}: {response['error']}")
    return response.get('result') or {}


def add_native_entry(handle, path, label_id, icon, is_folder):
    item = xbmcgui.ListItem(xbmc.getLocalizedString(label_id))
    item.setArt({'icon': icon})
    if not is_folder:
        item.setProperty('SpecialSort', 'bottom')
    xbmcplugin.addDirectoryItem(handle, path, item, is_folder)


def list_playlists(handle):
    xbmcplugin.setContent(handle, 'playlists')
    xbmcplugin.setPluginCategory(handle, xbmc.getLocalizedString(136))
    for playlist in rpc('Files.GetDirectory', {'directory': NATIVE_PLAYLISTS}).get('files', []):
        path = playlist['file']
        if not path.rstrip('/').lower().endswith(PLAYLIST_EXTENSIONS):
            continue
        # le m3u le apre questo plugin: Kodi non apre quelle con un solo brano e per le altre cerca le copertine sui file
        is_folder = playlist.get('filetype') == 'directory'
        menu = [(xbmc.getLocalizedString(117), f"RunPlugin({playlists_url}?{urlencode({'delete': path})})")]
        target = path
        if is_m3u(path):
            is_folder = True
            target = playlist_url(path)
            # voci che Kodi non offre sulle cartelle dei plugin
            menu = [(xbmc.getLocalizedString(208), f'PlayMedia("{path}")'),
                    (xbmc.getLocalizedString(10008), f'QueueMedia("{path}")'),
                    (xbmc.getLocalizedString(586), f'ActivateWindow(musicplaylisteditor,"{path}")'),
                    *menu]
        item = xbmcgui.ListItem(playlist['label'])
        item.setArt({'icon': 'DefaultPlaylist.png'})
        item.setProperty('InfoListPath', target)  # letta da InfoListPathVar della skin
        item.addContextMenuItems(menu)
        xbmcplugin.addDirectoryItem(handle, target, item, is_folder)
    # voci che Kodi aggiunge solo al suo elenco
    party_mode = 'special://profile/PartyMode.xsp'
    if not xbmcvfs.exists(party_mode):
        party_mode = 'special://masterprofile/PartyMode.xsp'
    add_native_entry(handle, party_mode, 16035, 'DefaultPartyMode.png', True)
    add_native_entry(handle, 'newplaylist://', 525, 'DefaultAddSource.png', False)
    add_native_entry(handle, 'newsmartplaylist://music', 21437, 'DefaultAddSource.png', False)
    xbmcplugin.addSortMethod(handle, xbmcplugin.SORT_METHOD_LABEL)
    xbmcplugin.endOfDirectory(handle, cacheToDisc=False)


def parse_playlist(content):
    """Coppie (titolo, percorso) dei brani di una m3u."""
    songs = []
    title = None
    for line in map(str.strip, content.splitlines()):
        info = re.match(r'#EXTINF:[^,]*,(.*)', line)
        if info:
            title = info.group(1)
        elif line and not line.startswith('#'):
            songs.append((title or os.path.basename(line), line))
            title = None
    return songs


def get_library_songs(paths):
    """Brani della libreria per percorso, letti dal db locale senza toccare i file."""
    folders = list({path.rpartition('/')[0] + '/' for path in paths})
    songs = {}
    with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
        for i in range(0, len(folders), SQLITE_PARAMS_LIMIT):
            chunk = folders[i:i + SQLITE_PARAMS_LIMIT]
            for song in db_scan.execute_on_db(sqlite_db, SONGS_QUERY % ','.join('?' * len(chunk)), chunk):
                songs[song['strPath'] + song['strFileName']] = song
    return songs


def song_item(position, title, path, song):
    item = xbmcgui.ListItem(title)
    item.setProperty('IsPlayable', 'true')
    # setInfo segna i tag come già caricati e la copertina è sempre valorizzata: così Kodi non va a cercarli sui file
    item.setInfo('music', {'count': position})
    item.setArt({'icon': 'DefaultAudio.png', 'thumb': (song and song['thumb']) or 'DefaultAudio.png'})
    tag = item.getMusicInfoTag()
    tag.setURL(path)
    if not song:
        tag.setTitle(title)
        return item
    tag.setDbId(song['idSong'], 'song')
    tag.setTitle(song['strTitle'])
    tag.setArtist(song['strArtists'] or '')
    tag.setAlbum(song['strAlbum'] or '')
    tag.setAlbumArtist(song['strAlbumArtists'] or '')
    tag.setDisc(song['iTrack'] >> 16)
    tag.setTrack(song['iTrack'] & 0xffff)
    tag.setDuration(song['iDuration'] or 0)
    tag.setYear(int((song['strReleaseDate'] or '0')[:4]))
    tag.setGenres((song['strGenres'] or '').split(' / '))
    tag.setRating(song['rating'] or 0.0)
    tag.setUserRating(song['userrating'] or 0)
    tag.setPlayCount(song['iTimesPlayed'] or 0)
    return item


def list_songs(handle, playlist_path):
    db_params = db_scan.get_db_params()
    use_webdav = db_params.get('sourcetype') == 'webdav'
    xbmcplugin.setContent(handle, 'songs')
    xbmcplugin.setPluginCategory(handle, os.path.splitext(os.path.basename(playlist_path))[0])
    songs = parse_playlist(read_playlist(xbmcvfs.translatePath(playlist_path)))
    if use_webdav:
        songs = [(title, db_scan.convert_from_smb_to_davs(path, db_params)) for title, path in songs]
    library_songs = get_library_songs([path for _, path in songs])
    for position, (title, path) in enumerate(songs):
        item = song_item(position, title, path, library_songs.get(path))
        xbmcplugin.addDirectoryItem(handle, path, item, False, len(songs))
    # gli stessi ordinamenti della vista nativa delle playlist, il primo è quello di default
    xbmcplugin.addSortMethod(handle, xbmcplugin.SORT_METHOD_PLAYLIST_ORDER)
    for sort_method in (xbmcplugin.SORT_METHOD_TRACKNUM, xbmcplugin.SORT_METHOD_TITLE, xbmcplugin.SORT_METHOD_ALBUM,
                        xbmcplugin.SORT_METHOD_ARTIST, xbmcplugin.SORT_METHOD_DURATION,
                        xbmcplugin.SORT_METHOD_SONG_RATING):
        xbmcplugin.addSortMethod(handle, sort_method, '[%N. ]%A - %T')
    xbmcplugin.endOfDirectory(handle, cacheToDisc=False)


def delete_playlist(playlist_path):
    # come l'Elimina di Kodi: cancella solo il file locale
    if xbmcgui.Dialog().yesno(xbmc.getLocalizedString(117), os.path.basename(playlist_path)):
        xbmcvfs.delete(playlist_path)
        xbmc.executebuiltin('Container.Refresh')


def main():
    handle = int(sys.argv[1])
    params = dict(parse_qsl(sys.argv[2][1:]))
    if params.get('delete'):
        delete_playlist(params['delete'])
    elif params.get('file'):
        list_songs(handle, params['file'])
    else:
        list_playlists(handle)


if __name__ == '__main__':
    main()
