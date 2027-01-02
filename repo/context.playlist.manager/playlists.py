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
SONG_PROPERTIES = ['title', 'artist', 'album', 'albumartist', 'track', 'disc', 'duration', 'year', 'genre',
                   'rating', 'userrating', 'playcount', 'file', 'thumbnail', 'fanart']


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
        # Kodi segnala come cartelle solo le playlist che sa aprire: le altre m3u le apre questo plugin
        is_folder = playlist.get('filetype') == 'directory'
        menu = [(xbmc.getLocalizedString(117), f"RunPlugin({playlists_url}?{urlencode({'delete': path})})")]
        target = path
        if not is_folder and is_m3u(path):
            is_folder = True
            target = playlist_url(path)
            menu.insert(0, (xbmc.getLocalizedString(586), f'ActivateWindow(musicplaylisteditor,"{path}")'))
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


def get_library_song(path):
    folder, _, file_name = path.rpartition('/')
    songs = rpc('AudioLibrary.GetSongs', {'properties': SONG_PROPERTIES, 'filter': {'and': [
        {'field': 'path', 'operator': 'is', 'value': f'{folder}/'},
        {'field': 'filename', 'operator': 'is', 'value': file_name}]}}).get('songs', [])
    return next((song for song in songs if song['file'] == path), None)


def song_item(title, path):
    item = xbmcgui.ListItem(title)
    item.setProperty('IsPlayable', 'true')
    item.setArt({'icon': 'DefaultAudio.png'})
    tag = item.getMusicInfoTag()
    tag.setURL(path)
    song = get_library_song(path)
    if not song:
        tag.setTitle(title)
        return item
    artist = ' / '.join(song['artist'])
    item.setLabel(f"{song['track']:02}. {artist} - {song['title']}")
    item.setArt({'thumb': song['thumbnail'], 'fanart': song['fanart']})
    tag.setDbId(song['songid'], 'song')
    tag.setTitle(song['title'])
    tag.setArtist(artist)
    tag.setAlbum(song['album'])
    tag.setAlbumArtist(' / '.join(song['albumartist']))
    tag.setTrack(song['track'])
    tag.setDisc(song['disc'])
    tag.setDuration(song['duration'])
    tag.setYear(song['year'])
    tag.setGenres(song['genre'])
    tag.setRating(song['rating'])
    tag.setUserRating(song['userrating'])
    tag.setPlayCount(song['playcount'])
    return item


def list_songs(handle, playlist_path):
    db_params = db_scan.get_db_params()
    use_webdav = db_params.get('sourcetype') == 'webdav'
    xbmcplugin.setContent(handle, 'songs')
    xbmcplugin.setPluginCategory(handle, os.path.splitext(os.path.basename(playlist_path))[0])
    for title, path in parse_playlist(read_playlist(xbmcvfs.translatePath(playlist_path))):
        if use_webdav:
            path = db_scan.convert_from_smb_to_davs(path, db_params)
        xbmcplugin.addDirectoryItem(handle, path, song_item(title, path), False)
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
