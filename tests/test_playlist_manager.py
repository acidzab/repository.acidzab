"""python -m unittest discover tests  (moduli di Kodi simulati, file veri in una cartella temporanea)"""
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import MagicMock

ADDON = os.path.join(os.path.dirname(__file__), '..', 'repo', 'context.playlist.manager')
sys.path.insert(0, ADDON)
for name in ('xbmc', 'xbmcaddon', 'xbmcgui', 'xbmcplugin', 'xbmcvfs', 'db_scan'):
    sys.modules[name] = MagicMock()
import xbmc
import xbmcplugin
import xbmcvfs
import db_scan
import autoexec
import default
import playlists

HEADER = '#EXTM3U\n'
ONE = '#EXTINF:10,01. A - Uno\nsmb://h/a/1.flac\n'
TWO = '#EXTINF:20,02. B - Due, bis\nsmb://h/b/2.flac\n'


class KodiFile:
    def __init__(self, path, mode='r'):
        self.f = open(path, mode, encoding='utf-8')

    def __enter__(self):
        return self.f

    def __exit__(self, *_):
        self.f.close()


class PlaylistManagerTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = os.path.join(tmp.name, "L'à + b & c, d.m3u8")
        xbmcvfs.translatePath = lambda p: self.path
        xbmcvfs.File = KodiFile
        xbmcvfs.exists = os.path.exists
        xbmcvfs.delete = os.remove
        xbmcplugin.reset_mock()
        db_scan.reset_mock()
        db_scan.is_central_playlist_enabled.return_value = False

    def write(self, content):
        with open(self.path, 'w', encoding='utf-8') as f:
            f.write(content)

    def read(self):
        with open(self.path, encoding='utf-8') as f:
            return f.read()

    def remove(self, media, folder_path):
        xbmc.getInfoLabel.return_value = folder_path
        return default.remove_from_playlist(media, {})

    def test_remove_leaves_last_song_and_central_playlist(self):
        self.write(HEADER + ONE + TWO)
        db_scan.is_central_playlist_enabled.return_value = True
        db_scan.get_central_playlists.return_value.get.return_value = {'id': '7', 'own': True}
        db_scan.execute_from_subsonic_gateway.return_value = self.read()
        # il titolo mostrato da Kodi può differire da quello scritto nel file
        self.assertEqual(self.remove('#EXTINF:20,altro\nsmb://h/b/2.flac\n', 'special://x.m3u8'), ('special://x.m3u8', 1))
        self.assertEqual(self.read(), HEADER + ONE)
        calls = [c.args[1] for c in db_scan.execute_from_subsonic_gateway.call_args_list]
        self.assertEqual(calls, ['exportPlaylist', 'updatePlaylist'])

    def test_remove_last_song_from_plugin_listing_deletes(self):
        self.write(HEADER + ONE)
        db_scan.is_central_playlist_enabled.return_value = True
        db_scan.get_central_playlists.return_value.get.return_value = {'id': '7', 'own': True}
        self.assertEqual(self.remove(ONE, default.playlist_url(self.path)), (self.path, 0))
        self.assertFalse(os.path.exists(self.path))
        self.assertEqual(db_scan.execute_from_subsonic_gateway.call_args.args[1], 'deletePlaylist')

    def test_empty_read_never_deletes(self):
        self.write('')
        db_scan.is_central_playlist_enabled.return_value = True
        self.remove(ONE, 'special://x.m3u8')
        self.assertTrue(os.path.exists(self.path))
        db_scan.execute_from_subsonic_gateway.assert_not_called()

    def test_only_single_song_playlists_use_the_plugin(self):
        base = 'special://profile/playlists/music/'
        xbmc.executeJSONRPC.side_effect = None
        xbmc.executeJSONRPC.return_value = json.dumps({'result': {'files': [
            {'file': base + 'molti.m3u8', 'label': 'molti', 'filetype': 'directory'},
            {'file': base + 'uno.m3u8', 'label': 'uno', 'filetype': 'file'},
            {'file': base + 'radio.pls', 'label': 'radio', 'filetype': 'file'},
            {'file': base + 'cover.jpg', 'label': 'cover', 'filetype': 'file'}]}})
        playlists.list_playlists(1)
        added = [(c.args[1], c.args[3]) for c in xbmcplugin.addDirectoryItem.call_args_list]
        self.assertEqual(added[:3], [(base + 'molti.m3u8', True), (default.playlist_url(base + 'uno.m3u8'), True),
                                     (base + 'radio.pls', False)])
        self.assertEqual([path for path, _ in added[4:]], ['newplaylist://', 'newsmartplaylist://music'])

    def test_list_songs_with_and_without_library(self):
        self.write(HEADER + ONE + TWO)
        song = dict.fromkeys(playlists.SONG_PROPERTIES, 0)
        song.update(songid=5, title='Uno', artist=['A'], albumartist=['A'], genre=[], file='smb://h/a/1.flac')

        def rpc(request):
            name = json.loads(request)['params']['filter']['and'][1]['value']
            return json.dumps({'result': {'songs': [song] if name == '1.flac' else []}})
        xbmc.executeJSONRPC.side_effect = rpc
        playlists.list_songs(1, self.path)
        self.assertEqual([c.args[1] for c in xbmcplugin.addDirectoryItem.call_args_list],
                         ['smb://h/a/1.flac', 'smb://h/b/2.flac'])
        self.assertEqual(playlists.parse_playlist(TWO), [('02. B - Due, bis', 'smb://h/b/2.flac')])

    def test_node_changes_only_the_native_path(self):
        self.write('<node order="5"><path>special://musicplaylists/</path></node>')
        autoexec.install_node()
        expected = f'<node order="5"><path>{default.playlists_url}</path></node>'
        self.assertEqual(self.read(), expected)
        autoexec.install_node()
        self.assertEqual(self.read(), expected)


if __name__ == '__main__':
    unittest.main()
