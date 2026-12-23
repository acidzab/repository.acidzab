import xbmcvfs

ARTISTS_NODE_PATH = 'special://masterprofile/library/music/artists.xml'
# 133 = stringa core "Artisti"
ARTISTS_NODE = """<?xml version="1.0" ?>
<node order="30" type="folder">
	<label>133</label>
	<icon>DefaultMusicArtists.png</icon>
	<path>plugin://plugin.audio.artistdisco/</path>
</node>
"""

if __name__ == '__main__':
    if not xbmcvfs.exists(ARTISTS_NODE_PATH):
        with xbmcvfs.File(ARTISTS_NODE_PATH, 'w') as node_file:
            node_file.write(ARTISTS_NODE)
