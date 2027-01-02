import xbmcvfs

from default import playlists_url

PLAYLISTS_NODE_PATH = 'special://masterprofile/library/music/playlists.xml'
NATIVE_PATH = '<path>special://musicplaylists/</path>'
PLUGIN_PATH = f'<path>{playlists_url}</path>'
# 136 = stringa core "Playlist"
PLAYLISTS_NODE = f"""<?xml version="1.0" ?>
<node order="90" type="folder">
	<label>136</label>
	<icon>DefaultMusicPlaylists.png</icon>
	{PLUGIN_PATH}
</node>
"""


def install_node():
    """Fa puntare il nodo Playlist della libreria all'elenco dell'addon; un nodo personalizzato resta com'è."""
    node_path = xbmcvfs.translatePath(PLAYLISTS_NODE_PATH)
    if xbmcvfs.exists(node_path):
        with xbmcvfs.File(node_path) as node_file:
            node = node_file.read()
        if NATIVE_PATH not in node:
            return
        node = node.replace(NATIVE_PATH, PLUGIN_PATH)
    else:
        node = PLAYLISTS_NODE
    with xbmcvfs.File(node_path, 'w') as node_file:
        node_file.write(node)


if __name__ == '__main__':
    install_node()
