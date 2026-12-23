import sys

import db_scan
import xbmc


def align_item_to_central_db():
    # replica le modifiche e aggiorna copertine e viste della cartella scelta
    central_path = db_scan.convert_from_davs_to_smb(sys.listitem.getPath())
    params = db_scan.encode_string(f'?path={central_path}', safe_chars='()!')
    xbmc.executebuiltin(f'RunAddon(script.library.replica,{params})')


if __name__ == '__main__':
    align_item_to_central_db()
