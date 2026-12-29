import json
import os
import re
import string
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import unquote
from xml.dom import minidom

import db_scan
import unicodedata
import xbmc
import xbmcaddon
import xbmcgui
import xbmcvfs
from unidecode import unidecode

db_params = db_scan.get_db_params()
smb_base_source = db_params.get('sambasource')
dav_base_source = db_params.get('webdavsource')
central_etichette_path = f'{dav_base_source}/etichette/' if db_params.get(
    'sourcetype') == 'webdav' else f'{smb_base_source}/etichette/'
etichette_local_special = 'special://masterprofile/library/music/etichette/'
etichette_local = xbmcvfs.translatePath(etichette_local_special)
kodi_label_default_icon = 'DefaultMusicAlbums.png'
main_node_label = 'Etichette Discografiche'
main_node_icon = 'DefaultAddonAlbumInfo.png'
folder_node_icon = 'DefaultFolder.png'
main_node_order = 40
sqlite_params_limit = 999
smb_safe_chars = '()!'
non_alphabetical_folder = 'NSP'
allowed_files = ('.jpg', '.jpeg', '.png')
# {'A/logo.jpg': [dimensione, data]}, lo aggiorna acidzab-music-suite a ogni modifica dei loghi
central_index_path = f'{central_etichette_path}loghi.json'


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
                "field": "url",
                "operator": "contains",
                "value": "etichette"
            }
        }
    }
    json_result = xbmc.executeJSONRPC(json.dumps(json_get_texture_payload))
    textures_res = json.loads(json_result).get('result').get('textures')
    return textures_res


def get_textures_urls(textures):
    textures_urls = []
    for texture in textures:
        textures_urls.append(texture.get('url'))
    return textures_urls


def sanitize(original_string, pattern, replace=""):
    sanitized_string = re.sub(pattern, replace, original_string)
    final_sanitized_string = ''.join(c for c in sanitized_string if unicodedata.category(c)[0] != 'C')
    return final_sanitized_string


def get_label_filename(label):
    return sanitize(label, r"[^\w\s\-]").lower().replace(' ', '')


# nomi label a cui può appartenere un file: quello esatto e quello senza cifre finali (foo2.jpg -> foo2, foo)
def get_label_stems(file):
    stem = file.split('.')[0]
    return {stem, stem.rstrip(string.digits)}


def remove_textures(id_textures):
    textures_requests = []
    for (id_rpc, id_texture) in enumerate(id_textures, 1):
        json_texture_remove_payload = {"jsonrpc": "2.0", "method": "Textures.RemoveTexture", "id": id_rpc,
                                       "params": {"textureid": id_texture}}
        textures_requests.append(json_texture_remove_payload)
    json_result = xbmc.executeJSONRPC(json.dumps(textures_requests))
    json_result = json.loads(json_result)
    return json_result


def get_label_folder_name(label):
    label_folder_name = None
    if label:
        label_folder_name = label[0].capitalize()
        '''
        Lo -> altri caratteri
        Ll -> minuscolo
        Lu -> maiuscolo
        cambio di approccio: controllo che appartenga alle categorie unicode N*, S*, P* (Numberi, Simboli e Punteggiatura)
        '''
        unicode_category = unicodedata.category(label_folder_name)
        is_special_numeric = (unicode_category.startswith('N') or unicode_category.startswith('S')
                              or unicode_category.startswith('P'))
        if label_folder_name in string.punctuation or label_folder_name in string.digits or is_special_numeric:
            label_folder_name = non_alphabetical_folder
        label_folder_name = unidecode(label_folder_name)
        if label_folder_name != non_alphabetical_folder and len(label_folder_name) > 1:
            label_folder_name = label_folder_name[0].capitalize()
    return label_folder_name


def get_labels_dirs(id_albums, labels_to_process):
    label_dirs = []
    if not labels_to_process:
        labels_to_process = get_labels_to_process(id_albums)
    if labels_to_process:
        for label_to_process in labels_to_process:
            folder_name = get_label_folder_name(label_to_process)
            if folder_name and folder_name not in label_dirs:
                label_dirs.append(folder_name)
    log(f'Cartelle da processare {label_dirs}')
    return label_dirs


def get_labels_to_process(id_albums):
    results = []
    query = 'SELECT DISTINCT strLabel FROM album WHERE idAlbum IN (%s) ORDER BY strLabel'
    # nessun album (es. path rimosso) -> nessuna label, niente fallback sull'intera libreria
    if id_albums:
        chunks = [id_albums[i:i + sqlite_params_limit] for i in range(0, len(id_albums), sqlite_params_limit)]
        with db_scan.open_local_db(db_scan.music_db) as sqlite_db:
            for chunk in chunks:
                placeholders = ','.join(['?'] * len(chunk))
                results.extend(db_scan.execute_on_db(sqlite_db, query % placeholders, chunk))
    return [result['strLabel'] for result in results if result['strLabel']]


def cleanup_textures(textures, labels_to_remove):
    textures_to_remove = []
    label_logos = build_label_images_dict(get_textures_urls(textures), True)
    for label_special_path in labels_to_remove:
        texturized_path = label_logos.get(label_special_path)
        for texture in textures:
            texture_url = texture.get('url')
            texture_id = texture.get('textureid')
            if texture_url == texturized_path:
                log(f'Rimuovo la texture {texture_id} associata a {label_special_path}')
                textures_to_remove.append(texture)
                break

    if textures_to_remove:
        id_textures = [texture.get('textureid') for texture in textures_to_remove]
        remove_textures(id_textures)


def build_label_images_dict(textures, bypass_texture_filter):
    label_logos = {}
    dirs = xbmcvfs.listdir(os.path.join(etichette_local_special))[0]
    for directory in dirs:
        dir_path = f'{etichette_local_special + directory}/'
        files = xbmcvfs.listdir(dir_path)[1]
        for file in files:
            if file.endswith(allowed_files):
                file_path = os.path.join(dir_path, file)
                result = get_kodi_image_path(file_path)
                if bypass_texture_filter or result not in textures:
                    label_logos[file_path] = result
    return label_logos


def preload_new_labels_on_texture_cache():
    textures_results = get_textures()
    textures = set(get_textures_urls(textures_results))
    label_logos = build_label_images_dict(textures, False)

    progress = xbmcgui.DialogProgressBG()
    progress.create(addon_name, "Preloading Labels Textures")
    try:
        total_label_to_process = len(label_logos.keys())
        for (step, label_logo) in enumerate(label_logos.keys(), 1):
            with xbmcvfs.File(label_logos.get(label_logo)):
                percentuale = (step / total_label_to_process) * 100

            splitted_path = label_logo.split('/')
            file_name = splitted_path[len(splitted_path) - 1]
            progress.update(percent=int(percentuale), message=file_name)
    finally:
        progress.close()


def get_kodi_image_path(file_path):
    return db_scan.to_kodi_image_url(file_path)


def get_label_paths_from_location(location):
    labels = {}
    dirs, root_files = xbmcvfs.listdir(location)
    if root_files:
        labels[location] = root_files
    # sul centrale ogni cartella è una richiesta di rete: ne leggo più di una alla volta
    with ThreadPoolExecutor(max_workers=4) as executor:
        listings = executor.map(xbmcvfs.listdir, [f'{location + directory}{os.sep}' for directory in dirs])
        for directory, (_, files) in zip(dirs, listings):
            if files:
                labels[directory] = files
    return labels


def read_central_index():
    try:
        with xbmcvfs.File(central_index_path) as index_file:
            return json.loads(index_file.read())
    except ValueError:
        log('Indice dei loghi assente o non valido, li controllo uno a uno')
        return {}


def get_central_labels(central_index, use_webdav):
    if not central_index:
        labels = get_label_paths_from_location(central_etichette_path)
        # i file nella radice, come l'indice, non sono loghi
        labels.pop(central_etichette_path, None)
        return labels
    labels = {}
    for path in central_index:
        # nomi codificati come li elenca la sorgente webdav
        directory, file = (db_scan.encode_string(path) if use_webdav else path).rsplit('/', 1)
        labels.setdefault(directory, []).append(file)
    return labels


def remove_labels(central_labels, use_webdav, local_labels, library_filenames):
    labels_removed = False
    central_logos = {unquote(file) if use_webdav else file for files in central_labels.values() for file in files
                     if file.endswith(allowed_files)}
    paths_to_remove = []
    texture_to_cleanup = []
    for folder, files in local_labels.items():
        for file in files:
            is_logo = file.endswith(allowed_files)
            if is_logo:
                # nessun logo sul centrale -> share non raggiungibile, non lo considero come una rimozione
                to_remove = (library_filenames.isdisjoint(get_label_stems(file))
                             or (central_logos and file not in central_logos))
            else:
                to_remove = (file.endswith('.xml') and file != 'index.xml'
                             and file.split('.')[0] not in library_filenames)
            if to_remove:
                paths_to_remove.append(os.path.join(etichette_local, folder, file))
                if is_logo:
                    texture_to_cleanup.append(f'{etichette_local_special}{folder}/{file}')

    log(f'Label path da rimuovere {paths_to_remove}')
    log(f'Texture da rimuovere {texture_to_cleanup}')

    # la pulizia delle texture va effettuata prima della cancellazione effettiva sennò perdo i riferimenti
    if texture_to_cleanup:
        cleanup_textures(get_textures(), texture_to_cleanup)

    progress = xbmcgui.DialogProgressBG()
    progress.create(addon_name, "Rimuovo le case discografiche")
    try:
        total_label_to_process = len(paths_to_remove)

        for (step, path_to_remove) in enumerate(paths_to_remove, 1):
            msg = f'Rimuovo {path_to_remove}'
            log(msg)
            xbmcvfs.delete(path_to_remove)
            percentuale = (step / total_label_to_process) * 100
            progress.update(percent=int(percentuale), message=msg)
            labels_removed = True
    finally:
        progress.close()
    return labels_removed


def get_label_name(file_path):
    splitted_path = file_path.split(os.sep)
    file_name = splitted_path[len(splitted_path) - 1]
    return file_name


def get_ids_to_refresh(paths, use_webdav):
    scanned_paths = []
    for path in paths:
        path = db_scan.convert_from_smb_to_davs(path) if use_webdav else path
        if path not in scanned_paths:
            scanned_paths.append(path)
    return db_scan.get_album_ids_by_paths(scanned_paths)


def get_labels():
    # dal db locale, che la replica ha già allineato al centrale. Solo gli album, come AudioLibrary.GetAlbums
    query = "SELECT DISTINCT strLabel FROM album WHERE strLabel <> '' AND strReleaseType = 'album'"
    return sorted(label for (label,) in db_scan.connect_and_execute_to_local_db(db_scan.music_db, query))


def get_labels_by_initial_letter(labels):
    return build_labels_by_initial_letter(labels)


def build_labels_by_initial_letter(labels):
    labels_by_initial_letter = {}
    for label in labels:
        if label:
            key = get_label_folder_name(label)
            labels_list = labels_by_initial_letter.get(key)
            if not labels_list:
                labels_list = []
            if label not in labels_list:
                labels_list.append(label)
            labels_by_initial_letter[key] = labels_list

    return labels_by_initial_letter


def get_labels_to_process_by_initial_letter(labels_to_process):
    return build_labels_by_initial_letter(labels_to_process)


# genero il numero di ordinamento sequenziale guardando le label presenti nel db
def get_label_order_number(label, labels_by_initial_letter, label_folder_name):
    labels = labels_by_initial_letter.get(label_folder_name)
    if label not in labels:
        labels.append(label)
    labels_sorted = sorted(labels)

    order_number_by_label_name = {}
    for (order_index, label_name) in enumerate(labels_sorted, start=1):
        order_number_by_label_name[label_name] = order_index

    return order_number_by_label_name.get(label)


def update_label_order(label_to_update, labels_by_initial_letter):
    splitted_path = label_to_update.split('\\')
    label_file_name = splitted_path[len(splitted_path) - 1]
    translated_path = xbmcvfs.translatePath(label_to_update)
    label_etree = ET.parse(translated_path)
    label_root = label_etree.getroot()
    label_value = label_root.find('rule').find('value').text
    label_folder_name = get_label_folder_name(label_value)
    order = get_label_order_number(label_value, labels_by_initial_letter, label_folder_name)
    if label_root.get('order') != str(order):
        log(f'Aggiungo ordine {order} alla label {label_value} (file {label_file_name})')
        label_root.set('order', str(order))
        label_etree.write(translated_path, encoding='UTF-8')


def set_icon(label_to_update, icon_to_set):
    splitted_path = label_to_update.split('\\')
    label_file_name = splitted_path[len(splitted_path) - 1]
    label_etree = ET.parse(label_to_update)
    label_root = label_etree.getroot()
    label_value = label_root.find('rule').find('value').text
    label_icon_tag = label_root.find('icon')
    label_icon_value = label_icon_tag.text
    if label_icon_value != icon_to_set:
        log(f'Imposto icona alla label {label_value} (file {label_file_name})')
        label_icon_tag.text = icon_to_set
        label_etree.write(label_to_update, encoding='UTF-8')


def read_aligned_icons(icons_path):
    try:
        with open(icons_path, encoding='utf-8') as icons_file:
            return json.load(icons_file)
    except (OSError, ValueError):
        # prima esecuzione o file rovinato: si ricontrollano tutti i nodi
        return {}


# allinea l'icona di ogni nodo al logo presente in locale, o a quella di default se manca.
# Apre solo i nodi appena generati e quelli la cui icona è diversa dall'ultimo allineamento: leggerli tutti è lento
def align_icons(generated_nodes):
    profile_path = xbmcvfs.translatePath(xbmcaddon.Addon().getAddonInfo('profile'))
    icons_path = os.path.join(profile_path, 'icons.json')
    aligned_icons = read_aligned_icons(icons_path)
    icons = {}
    for folder, files in get_label_paths_from_location(etichette_local).items():
        stems = {file.split('.')[0] for file in files if file.endswith('.xml')}
        exact_logos, similar_logos = {}, {}
        for logo in sorted(file for file in files if file.endswith(allowed_files)):
            logo_stem = logo.split('.')[0]
            exact_logos.setdefault(logo_stem, logo)
            # logo con cifre finali: valido solo se unico e se non appartiene a un'altra label
            if logo_stem not in stems:
                for label_stem in get_label_stems(logo):
                    similar_logos.setdefault(label_stem, []).append(logo)
        for file in files:
            if file.endswith('.xml') and file != 'index.xml':
                stem = file.split('.')[0]
                similar = similar_logos.get(stem, [])
                logo = exact_logos.get(stem) or (similar[0] if len(similar) == 1 else None)
                icon = f'{etichette_local_special}{folder}/{logo}' if logo else kodi_label_default_icon
                node = f'{folder}/{file}'
                if node in generated_nodes or aligned_icons.get(node) != icon:
                    set_icon(os.path.join(etichette_local, folder, file), icon)
                icons[node] = icon
    if icons != aligned_icons:
        xbmcvfs.mkdirs(profile_path)
        with open(icons_path, 'w', encoding='utf-8') as icons_file:
            json.dump(icons, icons_file, ensure_ascii=False)


def get_potential_filenames_from_labels_to_process(labels_to_process):
    potential_filenames = []
    if labels_to_process:
        for label in labels_to_process:
            label_filename = get_label_filename(label)
            if label_filename not in potential_filenames:
                potential_filenames.append(label_filename)
    return potential_filenames


def is_logo_changed(central_size, central_time, local_path):
    # la data locale è quella della copia: un logo cambiato dopo ha sul centrale una data più recente
    local_stat = xbmcvfs.Stat(local_path)
    return central_size != local_stat.st_size() or central_time > local_stat.st_mtime()


def copy_changed_logo(central_path, local_path):
    central_stat = xbmcvfs.Stat(central_path)
    if not is_logo_changed(central_stat.st_size(), central_stat.st_mtime(), local_path):
        return False
    # sovrascrive senza cancellare prima: se il centrale non risponde resta il logo che c'è
    return xbmcvfs.copy(central_path, local_path)


def update_labels(central_labels_dir, albums_to_check, labels_to_check, use_webdav,
                  labels_by_initial_letter, local_labels, logos_checked):
    # uso le chiavi di central labels perchè sono comuni anche con local labels
    # (sarebbero le cartelle per ordine alfabetico)
    progress = xbmcgui.DialogProgressBG()
    progress.create(addon_name, "Controllo le case discografiche da aggiornare")
    try:
        labels_to_update = {}
        special_paths = {}
        textures_to_refresh = []
        log(f'Label da controllare {labels_to_check}')
        label_dirs = get_labels_dirs(albums_to_check, labels_to_check)
        potential_filenames = get_potential_filenames_from_labels_to_process(labels_to_check)
        labels_to_process_by_initial_letter = get_labels_to_process_by_initial_letter(labels_to_check)
        sorted_central_labels_dir = []
        if label_dirs:
            sorted_central_labels_dir = sorted(label_dirs)

        for directory in sorted(labels_to_process_by_initial_letter.keys()):
            central_directory = db_scan.encode_string(directory) if use_webdav else directory
            central_files = central_labels_dir.get(central_directory, [])
            total_label_to_process = len(central_files)

            for (step, file) in enumerate(central_files, 1):
                central_file_path = f'{central_etichette_path + directory}/{file}'
                directory = unquote(directory) if use_webdav else directory
                file = unquote(file) if use_webdav else file
                local_file_path = os.path.join(etichette_local, directory, file)
                if file.endswith(allowed_files) and not get_label_stems(file).isdisjoint(potential_filenames):
                    labels_to_update[central_file_path] = local_file_path
                    special_paths[local_file_path] = f'{etichette_local_special}{directory}/{file}'
                percentuale = (step / total_label_to_process) * 100
                progress.update(percent=int(percentuale), message=f'Label da aggiornare {file}')

        for directory in sorted_central_labels_dir:
            local_files = local_labels.get(directory, [])
            total_label_to_process = len(local_files)
            for (step, file) in enumerate(local_files, 1):
                local_file_path = os.path.join(etichette_local, directory, file)
                if file != 'index.xml' and file.endswith('.xml'):
                    update_label_order(local_file_path, labels_by_initial_letter)
                    percentuale = (step / total_label_to_process) * 100
                    progress.update(percent=int(percentuale), message=f'Aggiorno {file}')

    finally:
        progress.close()

    if labels_to_update and not logos_checked:
        progress = xbmcgui.DialogProgressBG()
        progress.create(addon_name, "Updating Labels")
        try:
            total_label_to_process = len(labels_to_update)
            # non più di 4 alla volta: con 8 la share comincia a dare errori
            with ThreadPoolExecutor(max_workers=4) as executor:
                results = executor.map(copy_changed_logo, labels_to_update.keys(), labels_to_update.values())
                for (step, (local_file_path, updated)) in enumerate(zip(labels_to_update.values(), results), 1):
                    if updated:
                        log(f'Aggiornato {local_file_path}')
                        textures_to_refresh.append(special_paths[local_file_path])
                    percentuale = (step / total_label_to_process) * 100
                    progress.update(percent=int(percentuale), message=f'Controllato {get_label_name(local_file_path)}')
        finally:
            progress.close()

        if textures_to_refresh:
            textures = get_textures()
            cleanup_textures(textures, textures_to_refresh)


def force_confluence_wall_view(path):
    query_check = "SELECT * FROM VIEW vista WHERE vista.path = ?"
    with db_scan.open_local_db(db_scan.view_modes_db) as sqlite_db:
        check_res = db_scan.execute_on_db(sqlite_db, query_check, (path,))
        if not check_res:
            # inserisco il record sul db delle view mode
            insert_query = "INSERT INTO view (window, path, viewMode, sortMethod, sortOrder, sortAttributes, skin) VALUES (?,?,?,?,?,?,?)"
            insert_values = (10502, path, 66036, 1, 1, 0, 'skin.confluence.zabarchives',)
            db_scan.execute_on_db(sqlite_db, insert_query, insert_values)


def init_node(folder_to_init, default_icon, main_node_label, order):
    xbmcvfs.mkdir(folder_to_init)
    file_name = 'index.xml'
    destination_path = os.path.join(folder_to_init, file_name)
    node = ET.Element('node', order=str(order))
    label = ET.SubElement(node, 'label')
    label.text = main_node_label
    icon = ET.SubElement(node, 'icon')
    icon.text = default_icon
    index_xml = minidom.parseString(ET.tostring(node, encoding='UTF-8')).toprettyxml()
    with xbmcvfs.File(destination_path, 'w') as genre_file:
        genre_file.write(index_xml)


def init_letter_folder_node(alphabetic_folder, default_icon, order):
    file_name = 'index.xml'
    alphabetic_folder_path = xbmcvfs.translatePath(f'{etichette_local_special}{alphabetic_folder}')
    destination_path = os.path.join(alphabetic_folder_path, file_name)
    node = ET.Element('node', order=str(order))
    label = ET.SubElement(node, 'label')
    label.text = alphabetic_folder if alphabetic_folder != non_alphabetical_folder else '#0'
    icon = ET.SubElement(node, 'icon')
    icon.text = default_icon
    index_xml = minidom.parseString(ET.tostring(node, encoding='UTF-8')).toprettyxml()
    with xbmcvfs.File(destination_path, 'w') as genre_file:
        genre_file.write(index_xml)


def generate_label_node(record_label, order, destination):
    label_filename = get_label_filename(record_label)
    file_name = f'{label_filename}.xml'
    destination_path = os.path.join(destination, file_name)
    node = ET.Element('node', order=str(order), type='filter')
    label = ET.SubElement(node, 'label')
    label.text = re.sub(r'\s*\[\d+]', '', record_label)
    content_tag = ET.SubElement(node, "content")
    content_tag.text = 'albums'
    group_tag = ET.SubElement(node, 'group')
    group_tag.text = 'years'
    rule_tag = ET.SubElement(node, "rule")
    rule_tag.set('field', 'label')
    rule_tag.set('operator', 'is')
    value_tag = ET.SubElement(rule_tag, "value")
    value_tag.text = record_label
    icon_tag = ET.SubElement(node, "icon")
    icon_tag.text = kodi_label_default_icon
    node_xml = minidom.parseString(ET.tostring(node, encoding='UTF-8')).toprettyxml()
    with xbmcvfs.File(destination_path, 'w') as genre_file:
        genre_file.write(node_xml)


def force_confluence_wall_view_for_labels(label):
    xsp_rule = {
        "group": {
            "mixed": False,
            "type": "years"
        },
        "rules": {
            "and": [
                {
                    "field": "label",
                    "operator": "is",
                    "value": [
                        label
                    ]
                }
            ]
        },
        "type": "albums"
    }
    json_xsp_rule = json.dumps(xsp_rule, separators=(',', ':'), ensure_ascii=False)
    encoded_xsp = db_scan.encode_string(json_xsp_rule, safe_chars=smb_safe_chars)
    path = f'musicdb://years/?xsp={encoded_xsp}'
    force_confluence_wall_view(path)


def preload_labels_on_local_kodi():
    labels_to_transfer = {}
    use_webdav = db_params.get('sourcetype') == 'webdav'
    labels = get_labels()
    if not labels:
        # libreria locale non ancora replicata: proseguendo si cancellerebbero tutte le etichette
        log('Nessuna etichetta nella libreria locale')
        return
    central_index = read_central_index()
    central_labels = get_central_labels(central_index, use_webdav)
    library_filenames = {get_label_filename(label) for label in labels}
    labels_by_initial_letter = get_labels_by_initial_letter(labels)
    # inizializzo etichette e il suo relativo nodo
    if not xbmcvfs.exists(etichette_local):
        xbmcvfs.mkdir(etichette_local)
    local_index_node_path = os.path.join(etichette_local, 'index.xml')
    if not xbmcvfs.exists(local_index_node_path):
        init_node(etichette_local, main_node_icon, main_node_label, main_node_order)
    # letti una volta sola: controllare i file uno a uno è lento
    local_labels = get_label_paths_from_location(etichette_local)
    local_files = {os.path.join(folder, file) for folder, files in local_labels.items() for file in files}
    # anche le lettere senza loghi sul centrale devono avere la loro cartella
    sorted_central_labels = sorted(central_labels.keys() | labels_by_initial_letter.keys())

    # scarica tutte le label disponibili dal percorso centrale
    for (order, directory) in enumerate(sorted_central_labels, 2):
        local_path_node = f'{etichette_local_special}{directory}/'
        if not xbmcvfs.exists(xbmcvfs.translatePath(local_path_node)):
            xbmcvfs.mkdir(local_path_node)
            order_to_set = 1 if directory == non_alphabetical_folder else order
            init_letter_folder_node(directory, folder_node_icon, order_to_set)
        files = central_labels.get(directory)
        if files:
            for file in files:
                source_file_path = f'{central_etichette_path + directory}/{file}'
                if source_file_path not in labels_to_transfer:
                    key = os.path.join(directory, file)
                    labels_to_transfer[key] = source_file_path

    changed_logos = []
    progress = xbmcgui.DialogProgressBG()
    progress.create(addon_name, "Carico i loghi delle case discografiche")
    try:
        total_label_to_process = len(labels_to_transfer.keys())
        for (step, label) in enumerate(labels_to_transfer.keys(), 1):
            # in caso di libreria webDAV controllo che il file decodificato sia già presente
            local_label = unquote(label) if use_webdav else label
            destination_path = os.path.join(etichette_local, local_label)
            has_label = not library_filenames.isdisjoint(get_label_stems(os.path.basename(local_label)))
            if not has_label or not destination_path.endswith(allowed_files):
                continue
            index_key = local_label.replace(os.sep, '/')
            is_changed = (local_label in local_files and index_key in central_index
                          and is_logo_changed(*central_index[index_key], destination_path))
            if is_changed or local_label not in local_files:
                if xbmcvfs.copy(labels_to_transfer.get(label), destination_path):
                    log(f'Copiato da {labels_to_transfer.get(label)} a {destination_path}')
                    percentuale = (step / total_label_to_process) * 100
                    progress.update(percent=int(percentuale), message=label)
                    if is_changed:
                        changed_logos.append(f'{etichette_local_special}{index_key}')
    finally:
        progress.close()
    if changed_logos:
        cleanup_textures(get_textures(), changed_logos)

    # genero gli xml delle etichette
    labels_to_generate = []
    for label in labels:
        folder_name = get_label_folder_name(label)
        label_file_name = f'{get_label_filename(label)}.xml'
        if os.path.join(folder_name, label_file_name) not in local_files and label not in labels_to_generate:
            labels_to_generate.append(label)
    progress = xbmcgui.DialogProgressBG()
    progress.create(addon_name, "Genero le case discografiche")
    try:
        for (order, label) in enumerate(labels_to_generate, 1):
            folder_name = get_label_folder_name(label)
            destination_path = os.path.join(etichette_local, folder_name)
            generate_label_node(label, order, destination_path)
            percentuale = (order / len(labels_to_generate)) * 100
            progress.update(percent=int(percentuale), message=re.sub(r'\s*\[\d+]', '', label))
    finally:
        progress.close()

    remove_labels(central_labels, use_webdav, local_labels, library_filenames)
    align_icons({f'{get_label_folder_name(label)}/{get_label_filename(label)}.xml' for label in labels_to_generate})

    paths_from_params = db_scan.get_paths_from_params()
    if paths_from_params:
        albums_to_check = get_ids_to_refresh(paths_from_params, use_webdav)
        labels_to_check = get_labels_to_process(albums_to_check)
        local_labels = get_label_paths_from_location(etichette_local)
        for local_label_directory in local_labels:
            if local_label_directory != etichette_local:
                path_to_force = f'library://music/etichette/{local_label_directory}/'
                force_confluence_wall_view(path_to_force)
        update_labels(central_labels, albums_to_check, labels_to_check, use_webdav, labels_by_initial_letter,
                      local_labels, bool(central_index))
        if labels_to_check:
            progress.create(addon_name, "Aggiorno la visualizzazione delle label")
            try:
                total_label_to_process = len(labels_to_check)
                for (step, label) in enumerate(labels_to_check, 1):
                    force_confluence_wall_view_for_labels(label)
                    percentuale = (step / total_label_to_process) * 100
                    progress.update(percent=int(percentuale), message=label)
            finally:
                progress.close()
    preload_new_labels_on_texture_cache()


if __name__ == '__main__':
    addon_name = xbmcaddon.Addon().getAddonInfo('name')
    addon_id = xbmcaddon.Addon().getAddonInfo('id')
    log(addon_name)
    try:
        preload_labels_on_local_kodi()
    finally:
        # texture refresh attende questa notifica senza timeout: va inviata anche in caso di errore
        xbmc.executebuiltin(f'NotifyAll({addon_id}, OnLabelsPreloaded)')
