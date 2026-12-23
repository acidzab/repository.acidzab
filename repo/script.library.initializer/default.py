import db_scan
import xbmc
import xbmcaddon
import xbmcgui


class ReplicaMonitor(xbmc.Monitor):
    def __init__(self):
        super(ReplicaMonitor, self).__init__()
        self.replica_failed = False
        self.replica_finished = False
        self.refresh_finished = False

    def onNotification(self, sender, method, data):
        if sender == 'script.library.replica' and method == 'Other.OnReplicaFinished':
            self.replica_finished = True
        elif sender == 'script.library.replica' and method == 'Other.OnReplicaFailed':
            self.replica_failed = True
        elif sender == 'script.texture.refresh' and method == 'Other.OnTextureRefreshed':
            self.refresh_finished = True

    def wait_for_replica(self):
        """Attende la replica e poi copertine e voci della libreria. True se è andato tutto a buon fine"""
        while not self.abortRequested() and not self.replica_failed:
            if self.replica_finished and self.refresh_finished:
                return True
            self.waitForAbort(0.5)  # controlla ogni 500ms
        return False


def log(msg):
    xbmc.log(str(msg), xbmc.LOGDEBUG)


def init_library():
    addon_name = xbmcaddon.Addon().getAddonInfo('name')
    log(addon_name)
    # operazione da fare una tantum pre installazione (impostazione della journal mode di sqlite a WAL)
    db_scan.configure_local_dbs()
    monitor = ReplicaMonitor()
    # con init copertine e voci della libreria vengono allineate anche se la replica era già stata fatta
    xbmc.executebuiltin('RunAddon(script.library.replica,init)', True)
    if monitor.wait_for_replica():
        xbmc.log('Inizializzazione completata', xbmc.LOGINFO)
        xbmcgui.Dialog().ok(addon_name, 'Inizializzazione libreria completata con successo. Installare Library Sync dal AcidZab Repository per completare l\'installazione')
    elif not monitor.abortRequested():
        xbmcgui.Dialog().ok(addon_name, 'Inizializzazione libreria non riuscita: il motivo è nel log di Kodi alla voce Library Replica. Risolvere e riavviare Library Installer')


if __name__ == "__main__":
    init_library()
