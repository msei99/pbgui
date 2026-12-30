# VPS Manager

PBGui-Updates und Versionswechsel stoppen bei geänderten, vorgemerkten oder neuen, nicht ignorierten Dateien. Prüfe `git status` und sichere deine Änderungen. Normale Updates erfordern einen Fast-Forward. Das Setup lässt bestehende Checkouts unverändert.

Aktualisiere zuerst den steuernden Master. Falls alte Cluster-Sync-Dateien bereits dessen Update blockieren, verwende den neuesten Webinstaller. Wähle danach auf jedem VPS **Update PBGui**. Der aktualisierte Installer und der Master erkennen die beiden alten Dateien im PBGui-Hauptverzeichnis schon vor dem Download. Manuelle Git-Ausnahmen sind dafür nicht nötig. PBCluster prüft nach der Synchronisierung, ob eine identische Kopie vorliegt.

Updates und Versionswechsel lassen erkannte Streamlit-Dateien im PBGui-Hauptverzeichnis unverändert liegen. Dazu gehören originale `start_streamlit.sh`-Skripte des alten Installers sowie `nohup.out` und `streamlit.log`, wenn sie mit der Streamlit-Startmeldung beginnen. Eigene Skripte, andere Logs, nicht versionierte Backup-Ordner und Testdateien müssen weiterhin geprüft werden.

Die Übersicht passt Spalten zunächst an den Inhalt an. Scrolle innerhalb der Tabelle horizontal bis zu PB9 GitHub und Reset view. Zeige mit der Maus auf einen gekürzten Custom-Commit, um den vollständigen Hash zu sehen. Ein Doppelklick auf den rechten Spaltenrand passt die Breite erneut an und speichert sie im Browser. Pos1 am markierten Trenner stellt die Standardbreite wieder her.

Bei HTTP 404 beim Herunterladen eines Ubuntu-Sicherheitspakets während des Upgrades versucht PBGui es einmal über archive.ubuntu.com mit temporären Paketlisten. Die Signaturprüfung bleibt aktiv und die Systemquellen bleiben unverändert. Die abschließende Ansible-Zusammenfassung zeigt, ob der zweite Versuch erfolgreich war.

## Passivbot-v9.0.0-Releaseziele

**Install/Update PB8** verwendet regulär den letzten v8.2.1-Releasecommit,
nicht den heutigen `master`-Branch. PB9 verwendet seinen separat geprüften
Release-Pin. Versionskarten und Updateknöpfe vergleichen auch offline mit
diesen Pins; ein passender abgetrennter Checkout erscheint als **pinned**.
Eine eigene Versionsauswahl bleibt ausdrücklich möglich. Normale PB8-Updates
kehren zum freigegebenen Release zurück; PB9 behält die Auswahl des Hosts.


### PB9 Versions

Öffne **System → VPS Manager → Local Master oder einen VPS → PB9 Versions**.
Zur Wahl stehen **Recommended**, ein offizieller `v9`-Release-Tag,
**Latest master** oder ein vollständiger Commit mit 40 Zeichen aus dem offiziellen
Passivbot-Repository. Die Ansicht löst die Auswahl automatisch auf und zeigt den
exakten Commit, bevor **Install selected PB9 version** verfügbar wird. Ändert sich
die Upstream-Referenz, ist eine erneute Prüfung erforderlich. Öffnen, Auswählen und
Auflösen allein starten keine Installation.

Die Auswahl wird **erst nach erfolgreicher, verifizierter Installation auf diesem
Host** gespeichert. Normale PB9-Updates, Sammelupdates und PBGui-Updates behalten sie.
Tags und Commits bleiben fest; Latest master folgt beim ausdrücklich gestarteten
Update dem aktuellen offiziellen Master. Für die Rückkehr zum geprüften Quellstand
Recommended wählen und installieren. Auch Rollbacks prüfen Live-Configs und passende
Binär-Wheels. Inkompatible aktivierte/laufende Configs müssen vorher geprüft werden.

Für neue Vast-Jobs müssen der lokale PB9-Commit und das Schema mit dem Worker
übereinstimmen. Installiere **Recommended** (`6cbb0431`), damit lokal und auf
dem Worker dieselben Bybit-Daten zum Coin-Alter gelten. Bestehende Mieten
behalten ihr bisheriges Image. Formular, Host und genaue Ansicht bleiben nach Browser-Neuladen erhalten;
Live-Updates überschreiben keine Eingaben. Offizielle Tags werden nur bei Verwendung
dieser Ansicht geladen. Andere Hosts bleiben unverändert.
Für die Anzeige gespeicherter Ziele auf entfernten Hosts muss deren PBGui-Monitor
aktualisiert sein. Der Installer liest und beachtet die Auswahl des Hosts direkt.

Vor einem PB9-Austausch prüft der Updater aktivierte oder noch laufende
verwaltete Live-Konfigurationen mit Ziel-Wheel, passender Rust-Erweiterung und
Quellstand in einer privaten Umgebung. Deaktivierte Instanzen ohne lokalen
Prozess bleiben unverändert erhalten und blockieren das Runtime-Update auch
bei altem Configformat nicht. Das Task-Log nennt diese Instanzen. Sie bleiben
deaktiviert und benötigen vor dem Aktivieren eine geprüfte kompatible Config.
Eine aktivierte oder noch laufende inkompatible Config blockiert vor
Laufzeitsperre oder Bot-Stopp; die Meldung nennt sie und erklärt den nächsten
Schritt. Nur für ein PB9-Update muss keine Instanz entfernt werden.
Normale PB9-Policyänderungen sind während des Updates gesperrt; Cluster-Änderungen
bleiben ausstehend und werden danach automatisch abgeglichen. Die Schutzmodi
**panic**, **graceful_stop** und **tp_only** bleiben verfügbar. Reine PB8-Updates
sperren keine PB9-Änderungen. Langes Staging hält keine Live-Konfigurationssperre.
Unveränderte, gültige Laufzeiten werden weiterhin nicht ersetzt oder
neu gestartet.

Beim neuen VPS-Setup ist PB9 allein oder zusammen mit PB7/PB8 auswählbar.
Jede Generation hat eigene Quellen und eine eigene Umgebung; alle verwenden
den gemeinsamen PBRun-Dienst. Bestehende Master behalten die separate
Wartungsaktion **Install PB9 / Update PB9**.

PB7-, PB8- und PB9-Updates vergleichen die geprueften Wheel-Inhalte mit den installierten Python- und Rust-Dateien. Ein unveraenderter, gueltiger Stand wird als unveraendert gemeldet; Abhaengigkeiten werden nicht erneut installiert und Bots/PBRun nicht neu gestartet. Ein fehlender Installationsnachweis oder gestoppter PBRun allein erzwingt keinen Wheel-Austausch. Fehlende optionale Abhaengigkeiten koennen ohne erneute Installation identischer Bot-Wheels ergaenzt werden. Geaenderte oder fehlende Wheel-Dateien werden weiterhin installiert und validiert. Fuer die Pruefung kann ein gecachtes Bundle vorbereitet oder uebertragen werden, bevor der unveraenderte Stand gemeldet wird.

Die Warnung Wheel update prüft Quellcommit und Rust-Datei gegen den Installationsnachweis; sie bedeutet nicht, dass eine neue Passivbot-Version erschienen ist. Alte Rust-Dateien direkt unter site-packages und im Paketordner werden gemeinsam akzeptiert, wenn jede Kopie zum Nachweis passt. Zum Entfernen der Anzeige werden keine Dateien gelöscht.

Der PB9-Updateknopf verwendet denselben Quell- und Wheel-Status wie seine Versionskarte: Orange bedeutet, dass ein Update oder eine Laufzeitreparatur nötig ist. Grün erscheint nur bei betriebsbereiter Laufzeit und verifiziert aktuellem Quellstand. Der Vergleich mit dem geprüften Release ist auch offline verfügbar. Entwicklungsstände können dieselbe Versionsnummer `v9.0.0.dev0` tragen; maßgeblich sind die angezeigten Commits. Die Farben aktualisieren sich auf lokalen Mastern und entfernten Hosts automatisch.

Solange die lokalen Master-Details laden, zeigt die Seitenleiste **Loading local status...** statt Installations-/Updateaktionen oder Cache-Warnungen. Die Navigation bleibt verfügbar. Aufgaben und der tatsächliche Cache-Status erscheinen automatisch beim Eintreffen der Details, auch nach dem Neuladen der aktuellen Ansicht.

Installierte systemd-Dienste gelten auch dann als migriert, wenn sie gestoppt sind oder ihr Autostart deaktiviert ist. Diese Zustände werden über die vorhandenen Start/Stop- und Enable/Disable-Aktionen unter Services verwaltet und erfordern keine erneute Migration. Fehlende erforderliche Units oder verbliebene alte Startdateien erfordern weiterhin eine Migration.

Update Linux und andere VPS-Befehle speichern benötigte Einstellungen vorher nur lokal. Dabei werden weder Firewall noch Swap automatisch geändert. Apply VPS Config darf nur über die ausdrückliche Aktion zum Anwenden/Speichern der VPS-Konfiguration starten.


**Guide** öffnet die Hilfe über VPS Manager, ohne die aktuelle Ansicht oder ungespeicherte Eingaben zu ändern. Schlägt das Laden der Themen oder Inhalte fehl, ersetzt eine sichtbare Fehlermeldung den Ladezustand; Details stehen in der Browserkonsole. Nach Behebung der Verbindung ein Thema erneut auswählen oder Guide schließen und wieder öffnen.

Unter **System → VPS Manager → Settings → VPS Logging** speichert **Save Log Settings** lokal in PBGui. Bis zur Antwort ist der Button deaktiviert und zeigt **Saving...**, auch nach einem Ansichtswechsel und der Rückkehr. Nicht gespeicherte Größenänderungen bleiben bei Live-Updates und während des Speicherns erhalten; nach dem Versand geänderte Werte erfordern einen weiteren Speichervorgang. Fehler, Verbindungsabbrüche und ein Antworttimeout nach 30 Sekunden geben den Button ohne automatische Wiederholung frei. Bei Timeout oder Verbindungsabbruch bleibt das Speicherergebnis unbekannt; das Backend kann die Speicherung noch abschließen. Diese Aktion überträgt keine Einstellungen auf VPS-Hosts.

Ein geöffneter VPS-Manager-Eingabedialog bleibt bei eintreffenden Speichermeldungen erhalten; die Meldung erscheint darüber, ohne die Eingabe zu ersetzen oder den Fokus zu verschieben. Ohne offenen Dialog zeigen Speicherfehler weiterhin das normale Fehlerfenster.

Wenn die Verbindung waehrend **Read VPS settings** abbricht, meldet die Fortschrittsanzeige die Unterbrechung. Nach dem erneuten Verbinden kann das Lesen wiederholt werden; es wird nicht automatisch erneut gestartet.

Die **VPS Manager** Seite erlaubt das Hinzufügen, Konfigurieren und Warten von Remote-VPS-Servern, auf denen Passivbot-Instanzen laufen.
Jeder VPS wird über Ansible-Playbooks verwaltet, die vom Master (lokal) ausgeführt werden.

Der Standard-Menüeintrag **System -> VPS Manager** öffnet die eigenständige **FastAPI**-Seite.

---

Die Karte **Updates** im Host-Detail zaehlt aktuell installierbare Updates. Von apt zurueckgestellte Pakete stehen separat in der Statuszeile und bleiben in den Details einsehbar. Ausschliesslich zurueckgestellte Pakete faerben die Karte nicht rot und markieren **Update Linux** nicht als ausstehend; geplante Neuinstallationen und Entfernungen loesen weiterhin die Warnung aus. Veraltete oder nicht verfuegbare Paketdaten behalten ihren Warnhinweis.

## Übersichtstabelle

Die Hauptansicht zeigt eine Tabelle mit allen Servern (Master + VPS) und ihrem aktuellen Status.

| Spalte | Beschreibung |
|--------|-------------|
| **Name** | Server-Hostname (Master wird als lokal angezeigt) |
| **Role** | 🧠 Master / 💻 VPS |
| **Online** | ✅ erreichbar / ❌ offline |
| **Bots** | Anzahl eindeutig laufender Bots, die aktuell für diesen VPS per Telemetrie gemeldet werden |
| **Started** | Letzter Boot-Zeitpunkt |
| **Updates** | Security-Updates in Rot / normale Updates ohne Security-Einstufung in Blau, z. B. **3 / 2**. Ein Klick öffnet die Paketdetails. **0 / 0** bedeutet keine aktuell installierbaren Updates; **? / ?** kennzeichnet eine unvollständige Einordnung (die Gesamtzahl bleibt sichtbar), **N/A** eine fehlende nutzbare Anzahl. Wenn APT Pakete zurückstellt, bleiben die bekannten Security-/Normal-Zahlen sichtbar; sind alle Updates zurückgestellt, steht dort **0 / 0**. Der Mouseover der Zahlen nennt die Anzahl der noch nicht klassifizierten zurückgestellten Updates. |
| **PBGui / PBGui Branch / PBGui GitHub** | Installierte Version, Branch und ob sie mit dem GitHub-Origin übereinstimmt |
| **PB7 / PB7 Branch / PB7 GitHub** | PB7-Version, Branch und ob sie mit dem GitHub-Origin übereinstimmt. Ist PB7 nicht installiert, zeigen alle drei Spalten **-** ohne Warnsymbol. |
| **PB8 / PB8 Branch / PB8 GitHub** | PB8-Version, Branch und ob sie mit der aktuellen Upstream-PB8-Revision uebereinstimmt |
| **PB9 / PB9 Branch / PB9 GitHub** | PB9-Version, Python-Version, Branch/Commit und Vergleich mit dem gewählten PB9-Ziel des Hosts (Recommended nutzt den geprüften Release-Pin). Verwendet dieselben Wheel-/Laufzeitwarnungen wie PB8. Fehlt die PB9-Installation, erscheint **-**; eine gesperrte Installation behält ihren Warnhinweis. |

Die neuen PB9-Spalten erscheinen automatisch auch in bereits gespeicherten Tabellenansichten. Bisher ausgeblendete Spalten, Sortierung und Auswahl bleiben erhalten. Laufende PB9-Bots zählen zur Bot-Anzahl des VPS. Der GitHub-Vergleich nutzt den Hintergrund-Cache des Monitors; das Öffnen der Tabelle ruft keine Git-Daten ab.

Klicke in **Overview** auf die Update-Zahlen oder in der Hostansicht auf die Karte **Updates**. Prüfe im Dialog **Linux Updates** die Pakete und die Option **Reboot after Linux update**. Mit **Update Linux** aktualisierst du nur den Host im Dialogtitel, auch wenn in der Übersicht weitere Hosts ausgewählt sind. Die Neustartoption übernimmt die Einstellung aus der Seitenleiste. Änderungen im Dialog gelten nur für diesen Lauf. Gib bei Bedarf das angeforderte Passwort ein.

Wenn APT alle Updates zurückgestellt hat und keine weiteren Paketänderungen plant, bleibt **Update Linux** deaktiviert. Normale Updates umfassen auch Kernel-Upgrades ohne Sicherheitseinstufung. Neuinstallationen und Entfernungen stehen separat in der Liste. Ein Hinweis kennzeichnet veraltete Paketdaten. Mit **×**, **Close** oder **Escape** verlässt du den Dialog, ohne ein Update zu starten.

Interaktionen in der Übersicht:

- Klick auf einen Spaltenkopf sortiert nach dieser Spalte; ein zweiter Klick dreht die Sortierrichtung um.
- Jeder Spaltenkopf enthält einen **Hide column**-Button (✕), solange mehr als eine Spalte sichtbar ist. Sein zentriertes Klickziel ist mindestens 24 × 24 px groß; ein Klick blendet nur diese Spalte aus, ohne die Sortierung zu ändern. Der Button lässt sich auch mit Tab fokussieren und mit Enter oder der Leertaste aktivieren.
- Der **Reset view**-Button (↺) ganz rechts im Tabellenkopf hat dieselbe Mindestzielgröße und stellt die Standardspalten und die Standard-Sortierung wieder her.
- Spaltensichtbarkeit und Sortierung werden lokal im Browser gespeichert.
- Durch Klicken und Ziehen über VPS-Zeilen lassen sich mehrere Deploy-Ziele direkt in der Übersicht markieren.

Linke Sidebar:

| Schaltfläche | Aktion |
|--------|--------|
| **Add VPS** | Formular zum Hinzufügen / Initialisieren öffnen |
| **Overview / Settings / History** | Zwischen Live-Übersicht, gemeinsamen Deploy-Einstellungen und letzter Deploy-Historie wechseln |
| **Import by Hostname** | Den manuellen Hostname-Import aus dem Sidebar-Bereich **Import Host** öffnen; der Hostname muss bereits lokal über `/etc/hosts` auflösbar sein |
| **Import Cluster Nodes** | Sichere SSH-Metadaten aus Cluster-Sync-Nodes als lokale VPS-Manager-Hosts vorab anzeigen und importieren; Secrets werden nicht importiert |
| **Check Linux Updates** | Den Paketstatus auf den ausgewaehlten VPS-Zeilen parallel neu pruefen und jedes erfolgreiche Ergebnis sofort veroeffentlichen |

Die Übersicht nutzt jetzt die normale gemeinsame PBGui-FastAPI-Shell. Beim Wechsel zu **Master** oder zu einem konkreten **VPS** wird die linke Sidebar zu einer kontextabhängigen Aktionsliste umgeschaltet. Der Hauptbereich der Übersicht bleibt dabei auf die Tabelle fokussiert, während der Host-Import als manuelle Hostname-Aktion oder nach einem Cluster-Sync-Join als **Import Cluster Nodes** in der Sidebar verfügbar bleibt.

Die Detailkoepfe fuer Master und VPS wiederholen die Versionskarten fuer PBGui, PB7 und PB8 samt Branch/Commit und Update-Status. Installierte Host-Daten stammen aus demselben Monitor-Agent-Snapshot wie die Overview-Zeile. Upstream-Branch-Heads kommen aus dem persistenten VPSMonitor-Release-Cache, sodass das Rendern der Seite keine Git- oder Netzwerk-Probes ausfuehrt.

Wenn eine PB8-Installation oder ein Update vor der Validierung endet, bleibt der Checkout im VPS Manager sichtbar, wird aber als nicht verfuegbar markiert. Die Overview-Zelle zeigt eine rote Warnung, die Detailansicht meldet **PB8 Update Required** mit dem gespeicherten Grund, und die dedizierte Aktion **Update PB8** bleibt hervorgehoben, bis ein erfolgreiches Update den Runtime-Invalid-Marker entfernt.

Die normale Aktion **Update PB8** setzt PB8 absichtlich auf einen Detached Checkout des geprüften v8.2.1-Releasecommits zurueck. Wenn dieser Detached Commit exakt der verifizierten Upstream-Revision entspricht, zeigt VPS Manager `pinned` statt des technischen Git-Zustands `unknown` an. **PB8 Versions** kann einen gewaehlten Branch aus dem offiziellen Repository oder einem auf dem steuernden Master konfigurierten Fork installieren.

Vor PB8-Updates erscheint einmalig ein Migrationshinweis, auch bei kombinierten PBGui/PB8-Aktionen und Sammelupdates mit PB8-Hosts. Nach dem Update die betroffenen PB8-Run-Configs öffnen, die markierten Migrationsänderungen prüfen und **Save** drücken, um die neue Config-Version zu erzeugen und zu senden. Alte HSL-Configs können beim Neustart scheitern, bis der aktualisierte Host die migrierte Config erhält. Die v8.6-HSL-Migration entfernt gelbe/orange Stufen; Configs mit aktivem HSL erneut backtesten. Optional zuerst eine VPS ohne PB8-Bots aktualisieren, Bots dorthin verschieben und ihre migrierten Configs speichern, dann die freigewordene VPS aktualisieren und den Ablauf wiederholen. Der Hinweis fügt keinen weiteren Migrationsassistenten hinzu und ändert die Config-Versionierung nicht.

**Import Cluster Nodes** liest den lokal materialisierten `cluster_nodes`-State und importiert nicht-lokale Nodes mit SSH-Metadaten, unabhängig vom Cluster-Sync-Modus. Deaktivierte Cluster-Sync-Nodes können trotzdem in den VPS Manager importiert werden; disabled bedeutet nur, dass PBCluster nicht über diesen Node replizieren soll. Importiert werden nur sichere lokale VPS-Manager-Metadaten wie Hostname, SSH-Host, SSH-User, SSH-Port und Remote PBGui Dir; Passwörter und Private Keys werden nicht importiert. CMC-Secrets sind keine VPS-Manager-Felder: Cluster Sync materialisiert versiegelte Pool-Generationen getrennt. Wenn lokale `/etc/hosts`-Einträge fehlen oder auf eine andere IP zeigen, zeigt die Import-Vorschau die nötigen Host-Eintragsänderungen und fragt beim Anwenden nach dem lokalen sudo-Passwort, bevor sie geschrieben werden. Das Modal fragt das VPS-User-Passwort pro importiertem Host ab; Zeilen ohne Passwort werden übersprungen, während eingegebene Passwörter einmalig genutzt werden, um Remote-Settings zu lesen, den Monitoring-SSH-Key zu installieren und das Passwort nur in der aktuellen Browser/API-Session für spätere SSH-Aktionen zu halten. Beim Neuladen der Vorschau bleiben diese ungespeicherten Passwortentwuerfe erhalten; nach einem fehlgeschlagenen Importstart kehrt das Modal zur Vorschau zurueck, damit der Request korrigiert und wiederholt werden kann.

Die Seite haelt eine Live-WebSocket-Verbindung fuer Uebersicht, Fortschritt und Branch-Status offen. Der persistente VPSMonitor-Dienst prueft die Upstream-Branch-Heads fuer PBGui, PB7 und PB8 alle 60 Sekunden im Hintergrund, behaelt den letzten gueltigen Stand ueber API-Neustarts hinweg und kennzeichnet ihn bei einem temporaeren Git-Fehler als stale. Die Update-Farben fuer Master und VPS aktualisieren sich deshalb automatisch, auch bei geschlossener Seite. PB7s verifizierter gepinnter Commit gilt weiterhin als aktuell, auch wenn Upstream `master` weiterlaeuft. Vollstaendige Branch-Historien und Custom-Remote-/Fork-Commits werden nur bei einer entsprechenden Branch-Management-Anfrage geladen. Die Browser-Authentifizierung verwendet ausschliesslich das Cookie; PBGui rendert den Session-Token weder in diese Seite noch sendet es einen Browser-Bearer-Header.

Der PBGui-Hintergrund-Check liest immer das offizielle Repository, unabhaengig vom gewaehlten `origin` des steuernden Masters. Ein Host mit einer anderen PBGui-Quelle zeigt **custom source** statt eines irrefuehrenden offiziellen Update-Status. Der Monitor-Agent uebermittelt nur diese Einstufung, niemals die Remote-URL oder Zugangsdaten. Hosts mit aelteren Agent-Metadaten nutzen bis zu ihrem PBGui-Update noch den bisherigen Vergleich.

Die lokale Master-Zeile zeigt immer die vom aktuell laufenden API-Prozess importierte PBGui-Version. Ein stale Monitor-Agent-Cache kann weiterhin letzte bekannte Package- oder PB7/PB8-Details liefern, aber die lokale PBGui-Version nicht mehr durch einen veralteten Wert ersetzen. Update-Button-Farben bleiben Commit-basiert und benoetigen einen verifizierten gecachten Upstream-Head; stale Cache-Text allein behauptet niemals, dass ein Update verfuegbar ist.

Nach einem manuellen PBGui-Codeupdate kann ein noch laufender aelterer VPSMonitor den Release-Cache zunaechst nicht bereitstellen. Die Versionskarten bleiben orange, statt ein Update zu behaupten, und die Runtime-Updatebuttons bleiben neutral, bis ein verifizierter Upstream-Vergleich vorliegt. Der gemeinsame **Restart**-Hinweis in der oberen Navigation erkennt diesen Capability-Unterschied und laedt VPSMonitor vor dem API-Neustart neu.

Die Live-Updates schließen die **VPS**-Auswahl in der Sidebar beim Umschalten zwischen Hosts nicht mehr.

Live-Aktualisierungen erneuern jetzt nur noch die tatsächlich geänderten Statusbereiche. Beim Tippen in Add-/Edit-Formularen bleibt der Cursor daher im Feld, und geöffnete Passwort-Augen bleiben offen, während neue Monitor- oder Fortschrittsdaten eintreffen.

---

Schlägt das Laden der VPS-Details fehl, meldet PBGui **Failed to load VPS details. Please try again.** und protokolliert eine kontrollierte Meldung in der Browserkonsole. Wiederholte Fehler für den aktuellen Host zeigen eine Benachrichtigung, bis eine gültige Detailanfrage erfolgreich ist oder der Hostkontext wechselt. Ein offener Eingabedialog samt Werten, Buttons, ausstehendem Callback und Fokus bleibt erhalten; die Meldung erscheint darüber. Zuletzt geladene Daten, Auswahl und ungespeicherte Eingaben bleiben verfügbar; die bestehenden automatischen Aktualisierungen laufen weiter. Abgebrochene oder überholte Anfragen bleiben still. Antwortet der aktuelle Host mit HTTP 404, erklärt PBGui seine Nichtverfügbarkeit und kehrt zu **Overview** zurück; Browser-Neuladen stellt danach die Übersicht wieder her.

Der Status aktualisiert sich beim Eintritt, bei der Rückkehr zu einem Host und nach Wiederverbindung automatisch. Manuelle Refresh- oder Reload-Steuerelemente entfallen. **+50** und **All** für die Branch-Historie bleiben verfügbar. Browser-Neuladen stellt die in der URL hinterlegte VPS-Übersicht, Einstellungs- oder Branchansicht wieder her, einschließlich Overview nach einer Antwort für einen nicht verfügbaren Host.

## Master-Verwaltung

Schlägt das Laden der Master-Details fehl, meldet PBGui **Failed to load master details. Please try again.** und protokolliert den Fehler in der Browserkonsole. Wiederholte Fehler im selben Kontext zeigen nur eine Benachrichtigung, bis eine aktuelle Detailanfrage erfolgreich ist oder du Master verlässt und zurückkehrst. Ein offener Dialog samt Passworteingabe und ausstehender Aktion bleibt erhalten; die Meldung erscheint darüber, ohne den Fokus zu übernehmen. Fehlgeschlagene Anfragen erhalten Auswahl, Eingaben und zuletzt geladene Daten; die bestehenden automatischen Aktualisierungen laufen weiter.

Über **Master** in der linken Steuerleiste wird die Verwaltung des lokalen Servers geöffnet.

Sidebar-Aktionen:

| Schaltfläche | Aktion |
|--------|--------|
| **Overview** | Zur Hauptübersicht des VPS Managers zurückkehren |
| **Back to Master Overview** | Von Branch-/Log-Unteransichten zurück zur normalen Master-Detailansicht |
| **Task Logs** | Den dedizierten Shared-Log-Viewer für gespeicherte Master-Playbook-Logs öffnen |
| **Host Logs** | Den dedizierten Shared-Log-Viewer für lokale Service-Logs und dateibasierte Ziele öffnen |
| **PBGui Versions** | Die PBGui-Versionsauswahl öffnen |
| **PB7 Branch** | Die PB7-Branch-Verwaltung öffnen |
| **PB8 Versions** | Einen offiziellen oder konfigurierten Fork-Branch waehlen und PB8 installieren |
| **Update PBGui and PB7 / Update PBGui and PB8** | PBGui zusammen mit der gewählten Runtime aktualisieren; kombinierte PB7+PB8-Hosts bieten beide Aktionen an |
| **Update PBGui** | Nur PBGui aktualisieren |
| **Install PB7 / Update PB7** | Eine fehlende PB7-Runtime installieren oder den vorhandenen PB7-Checkout und dessen Virtualenv aktualisieren |
| **Install PB8 / Update PB8** | PB8 vom finalen v8.2.1-Release-Pin installieren oder den getrennten PB8-Checkout und dessen Virtualenv aktualisieren |
| **Update Linux** | Linux-Paketupdates ausführen (optionale Reboot-Checkbox) |
| **Reboot Master** | Den lokalen Server neu starten |
| **Install or Update rustup** | Rust-Toolchain installieren oder aktualisieren |

Beim PBGui-Update des Masters öffnet sich nur das aktuelle Protokoll. Nach einem API-Neustart verbindet sich die Seite automatisch wieder. Ein Neuladen öffnet das Protokoll, ohne das Update erneut zu starten. Ältere Läufe findest du unter **Task Logs**.

Der **Master**-Inhaltsbereich enthält zusätzlich:
- ein Live-Statusraster für CoinData / letzten Command
- **PBGui Versions** zum Suchen, Auswählen und Installieren von Branches aus konfigurierten Master-Remotes
- **PB7 Branch Management** mit optionaler Custom-Remote- / Fork-URL
- **PB8 Versions** zur Auswahl eines Branches aus dem offiziellen Repository oder einem auf dem steuernden Master konfigurierten Fork und dessen Installation
- einen **Monitor**-Bereich mit Server-Metriken plus runtime-gekennzeichneter PB7-/PB8-Aktivitaet aus laufenden Prozessen und Cluster-Sync-Zielzustand
- einen **Progress**-Bereich mit getrennten Status-Buckets; sobald eine Sidebar-Aktion einen Master-Ansible-Task startet, schaltet die Hauptfläche auf den gemeinsamen **Command Log Viewer** um, und **Home** bringt zurück zur normalen Master-Ansicht

Die Bot-Tabellen unter **Monitor** und **Remote Monitor** zeigen neben jedem Bot-Namen ein **PB7**- oder **PB8**-Badge, auch nach Live-Aktualisierungen. Damit bleibt die Runtime auch bei gleichnamigen PB7- und PB8-Bots erkennbar.

Die PB7-Branch-Verwaltung zeigt Source und Target und aktiviert **Switch Local Branch**, wenn sie abweichen. Der Remote-Branch darf auf **Use local branch target** bleiben; PBGui holt dann denselben Branch-Namen vom ausgewaehlten Remote. **PB8 Versions** laedt die verfuegbaren Branches automatisch in eine durchsuchbare Tabelle, sortiert nach dem Commit-Zeitpunkt des Branch-Heads (neueste zuerst). Waehle bei mehreren Quellen ein Repository, suche und markiere eine Zeile und klicke **Install PB8**. Das funktioniert auch, wenn PB8 noch nicht installiert ist.

Für einen älteren PB8-Stand von `master` oder einem anderen Branch wähle den Branch und danach unter **Commit** einen Eintrag oder füge die vollständige 40-stellige SHA ein. **Load older commits** lädt jeweils 50 weitere Einträge. Die Auswahl bleibt nach einem Browser-Reload erhalten. Das Ziel prüft vor dem Checkout, ob der Commit zum Branch gehört; der steuernde Master baut das Wheel für genau diesen Commit.

Im Cluster-Modus synchronisieren **Update PBGui** und PBGui-Branch-Wechsel die lokale PBCluster-systemd-User-Unit und starten PBCluster neu. PBCluster ist außerdem in lokaler Service-Überwachung und Service-Control sichtbar. Ein manueller `git pull` startet PBCluster nicht neu; nutze danach `systemctl --user restart pbgui-pbcluster.service`.

PB8 verwendet `<install_dir>/pb8` und `<install_dir>/venv_pb8`, validiert PB8-CLI, Rust-Erweiterung, V8-Config-Schema und Source-Fingerprint und speichert danach `pb8dir` und `pb8venv` in `pbgui.ini`. Lokale und entfernte Master erhalten das vollstaendige PB8-Profil fuer Backtest und Optimize. Verwaltete VPS-Runner erhalten nur das minimale Live-Profil, verwenden pip ohne Download-Cache und aktivieren den gemeinsamen PBRun-Controller fuer PB8-Live-Supervision. Ein vorhandener verwalteter PB8-Live-Bot wird genau einmal nach erfolgreicher vollstaendiger Update-Validierung neu gestartet, damit er die neue PB8-Version laedt; ein fehlgeschlagenes Update loest diesen Restart nicht aus. Eine erste Remote-PB8-Installation verlangt mindestens 3 GiB freien Speicher. Eine bereits validierte PB8-Runtime bleibt auch unterhalb dieser Erstinstallationsreserve aktualisierbar. Das Playbook protokolliert vor und nach beiden Operationen freien Speicher sowie die Groessen von Checkout und Venv. Die RAM-Groesse ist keine Installationssperre.

Eine erste Remote-PB7-Installation verlangt vor dem Git-Checkout mindestens 512 MiB freien Speicher. Das Playbook prueft zusaetzlich den Platz fuer entpackte Wheels und Abhaengigkeiten, bevor Bots gestoppt werden. Der steuernde Master baut und kopiert die PB7-Wheels; auf der VPS laufen weder rustup noch ein Rust-Build. Bestehende Installationen bleiben unterhalb der Erstinstallationsreserve aktualisierbar, wenn die Binaer-Kapazitaetspruefung besteht. Die PB7/PB8-Versionsspalte zeigt **Wheel update**, bis Checkout und installierte Rust-Binaerdatei zu einem geprueften Wheel-Nachweis passen. Sobald beide installierten Runtimes per Wheel verifiziert sind, entfernt das VPS-Update ihre Rust-Buildverzeichnisse, unbenoetigte Rust/Cargo-Toolchain und Caches des Accounts sowie das alte Ubuntu-Paket `rustup`. Eine fremde Toolchain oder ein fremdes Cargo-Programm verhindert die gemeinsame Bereinigung; Master behalten ihre Build-Werkzeuge.

Bulk-Updates in der Overview richten sich danach, was auf jedem ausgewählten Host installiert ist. **Update Passivbot (PB7/PB8/PB9)** und **Update PBGui + Passivbot (PB7/PB8/PB9)** aktualisieren die installierten Generationen in der Reihenfolge PB7, PB8, PB9 über die bestehenden abgesicherten Playbooks. PB9 wird nur einbezogen, wenn aktuelle Telemetrie seine Installation bestätigt. Die Sammelaktion installiert weder PB9 auf anderen Hosts noch PB7/PB8 auf einem reinen PB9-Host nach. Gemischte Auswahlen behalten einen gemeinsamen parallelen oder sequenziellen Rollout, auch für entfernte Master. Kombinierte Updates aktualisieren zuerst PBGui; dessen API-Neustart bleibt bis zum Ende des vollständigen Runners zurückgestellt. Rollout-Aktion, Modus, Debug- und Reboot-Auswahl werden sofort gespeichert und nach einem Seiten-Reload wiederhergestellt.

Der Fortschritt berücksichtigt importierte Runtime-Playbooks und deren Wheel-Tasks. Er folgt den Task-Positionen, nicht der verstrichenen Zeit: Ein langer Download oder Build kann bis zum nächsten Task beim gleichen Prozentwert bleiben. Früh ausgeführte Handler springen nicht ans Ende des Plans; der Abschluss wird erst durch das endgültige Ergebnis des Laufs bestätigt.
Kombinierte lokale Master-PBGui-/Runtime-Updates verschieben den API-Neustart, bis alle importierten Runtime-Updates und Validierungsschritte abgeschlossen sind. Das Command Log bleibt waehrenddessen offen und erhaelt seinen Endstatus, bevor die API neu startet.
Erfolgreiche Master-PBGui-Updates starten auch einen aktiven PBRun-Controller neu, damit er die neue Code-Serial automatisch uebernimmt; bewusst gestoppte PBRun-Dienste bleiben gestoppt.
Wenn PB8 nicht installiert ist, wird **Install PB8** als gefüllte blaue Aktion hervorgehoben und bleibt dadurch klar von routinemäßigen Update-Schaltflächen unterscheidbar.

---

In der Bot-Tabelle des Bereichs **Monitor** steht **HL Limit** direkt vor **CPU** für jeden zugeordneten Hyperliquid-Bot, ob PB7, PB8 oder PB9. Der Nutzungsprozentsatz steht oberhalb der tatsächlichen Used/Cap-Zähler. Bots mit derselben Wallet zeigen dasselbe Adresslimit; bei Bots ohne bekanntes Hyperliquid-Konto steht ein Strich. Die VPS mit laufendem Bot fragt `userRateLimit` alle fünf Minuten einmal je lokaler Wallet-Adresse ab; Master lesen den Cache des VPS-Agenten. **nRequestsUsed**, **nRequestsCap**, verbleibende Requests und Messzeit beziehen sich auf das kumulative adressbezogene Aktionslimit, nicht auf das REST-Gewichtslimit der IP. Bei einem Abfragefehler bleibt der letzte erfolgreiche Wert mit **Stale** gekennzeichnet. Die Browseranzeige liest nur den Cache und erzeugt keine zusätzlichen Hyperliquid-Abfragen. Ein Klick auf den HL-Limit-Wert eines Bots öffnet den 24-Stunden-Verlauf für **Used** und **Cap** im selben Diagrammfenster wie CPU und Memory. Erfolgreiche Messungen werden auf dem Master gespeichert und bleiben nach einem API-Neustart erhalten; Lücken zeigen ausgefallene Messungen. Der Verlauf beginnt mit der ersten Messung nach Installation dieser Funktion. Wenn das Request-Limit eines Hauptkontos ausgeschöpft ist, lässt sich im Verlaufsfenster eine genaue ganze Anzahl Request-Credits (1–100.000) eingeben. Bei Vault-Konten erscheint stattdessen ein Hinweis; ein Kauf ist dort nicht möglich. PBGui zeigt den Preis von 0,0005 USDC pro Credit an. **Buy credits** verlangt eine ausdrückliche Bestätigung und signiert danach einmalig die Aktion `reserveRequestWeight` mit den gespeicherten Hyperliquid-Zugangsdaten. Der Betrag wird vom Perps-USDC-Guthaben dieses Hauptkontos abgezogen; Vault-Konten werden nicht unterstützt. Bei unklarem Börsenergebnis versucht PBGui den Kauf nicht erneut. Nach erfolgreicher Aktion fragt PBGui das Limit sofort neu ab und aktualisiert das Diagramm automatisch, sofern die Abfrage gelingt.

Schlägt die automatische Aktualisierung eines geöffneten HL-Limit-Verlaufs fehl oder dauert sie länger als 15 Sekunden (einschließlich Lesen der JSON-Antwort), zeigt der Diagrammuntertitel **Failed to update rate limit history. Displaying cached data.**; die Browserkonsole protokolliert den Fehler. Diagramm, Auswahl und Credit-Eingabe bleiben erhalten. Nach der nächsten erfolgreichen automatischen Verlaufsaktualisierung erscheint wieder der normale Untertitel. Abgebrochene oder überholte Anfragen zeigen nach Schließen oder Wechsel des Verlaufs sowie nach Authentifizierungsverlust keinen Fehler an.

## VPS-Verwaltung

Klick auf eine VPS-Karte in der linken Leiste öffnet die Detailansicht des jeweiligen VPS.

Sidebar-Aktionen:

| Schaltfläche | Aktion |
|--------|--------|
| **Overview** | Zur Hauptübersicht des VPS Managers zurückkehren |
| **Hostname selector** | Direkt zwischen gespeicherten VPS-Hosts wechseln, ohne den VPS-Kontext zu verlassen |
| **Back** | Von Branch-/Log-/Setup-Unteransichten zurück zur normalen VPS-Detailansicht |
| **Task Logs** | Den dedizierten Shared-Log-Viewer für alle gespeicherten VPS-Playbook-Logs inklusive Historie öffnen |
| **Host Logs** | Den dedizierten Shared-Log-Viewer für VPS-Service-Logs und dateibasierte Ziele öffnen |
| **Change VPS** | Die VPS-Konfigurationsansicht für gespeicherte Host-Einstellungen öffnen |
| **PBGui Versions** | Die PBGui-Versionsauswahl öffnen |
| **PB7 Branch** | Die PB7-Branch-Verwaltung öffnen |
| **PB8 Versions** | Einen offiziellen oder konfigurierten Fork-Branch waehlen und PB8 installieren |
| **Initialize** | Ersteinrichtungs-Assistent starten |
| **Delete VPS** | Diesen VPS aus PBGui entfernen |
| **Update PBGui** | PBGui auf diesem VPS aktualisieren |
| **Install PB7 / Update PB7** | PB7 auf einem PB8-only-Host installieren oder eine vorhandene PB7-Runtime aktualisieren |
| **Update PBGui and PB7 / Update PBGui and PB8** | PBGui zusammen mit der gewählten Runtime aktualisieren; kombinierte PB7+PB8-Hosts bieten beide Aktionen an |
| **Install PB8 / Update PB8** | Die Installation ist bei frischer Telemetrie, unterstuetzter Rolle und mindestens 3 GiB freiem Speicher verfuegbar; eine validierte vorhandene PB8-Runtime benoetigt fuer Updates nicht die Erstinstallationsreserve |
| **Check Linux Updates** | Ueber VPSMonitor eine aktuelle read-only Paketsimulation ausfuehren und den gecachten Zaehler samt Details dieses Hosts sofort ersetzen |
| **Update Linux** | `apt upgrade` ausführen (optionale Reboot-Checkbox) |
| **Reboot VPS** | VPS neu starten |
| **Cleanup VPS** | Alte Pakete und Logs entfernen |

Binaere PB8-Updates mit Vollprofil waehlen optionale `gpu-cuda`-Abhaengigkeiten auf unterstuetzten Linux-/WSL2-Zielen mit funktionierendem NVIDIA-Treiber und kompatibler PB8-Version. CPU-Hosts behalten das CPU-Vollprofil, und reine VPS-Live-Profile installieren keine GPU-Pakete. Den NVIDIA-Treiber vor dem PB8-Update installieren. Die separate GPU-Auswahl des Installers unterstuetzt auch `gpu-mps` auf Apple Silicon; der zentrale Linux-Wheel-Updatepfad unterstuetzt Apple Silicon nicht. Runtime-Pruefungen und GPU-Einstellungen beschreibt **PBv8 Optimize**.

Der **VPS**-Inhaltsbereich enthält zusätzlich:
- ein Setup-/Konfigurationsraster für Passwort, Swap und Firewall-Felder; **Apply VPS Changes** speichert Änderungen lokal und wendet geänderte Swap- und Firewall-Einstellungen auf der VPS an
- **Apply VPS Changes** bleibt bei gültigen Einstellungen auch für bereits gespeicherte Zielwerte verfügbar, damit ein abgebrochener Swap-Resize erneut gestartet werden kann. PBGui fragt bei Bedarf das VPS-Benutzerpasswort ab und vergleicht vor dem Resize den Zielwert mit dem aktiven Swap. **Read VPS settings** lädt die tatsächliche entfernte Swap-Größe; bei Lesefehlern bleibt die gespeicherte Größe erhalten.
- Nach einem Browser-Neuladen wartet Change VPS auf die gespeicherte Konfiguration, bevor die bearbeitbaren Felder einschließlich der gespeicherten Swap-Größe erscheinen.
- Nach dem Anwenden von Swap- oder Firewall-Änderungen öffnet die Task-Ansicht das Log des konkreten Laufs, einschließlich bereits geschriebener Ausgabe.
- **PBGui Versions**, **PB7 Branch Management** und **PB8 Versions** mit demselben Versionsinstallations-Workflow wie beim Master
- einen **Remote Monitor** mit Server-Metriken plus runtime-gekennzeichneter PB7-/PB8-Aktivitaet aus detaillierten Prozessmetriken und Cluster-Sync-Fallbacks
- einen **Progress**-Bereich mit getrennten Status-Buckets für Init-, Setup- und Update-Läufe; für die vollständige Ansible-Ausgabe werden die Sidebar-Aktionsknöpfe auf den gemeinsamen **Command Log Viewer** umgeschaltet

Im Cluster-Modus synchronisieren **Update PBGui** und PBGui-Branch-Wechsel auf einer VPS die PBCluster-Service-Dateien und starten PBCluster, PBRun und PBCoinData neu, sofern diese Services konfiguriert sind. VPS-systemd-Migrationsprüfungen schließen PBCluster ein, und die Remote-Service-/Host-Log-Ansichten zeigen `PBCluster.log`. Reine VPS-Runner brauchen weiterhin kein `pbgui-api.service` und kein `PBApiServer.py`.

Kombinierte PBGui-/Runtime-Updates verschieben den API-Neustart ueber eine transiente systemd-Unit, bis der vollstaendige Ansible-Runner beendet ist. Die Restart-Unit deaktiviert systemds eigene Environment-Expansion, damit Bash-PID-/Startzeit-Pruefungen unveraendert bleiben und keinen spaeteren PB7-/PB8-Installationsschritt desselben Playbooks beenden koennen.

Die PB7-Branch-Verwaltung behaelt ihre Remote- und Commit-Felder. **PB8 Versions** listet stattdessen automatisch Branches aus dem offiziellen Passivbot-Repository und den auf dem steuernden Master konfigurierten Fork-Remotes ohne Zugangsdaten. Die Tabelle sortiert nach dem Commit-Zeitpunkt des Branch-Heads, neueste zuerst; CI- oder Pull-Request-Status werden nicht angezeigt. Falls Zeitstempel fehlen, steht **Unknown** beim Datum und die Namen bleiben waehlbar. Der installierte Branch ist nach Moeglichkeit die anfaengliche Auswahl. Waehle bei Bedarf das Repository, suche oberhalb der Tabelle, markiere eine Zeile, waehle einen Commit und klicke **Install PB8**. Die Suche ignoriert Gross-/Kleinschreibung und erfasst alle Branches ueber alle Seiten; ein exakt passender Name steht zuerst. Repository, Branch, Commit, Suche und Seite bleiben nach einem Browser-Reload erhalten. Der steuernde Master loest den Branch-Head auf oder pinnt den gewaehlten Commit, baut oder verwendet sein Wheel und uebertraegt das gepruefte Paket zum Ziel; die VPS baut kein Rust. Live-Statusupdates erhalten die Auswahl. Die normale Aktion **Update PB8** stellt weiterhin den verifizierten Upstream-`master` wieder her.

PB8-Versionsinstallationen werden auch bei direkten API-Anfragen gegen diese Quellen auf dem steuernden Master geprueft. **PBGui Versions** speichert nach erfolgreicher Installation das gewaehlte Repository als `origin` des Ziel-Checkouts. Spaetere normale **Update PBGui**-Aktionen folgen diesem Repository und dem aktuellen Branch. Das offizielle PBGui-Repository bleibt waehlbar, auch wenn `origin` auf dem steuernden Master auf einen Fork zeigt. Wurde ein Fork vor dieser Aenderung installiert, waehle und installiere die Version einmal erneut, damit die Quelle fuer weitere Updates gespeichert wird.

Die Sidebar trennt die Log-Workflows jetzt bewusst von der normalen Host-Ansicht:
- Utility-Aktionen wie **Task Logs**, **Host Logs**, **Change VPS**, **Initialize** oder **Delete VPS** bleiben oberhalb eines Trenners, während die ausführbaren Ansible-Playbook-Knöpfe darunter gruppiert sind
- **Task Logs** öffnet einen eigenen gefilterten Viewer für alle gespeicherten Playbook-Logs des ausgewählten VPS inklusive rotierter Historie
- Aktionen wie **Initialize**, **Setup VPS**, **Update PBGui**, **Update PBGui and PB7**, **Update Linux** oder **Cleanup VPS** schalten die Hauptfläche automatisch auf den gemeinsamen **Command Log Viewer** um
- **Host Logs** öffnet einen eigenen **Host Log Viewer** für Service-Logs, laufende Bot-Logs und dateibasierte Ziele wie `PBCluster.log`
- **Back** bringt von Branch-, Setup- oder Log-Screens zurück in die normale VPS-Detailansicht, ohne den gewählten Host-Kontext zu verlieren
- jeder aufrufbare VPS-Manager-Task bekommt jetzt sein eigenes aktuelles Log plus rotierte Historie im gemeinsamen Viewer; standardmäßig bleiben 10 Historien-Dateien erhalten, konfigurierbar über `[vps_manager] task_log_history` in `pbgui.ini`
- wenn die Ansible-Ausgabe bereits Terminal-ANSI-Farben enthält, übernimmt der gemeinsame Viewer diese Farben jetzt auch im Browser, statt nur über Textmuster zu raten
- Ansible-Task-Logs mit verklebten Ergebnis-Markern oder escaped Payload-Steuerzeichen wie `\n` / `\r` werden jetzt im gemeinsamen Viewer in lesbare getrennte Anzeigezeilen aufgelöst
- strukturierte Ansible-Ergebnis-Payloads mit JSON-Inhalt werden jetzt als mehrzeilige Blöcke hübsch formatiert, damit verschachtelte Metadaten wie `stat` direkt im gemeinsamen Viewer lesbar sind
- lokale **Update PB8**-Wiederholungen bereinigen automatisch einen verwaisten Writer-Lock eines abgestuerzten Updates, wenn der Lock leer, mindestens fuenf Minuten alt und kein Ansible-/PB8-Buildprozess mehr aktiv ist; die Bereinigung erscheint im Task-Log, waehrend neue, nicht leere oder noch aktive Locks blockiert bleiben

Die Status-Kacheln oberhalb des Setup-Rasters sind jetzt direkte Operator-Hinweise:
- Der Linux-Paketstatus ist unabhängig vom VPS-Session-Passwort. Die Anzeige liest den Monitor-Agent-Cache. **Update Linux** prüft vor dem Neustart mit frischen Paketlisten, ob APT noch Änderungen zur Installation auswählt. In diesem Fall folgt genau ein weiterer Installationsdurchlauf mit erneuter Prüfung. Bei offenen Ubuntu-Sicherheitsupdates prüft der zweite Durchlauf security.ubuntu.com über HTTPS mit separaten, frischen Paketlisten. Stimmt die Größe oder Prüfsumme einer Sicherheitsliste nicht oder findet die Simulation keine Änderungen, prüft PBGui zusätzlich archive.ubuntu.com. Zurückgestellte Pakete bleiben sichtbar und lösen keinen weiteren Versuch aus. Schlägt die Prüfung fehl oder bleiben ausgewählte Änderungen offen, meldet PBGui einen Fehler. Nach einem Neustart prüft PBGui verwaltete VPS erneut. Eine erfolgreiche aktuelle Prüfung ersetzt ältere Fehlermeldungen des Paketdienstes.
- **Update Linux** aktualisiert vor der Installation immer die System-Paketlisten, auch bei mehreren Versuchen innerhalb derselben Stunde. Damit wird kein älterer Systemindex weiterverwendet, während das Monitoring bereits neuere Pakete meldet.
- Automatische Paket-Probes laufen auf jeder VPS unabhaengig stuendlich; VPSMonitor liest diese Caches normalerweise ebenfalls nach seinem eigenen Stundenintervall ein. Hosts koennen deshalb kurzzeitig Zaehler aus unterschiedlichen Erzeugungszeitpunkten zeigen. Vor der Upgrade-Simulation aktualisiert der Collector einen unprivilegierten apt-Index, der privat im Monitor-Agent-Datenverzeichnis von PBGui liegt; der System-apt-Cache und installierte Pakete bleiben unveraendert. **Check Linux Updates** umgeht beide Stundenintervalle und liest den neu erzeugten Cache sofort ein.
- Ein Klick auf einen von null verschiedenen **Updates**-Wert in der Overview oder im Host-Header öffnet die gecachte apt-Paketliste einschließlich neu installierter Abhängigkeiten und geplanter Entfernungen. Die Gesamtzahl enthält sowohl die von der simulierten Transaktion ausgewählten Pakete als auch von apt als `not upgraded` gemeldete Pakete, etwa phased oder gehaltene Updates. Zurückgestellte Pakete werden separat angezeigt und bleiben unklassifiziert, weil apt dafür keine Transaktionsdetails ausgibt. Security-Updates werden zur zeitnahen Installation markiert, Entfernungen verlangen eine Prüfung der Abhängigkeiten und Dienste, Kernel-Updates empfehlen ein Wartungsfenster und gegebenenfalls einen Reboot, Routine-Updates können in der normalen Wartung installiert werden. Ältere Agent-Caches bleiben lesbar, zeigen aber nur die Anzahl, bis PBGui den Agent-Payload aktualisiert.
- **Credential Capability** und **Credential Protocol** melden secret-freie CMC-Pool-Readiness, aktive Key-Anzahl sowie Katalog-/Materialisierungs-Generationen, wenn verfügbar.
- **Monitor Agent Cache** zeigt immer **Source: agent cache** und einen eindeutigen Zustand **OK**, **Stale**, **Missing** oder **Error**. Ein nicht-OK Cache bedeutet nicht, dass SSH offline ist; SSH-Verbindung und Telemetrie-/Cache-Zustand werden getrennt angezeigt.
- Das Panel listet `live_metrics.ndjson`, `instance_snapshot.json`, `host_meta.json`, `service_status.json`, `package_status.json` und `collector_status.json` mit dem effektiven Alter jeder Datei. Live-Daten werden nach 15 Sekunden stale, der Collector-Status nach 30 Sekunden. Der Abschnitt **Cache files** prüft jede gespeicherte Datei auf Vorhandensein, Gültigkeit und Alter. Der getrennte Abschnitt **Collector loops** zeigt den letzten erfolgreichen Lauf und Fehler jedes Collectors; ein fehlerfreier Loop beweist für sich genommen nicht, dass seine Cache-Datei gültig ist.
- Ausstehende Linux-Updates und Reboot-Hinweise stammen ausschließlich aus dem validierten Agent-Payload `package_status.json`. Ein positiver Reboot-Hinweis, der vor dem aktuellen Boot des Hosts erfasst wurde, wird verworfen, weil dieser Reboot bereits erfolgt ist. Andere stale Payloads behalten ihre letzten bekannten Werte und kennzeichnen sie klar. Fehlende, ungültige oder fehlerhafte Payloads bleiben **N/A** und werden nie als null Updates oder als aktuelles System angezeigt.
- PB8 **PNL Tdy** verwendet den Exchange-Fill-Zeitpunkt aus jedem einzelnen PB8-Fill-Logeintrag. Undatierte Startup-Batch-Summaries beschreiben die historische Synchronisierung und werden niemals dem aktuellen Tag zugeordnet.
- Ein Klick auf CPU, Speicher oder Swap eines Bots öffnet dessen runtime-spezifische 24-Stunden-Historie. PB7- und PB8-Instanzen mit gleichem Namen bleiben getrennt, und ein gültiger Swap-Wert von null wird gespeichert.
- Ein Klick auf **ERR TDY** zeigt die heutigen UTC-Fehlereinträge aus allen vom Monitor gefundenen nativen Bot-Logs, einschließlich der Sitzungen vor einem Neustart. Größere Dateilisten werden paketweise geladen; der Dialog behält höchstens 10.000 passende Zeilen. Gelöschte Logs lassen sich aus dem gecachten Zähler nicht rekonstruieren.
- Die Fehler- und Traceback-Zähler für heute und gestern öffnen die passenden Log-Einträge des ausgewählten UTC-Kalendertags, einschließlich verfügbarer rotierter Logs.
- PB8 **ERR 4W** und **TB 4W** stammen aus dem begrenzten UTC-Stunden-Scan des lokalen Monitor-Agents über native und stderr-Logs. **PNL Hist** verwendet die neueste verlässliche PB8-Fill-Batch-Gesamtsumme und bleibt von einer gleichnamigen alten PB7-Historie getrennt. Da PB8 keine verlässliche tägliche Netto-PnL-Aufteilung bereitstellt, zeigt PBGui die verlässliche Gesamtsumme, ohne eine Tageskurve zu erfinden.
- Die Detailseite enthält außerdem wieder eine einzeilige Zusammenfassungstabelle plus einen Remote-Server-Ressourcenblock ähnlich zur früheren Serveransicht.

Bei einem nicht-OK Agent nutze **Update PBGui** in der Inline-Fehlerbehebung. Diese Aktion installiert oder aktualisiert den Agent-Service, startet ihn neu und die UI wartet anschließend den nächsten 30-Sekunden-Collector-Zyklus ab. Zur manuellen Prüfung oder Wiederherstellung auf dem betroffenen Host dienen exakt diese Befehle:

```bash
systemctl --user status pbgui-monitor-agent.service
systemctl --user restart pbgui-monitor-agent.service
journalctl --user -u pbgui-monitor-agent.service
```

`Cleanup VPS` installiert oder aktualisiert jetzt zusätzlich zwei kleine tägliche Cleanup-Cronjobs auf der VPS: einen User-Job für Pip- und Rustup-Caches sowie einen Root-Job für `journalctl --vacuum-time=1d`. Die periodischen Jobs laufen still und behalten keine eigene Log-Historie.

Sensible Login-Felder wie **VPS User Password** haben einen Auge-Button, damit der für die aktuelle Session eingegebene Wert kurz eingeblendet werden kann. Der VPS Manager besitzt kein rohes CoinMarketCap-Key-Feld und keine entsprechende Reveal-Aktion.

Der VPS-Benutzerpasswortdialog schließt mit **Escape**, **Cancel** oder **×**, ohne die angeforderte Aktion zu bestätigen oder zu starten. Klicks auf den Hintergrund oder in den Dialog schließen ihn nicht. Während ein Overview-Deployment ein Passwort validiert, bleibt das Schließen bis zum Ende der Validierung gesperrt; nach einem Validierungsfehler kannst du wieder abbrechen. Liegt Guide oder ein anderer Dialog über der Passwortabfrage, gilt Escape zuerst diesem Fenster.

Der Sichtbarkeitszustand bleibt auch bei Live-Updates erhalten, sodass ein geöffnetes Auge nicht sofort wieder auf versteckt zurückspringt, wenn neue WebSocket-Daten ankommen.

---

## Neuen VPS hinzufügen

**Reset** setzt das Add-Formular lokal zurück und bleibt verfügbar, während die Startantwort aussteht; es startet oder beendet keinen VPS-Task. Eine verzögerte Initialisierungsantwort öffnet das Task-Log für den vom Backend zurückgegebenen Hostnamen, auch wenn das Formular inzwischen zurückgesetzt oder bearbeitet wurde. Setup-Fortschritt und PB8-Abschlussmeldung verwenden die Details dieses Hosts, unabhängig vom aktuellen Add-Formular. Fehlt der Hostname in der Antwort, meldet PBGui die fehlende UI-Task-Zuordnung, ohne einen fehlgeschlagenen Backend-Task zu behaupten oder den Host zu wechseln; **Task Logs** des vorgesehenen VPS prüfen.

1. **Add VPS** in der linken Sidebar klicken oder **Import by Hostname** aus dem Bereich **Import Host** verwenden, um das Add-Formular aus einem bereits lokal in `/etc/hosts` eingetragenen Hostnamen vorzubelegen.
2. Die Schritt-Karten oben auf der Seite durchgehen:
   - Ubuntu-VPS vorbereiten
   - Hostname in die lokale `/etc/hosts` eintragen
   - VPS-Eintrag zuerst speichern
   - **Initialize & Setup VPS** in der Add-Ansicht ausführen oder den Host später öffnen und die Ersteinrichtung auf der **Change VPS**-Seite abschließen
3. Das Formular **Step 4: Initialize & Setup your VPS** und die **Save VPS Entry**-Vorgaben ausfüllen. Bei der Anmeldung per SSH-Schlüssel übernimmt **Browse** den gewählten Dateipfad unverändert. Auch bei Leerzeichen sind keine zusätzlichen Anführungszeichen nötig.
4. **PB7** fuer den aktuellen Runner-Stack, **PB8 Live only (no PB7)** fuer einen sauberen minimalen PB8-Runner oder **PB7 + PB8** fuer beide Runtimes waehlen. Das Kombiprofil installiert zuerst PB7 mit PBRun und danach das PB8-Live-Profil. PB8-only ueberspringt PB7-Checkout und PB7-Virtualenv, aktiviert aber den gemeinsam genutzten PBRun-Controller, und jedes Profil mit PB8 benoetigt mindestens 3 GiB freien Speicher fuer die erste PB8-Installation.
5. Mit **Save VPS** den Eintrag anlegen oder aktualisieren.
6. Mit **Initialize & Setup VPS** den Bootstrap-Lauf direkt aus der Add-Ansicht starten. Die UI bleibt waehrend Initialisierung und Setup im Task-Log des aktuellen Hosts. Bei PB8-only und beim Kombiprofil laufen PB8-Clone, Virtualenv-Installation und Validierung als zweiter Play desselben Setup-Jobs und erscheinen im selben Setup-Log.
7. Nach erfolgreichem Setup registriert PBGui den Host lokal als Cluster-Node-Kandidat. Klicke auf der VPS-Detailseite **Add to Cluster**, um das Onboarding abzuschliessen. PBGui oeffnet ein Fortschrittsfenster fuer Registrierung, SSH-Repair, Identity-Pruefung, Pull-/Push-Synchronisation, Materialisierung und PBRun-Start. Das Fenster kann waehrend des aktiven Onboardings nicht geschlossen werden; der API-eigene Job laeuft bei Reload oder Navigation weiter und wird beim erneuten Oeffnen der VPS-Detailseite wieder angezeigt.
   Solange eine Startanfrage oder das Onboarding aussteht, starten wiederholte Bestaetigungen oder **Retry**-Klicks keinen weiteren Vorgang, auch nicht fuer einen anderen Host auf dieser Seite. Der Fortschritt aktualisiert sich automatisch. Nach einem Start- oder Onboarding-Fehler wird **Retry** fuer einen ausdruecklichen neuen Versuch verfuegbar; Startanfragen werden nicht automatisch wiederholt.
   Wechselst du den Host, bevor die Abfrage eines aktiven Jobs abgeschlossen ist, kann deren verspaetete Antwort keinen neueren Vorgang ersetzen. Bei der Rueckkehr zu diesem Host wird erneut geprueft, damit ein aktiver Job ohne weitere Startanfrage wieder angezeigt werden kann.
8. Dieselbe Aktion **Add to Cluster** funktioniert auch fuer eine VPS, die schon vor der automatischen Kandidaten-Registrierung eingerichtet wurde. Die manuellen Schritte **Edit**, **Repair SSH**, **Probe Active Nodes** und **Join & Sync** sind fuer normales VPS-Onboarding nicht erforderlich.
9. Nach erfolgreicher Initialisierung fuer normale gespeicherte Einstellungsaenderungen **Change VPS** und **Apply VPS Changes** verwenden.

**SSH-Zugang bei der Initialisierung.** PBGui installiert den Schlüssel des Masters und prüft eine separate Anmeldung nur mit Schlüssel sowie die sudo-Rechte, bevor es die SSH-Konfiguration ändert. Die Passwortanmeldung bleibt aktiviert und die Include-Zeilen des Hosters werden wie bisher entfernt. PBGui prüft die vorbereitete Konfiguration, lädt SSH neu und testet eine frische Schlüsselanmeldung. Erst danach ändert es das Root-Passwort und entfernt gegebenenfalls das ursprüngliche Konto. Bei einem Fehler stoppt die Einrichtung. Halte für den Notfall den Zugang zur Konsole des Hosters bereit.

**SSH-Erreichbarkeit.** Add VPS und Change VPS warnen, wenn UFW ausgeschaltet ist oder alle IPv4-Adressen für SSH erlaubt sind. Die Warnung bezieht sich auf die Formulareinstellungen. Eine externe Firewall kann PBGui dort nicht prüfen. Für den ausschließlichen Zugang über VPN sperre öffentliches SSH und erlaube das VPN-Subnetz. Die Installation von OpenVPN allein sperrt den öffentlichen Zugang nicht.

Nach einer VPS-Neuinstallation aendert sich der SSH-Host-Key. Der Preflight auf der Add-Seite blockiert die Initialisierung und zeigt **Review changed key**. Den angezeigten SHA-256-Fingerprint ueber einen vertrauenswuerdigen Kanal pruefen und den Austausch danach explizit bestaetigen. PBGui ersetzt atomar nur die kollidierenden Benutzer-`known_hosts`-Eintraege fuer diesen Hostnamen und diese IP und wiederholt anschliessend den Verbindungstest.

**Import Existing VPS** verwendet denselben Schutz. Ein geaenderter Key wird mit **Replace stored key and probe again** angezeigt, statt den Import dauerhaft zu blockieren. Nach Pruefung und Bestaetigung des exakt angezeigten Fingerprints liest PBGui den Key erneut, ersetzt atomar nur diesen Hostnamen und diese IP und wiederholt den Import-Probe. Ein Fingerprint, der sich waehrend des geoeffneten Dialogs geaendert hat, wird abgelehnt. Beim Speichern verbindet PBGui den VPS Monitor auf demselben Master neu und fordert sofort einen PBCluster-Retry an, sodass der bestaetigte Key weder im VPS Manager noch in Cluster Sync ein zweites Mal geprueft werden muss.

---

## Typische Arbeitsabläufe

### Alle Server aktualisieren
1. **Master (local)** klicken → **Update PBGui and PB7** → auf *successful* im Log warten
2. Für jeden VPS: Hostname klicken → **Update PBGui and PB7**

Der PBGui-Update-Workflow startet PBCluster für Cluster-Mode-Hosts neu und installiert/startet `pbgui-monitor-agent.service` auf VPS-Hosts. Agent-basierter Paket- und Collector-Status kann bis zum nächsten 30-Sekunden-Collector-Zyklus stale bleiben. Wenn du einen Host manuell per `git pull` aktualisierst, starte PBCluster und den Monitor-Agent dort danach mit `systemctl --user restart pbgui-pbcluster.service pbgui-monitor-agent.service` neu.

### Auf einen Feature-Branch wechseln
1. Master- oder VPS-Detailansicht öffnen und **PBGui Versions** wählen.
2. Repository und Branch auswählen, dann unter **Commit** den neuesten oder einen älteren Eintrag wählen. Alternativ die vollständige 40-stellige Commit-SHA einfügen.
3. **Install PBGui** klicken. **Load older commits** lädt jeweils 50 weitere Einträge.

**PBGui Versions** listet Branches aus den Git-Remotes ohne Zugangsdaten, die auf dem steuernden Master konfiguriert sind. Die Tabelle sortiert nach dem Commit-Zeitpunkt des Branch-Heads, neueste zuerst, mit 25 Eintraegen pro Seite und exakten Suchtreffern zuerst. Der installierte Branch ist nach Moeglichkeit anfangs ausgewaehlt. Repository, Branch, Commit, Suche und Seite bleiben bei Live-Updates und nach Browser-Reload erhalten. Falls Zeitstempel fehlen, bleiben die Branch-Namen mit Datum **Unknown** waehlbar. Das Ziel holt den ausgewaehlten Branch und prüft vor dem Wechsel, ob ein älterer Commit zu diesem Branch gehört. Das bestehende PBGui-Branch-Playbook kuemmert sich um Abhaengigkeiten und Service-Neustarts. Das normale **Update PBGui** folgt weiterhin dem konfigurierten Origin des Ziels.

### API-Keys materialisieren
- Verwende **System -> Cluster Sync**, um `api-keys.json` auf erreichbaren Nodes zu prüfen und zu materialisieren.
- CMC-Pool-Credentials sind getrennte versiegelte Generationen. Sie werden unter **Services -> PBCoinData -> Pool** verwaltet und durch Cluster Sync materialisiert; es gibt keine CMC-Keys pro VPS.

Die Swap-Prüfung vor dem Anwenden der Einstellungen unterstützt SSH-Schlüssel und verlangt kein zusätzliches VPS-Passwort. Auch PBGui- und PB8-Updates verwenden die eingerichtete SSH-Anmeldung; die vorgeschaltete Swap-Prüfung darf keine Passwortpflicht hinzufügen.

Abgeschlossene Updates werden automatisch anhand ihres aktuellen Laufprotokolls abgeglichen. Overview und History verwenden den Abschlussbericht; verspätete Rückmeldungen eines älteren Laufs dürfen keinen neueren Lauf abschließen.


### Binaere PB8-Updates auf Mastern und VPS

**Update PB8** und kombinierte PBGui/PB8-Updates bereiten passende Binaerpakete
auf dem steuernden PBGui-Master vor, bevor der PB8-Quellstand des Ziels geaendert
wird. Docker ist nicht erforderlich. Ein neuer Build braucht auf dem Build-Master
Rust/Cargo 1.90.0, einen C-Compiler, Python 3.12, Paket-Downloads und einige GiB
temporaeren Platz. Vier gepruefte Cache-Eintraege bleiben insgesamt erhalten.
Bei einem normalen PB8-Update ermittelt der steuernde Master den offiziellen
v8.2.1-Commit aus `pb8_ref.txt`. Bei **PB8 Versions** loest er den Branch-Head
des gewaehlten Repositories selbst auf. Das Ziel muss
diesen Commit bestaetigen, bevor Bots gestoppt werden. Der Master erstellt das
Quellarchiv selbst. Ein gewaehlter Fork-Stand fuehrt seinen Build-Code als
PBGui-Benutzer auf dem steuernden Master aus. Die Repository-Auswahl kommt vom
steuernden Master, nie vom VPS-Checkout. Ein eigener Fork erscheint, nachdem
sein Git-Remote ohne Zugangsdaten auf diesem Master konfiguriert ist. PBGui
kennt die tatsaechliche `origin`-URL des Ziels nicht automatisch. Ohne Source-URL
bricht der Branchwechsel vor dem Bot-Stopp ab.

Auch neue lokale und entfernte GUI-Masterinstallationen verwenden gepruefte PB7-
und PB8-Wheels und speichern fuer beide Runtimes einen Nachweis. Bei einem
entfernten Master baut oder verwendet der steuernde Master beide Wheels, uebertraegt
sie mit ihren Manifesten und bindet den PB8-Checkout an den exakten Quell-Commit
des Wheels. Der empfangende Master uebernimmt die Pakete in seinen Cache fuer
spaetere VPS-Updates. Der alte PB7-Python-3.12-Wartungseinstieg verwendet nun das
normale Wheel-Update. **Update Linux** installiert auf einer Wheel-VPS entfernte
Rust-Werkzeuge nicht erneut.

Beim Update eines weiteren Masters werden die Wheels auch in dessen Cache
uebernommen. Beispielsweise kann magicnucpro manibot02 aktualisieren; danach kann
manibot02 passende VPS mit den empfangenen Wheels ohne erneuten Build und ohne
lokalen Compiler aktualisieren. Beide Master muessen PBGui mit diesem Wheel-Weg
verwenden. Ein anderer PB8-Quellstand oder ein unpassendes Ziel braucht einen
neuen Build.

Der erste Binaerpfad unterstuetzt Linux x86_64, Python 3.12 und glibc ab 2.28
(einschliesslich Ubuntu 22.04). Andere Plattformen werden vor Laufzeitaenderungen
klar abgewiesen. Forschungs-Master verwenden denselben Binaerpfad mit ihren
Full-/optionalen GPU-Abhaengigkeiten. Die fertigen Wheels werden auf die glibc
des Ziels geprueft; ein Build auf neuerem Ubuntu garantiert fuer sich allein
keine Kompatibilitaet mit aelteren VPS.

VPS laden binaere Abhaengigkeiten vorher herunter und pruefen den entpackten
Platzbedarf. Scheitern Downloads oder der Build auf dem Master, bleibt die aktive
VPS-Laufzeit unveraendert. Nach der Installation werden Commit, Cargo.lock,
Rust-Fingerprint und Hash der geladenen Erweiterung geprueft, bevor PB8 wieder
freigegeben wird. Auf Live-VPS gibt es keinen automatischen Rust-Build als
Ausweichweg. Vorhandene Rust-Toolchains bleiben erhalten; sie duerfen erst nach
einer Pruefung aller installierten PB7/PB8-Wheel-Nachweise und fremder Cargo-
Nutzung entfernt werden. Master behalten ihre Build-Werkzeuge fuer neue
Quellstaende.

### PB9 installieren und aktualisieren

Fetch verwendet für PB9 `master` und für PB8 `v8`; der Guard prüft jeweils den
expliziten Releasecommit. Meldet ein älterer Installer „expected
Passivbot v9, found v8“, aktualisiere zuerst den steuernden PBGui-Checkout auf
den korrigierten Entwicklungsstand und wiederhole dann **Install PB9**. Das
bereits geklonte PB9-Verzeichnis darf bestehen bleiben; der erneute Versuch
prüft es vor dem Wechsel des Quellstands.

Nutze **Master (local) → Install PB9 / Update PB9** oder die entsprechende
Aktion beim ausgewählten Host. Auch der eigenständige Master Installer bietet
einen ausdrücklichen PB9-Modus. Bei **Fresh/Reinstall Local Master** und
**Remote Master VPS** wählst du vor dem Start unter **Bot runtimes** PB9 allein
oder eine beliebige Kombination mit PB7/PB8. Standard bleibt PB7 + PB8. Die CLI
fragt dasselbe Runtime-Profil ab, etwa `pb9` oder `pb8_pb9`. Nur die gewählten
Generationen erhalten Quellcode, virtuelle Umgebungen, geprüfte Wheels und
Konfigurationspfade. Die Vorschau folgt der Auswahl; diese bleibt beim Neuladen
des Browsers erhalten. Eine Neuinstallation darf bestehende oder konfigurierte
Generationen nicht auslassen; wähle sie mit aus oder verwende die Wartung.
Ein bestehender PB9-Checkout oder eine bestehende Umgebung
muss über **Install/Update PB9** mit Konfigurationsprüfung aktualisiert werden.

Bei einem bestehenden lokalen Master wählt der Webinstaller **Update PBGui and
installed bots** vor und zeigt die erkannten lokalen Versionen an. Diese Aktion
berücksichtigt PB9 erst, wenn es konfiguriert ist. Wähle **Update PB9**, um nur
PB9 zu aktualisieren. Beim Neuladen des Tabs bleibt deine Auswahl erhalten.

PB9 nutzt denselben Wheel-Bau, dieselbe Update-Sperre und Prüfung wie PB8.
Quellcode liegt im benachbarten Verzeichnis `pb9`, die Umgebung in `venv_pb9`.
Diese Pfade dürfen PBGui, PB7 und PB8 weder teilen noch überlappen. Der lokale
eigenständige Installer erhält konfigurierte absolute PB9-Pfade. Standard-Installation
und Updates verwenden den geprüften offiziellen Commit aus `pb9_ref.txt`, passend
zum Vast-Worker dieses Releases. Eine ausdrücklich gewählte andere Branch-Version
bleibt für lokale Tests möglich. Die Vast-Prüfung ist oben unter **PB9 Versions**
beschrieben. Ein temporärer lokaler PR-Stand wird nicht automatisch beibehalten. Vor Checkout und Stoppen verwalteter PB9-Bots
muss der ausgewählte Commit ein v9-Konfigurationsschema besitzen. PB7/PB8-Bots
werden von diesem Stoppen nicht ausgewählt.

PB9 enthält Python und Rust in einem gemeinsamen Wheel. Der Bau erhält die
versionierte Cargo.lock, prüft die installierte Erweiterung gegen das zur Quelle
gehörende Manifest und schreibt einen PB9-Wheel-Beleg. Scheitert ein Update nach
der Runtime-Änderung, bleiben Run, Backtest und Optimize für PB9 gesperrt, bis
ein erfolgreiches Update den Marker löscht. Bereits unabhängig laufende
Backtests und Optimierungen werden nicht gestoppt. Remote-Aktionen prüfen Rolle,
Speicherplatz und Aktualität der Telemetrie sowie die eigene PB9-Bereitschaft.
Erst die ausdrückliche Host-Aktion installiert; das Öffnen der Ansicht nicht.
Der Zielhost benötigt vorher die aktualisierten PBGui-Helferdateien. Die lokale
Deinstallation berücksichtigt auch `pb9` und `venv_pb9` unter dem ausgewählten
Elternverzeichnis; darauf weist ihre Bestätigung hin.

Der gemeinsame Kopfbereich für lokalen Master und entfernte Hosts enthält eine **PB9**-Karte mit Version, Branch und Bereitschaft. Vorhandene PB9-Dateien belegen noch keine Kompatibilität: Beim Risikolayout vor PR #2318 erscheint **Update PB9**, ohne Formatinformation bleibt die Kompatibilität unbekannt. Auch die Update-PB9-Aktion wird entsprechend hervorgehoben. Statusänderungen erhalten die aktuelle Ansicht.

VPS Host Logs behalten beim Browser-Neuladen den Host und das über eine Bot-Zeile geöffnete Log bei, einschließlich seiner PB7/PB8/PB9-Generation.

PB9 verwendet bei der Standardinstallation den geprüften Commit aus `pb9_ref.txt`, passend zum veröffentlichten Vast-Worker dieses PBGui-Releases. Eine eigene Versionsauswahl und die Prüfung vor dem Einreihen sind oben unter **PB9 Versions** beschrieben.

Ein Klick auf den Namen eines PB9-Bots öffnet dessen natives PB9-Log. Die gewählte Laufzeit bleibt auch bei gleichen Namen von PB7/PB8 getrennt.
