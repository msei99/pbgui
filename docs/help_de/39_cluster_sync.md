# Cluster Sync

Cluster Sync hält mehrere PBGui-Master und VPS-Runner auf demselben gewünschten PB7-, PB8- und API-Key-Stand, ohne einen externen Storage-Dienst zu verwenden.

Nutze Cluster Sync, wenn du mehr als einen Master betreibst, Bots auf mehrere VPS verteilst oder VPS-Nodes auch dann sauber neu starten sollen, wenn gerade kein Master online ist.

Wenn du ein bestehendes PBRemote/API-Sync/V7-SSH-Sync-Setup aktualisierst, lies vor dem Join produktiver VPS-Nodes die [Cluster-Mode-Migration](40_cluster_migration.md).

Die Cluster-Sync-Seite unterstützt IPv6-Listener und Reverse-Proxy-Unterpfade. Setze den ASGI-`root_path` der Anwendung auf den öffentlichen Mount-Pfad (zum Beispiel `/pbgui`); API-Anfragen, Seiten-Assets und Navigation behalten dann dieses Präfix.

---

## Was ein Cluster ist

Ein Cluster ist eine Gruppe von PBGui-Installationen, die einen replizierten Cluster-Zustand teilen.

| Begriff | Bedeutung |
|---|---|
| **Cluster** | Die gesamte PBGui-Sync-Gruppe. Sie hat eine stabile `cluster_id`. |
| **Node** | Eine PBGui-Installation. Ein Node kann Master oder VPS-Runner sein. |
| **Master** | PBGui-Server zum Verwalten von Configs, API-Keys, VPS-Nodes und Sync-Zustand. |
| **VPS-Runner** | Server, der PB7-/PB8-Bots ausführen und eine lokale Kopie des Cluster-Zustands speichern kann. |
| **Desired State** | Die Cluster-Entscheidung, welcher Bot existieren, wo er laufen und ob er laufen soll. |
| **Operation Log** | Append-only Historie aller Cluster-Änderungen. PBGui baut daraus den Desired State neu auf. |

Jeder Node hat eine stabile `node_id`. Diese ID ändert sich nicht, wenn Hostname, IP-Adresse, SSH-Port, VPS-Manager-Name oder `pbname` geändert werden.

Fehlen einem älteren lokalen Mitgliedschaftseintrag beide Hostbezeichnungen, ergänzt PBGui sie durch ein signiertes Metadaten-Update für genau diese lokale `node_id`. Rollen und Credential-Berechtigungen bleiben unverändert; unbekannte Remote-Nodes können diesen Rückfall nicht nutzen. Eine nachweislich gestoppte lokale PB9-Instanz lässt sich anschließend normal speichern oder löschen.

Lokale PB9-Stoppprüfungen verwenden diese stabile ID auch nach einer Host-Umbenennung. Die PB8-/PB9-Veröffentlichungspfade liefern beim Ergänzen fehlender lokaler Bezeichnungen den aktuellen PBGui-Namen. Inaktive Mitgliedschaften werden durch diese Reparatur niemals wieder aktiviert.

Das ausdrückliche Wiederanlegen eines gelöschten PB8-/PB9-Namens beginnt eine neue Config-Generation. Konflikte aus der Zeit vor dem Löschen werden nicht übernommen; tatsächlich konkurrierende Änderungen innerhalb der neuen Generation müssen weiterhin aufgelöst werden.

Nach dem Update werden lokale Snapshots des älteren Reducers einmal automatisch neu aufgebaut. Ein bereits in einem signierten Checkpoint eingefrorener Konflikt bleibt erhalten: Prüfe seine Quellversionen und löse ihn durch ausdrückliches Speichern einer neuen Config-Version auf. Ein PBGui-Update schreibt keine signierte Historie um. Aktualisiere alle aktiven Replikate, damit dieselben Konfliktregeln gelten.

---

## Was Cluster Sync abdeckt

Cluster Sync deckt ab:

- V7-Bot-Configs inklusive Coin-Override-JSON-Dateien.
- V7 Desired State: Start, Stop, Move, Delete und Tombstone.
- PB8-Config-Bundles und einen getrennten PB8-Desired-State-Lebenszyklus.
- Explizite V7-Forced-Mode-Config-Änderungen wie Panic, Graceful Stop und Take Profit Only.
- API-Key-Verteilung für `api-keys.json`.
- CMC-Pool-Credentials für alle aktiven State-Replikas und TradFi-Vault-Profile für Master.
- Lokale State-Replikas auf Mastern und VPS-Nodes.
- Eingeschränkte Cluster-Sync-SSH-Keys für Node-zu-Node-Replikation.

Cluster Sync deckt nicht ab:

- DB-Tools-Row-Sync oder Datenbank-Dateikopien.
- Dashboard- und Template-Sync.
- Automatische Panic-Entscheidungen, automatisches Forced Selling oder Duplicate-Bot-Liquidation.
- Automatische Failover-Moves von selbst.

---

## Wie Änderungen durch den Cluster laufen

PBGui behandelt fehlende Dateien nicht als Delete. Jede wichtige Änderung wird als explizite Operation geschrieben.

Beispiele:

- Speichern oder Aktivieren einer V7-Config schreibt eine Upsert-Operation.
- Setzen von Panic, Graceful Stop oder Take Profit Only über Dashboard oder Run Config schreibt und synchronisiert eine Config-Operation.
- Verschieben eines Bots schreibt eine Move-Operation.
- Stoppen eines Bots schreibt eine Stop-Operation.
- Löschen eines Bots schreibt eine Delete- oder Tombstone-Operation.
- Aktualisieren von `api-keys.json` schreibt eine API-Key-Operation.
- Hinzufügen, Rotieren, Deaktivieren oder Löschen eines CMC-/TradFi-Vault-Eintrags schreibt signierte Credential-Protocol-v2-Operationen und versiegelte Blobs.

Jeder Node vergleicht seine bekannten Operation-Counter mit einem anderen Node. Fehlende Operationen und benötigte Blobs werden übertragen, danach baut der empfangende Node seinen lokalen Desired State neu auf.

Jeder V7-Save speichert einen unveränderlichen, inhaltsadressierten Snapshot, bevor seine Operation veröffentlicht wird. Eine Instanz kann deshalb mehrfach direkt hintereinander gespeichert oder von Host A über Host B sofort nach Host C verschoben werden; jede Operation bleibt übertragbar, während Empfänger nur den neuesten Zielhost und Config-Stand materialisieren.

Dadurch ist Sync wiederholbar und sicher erneut ausführbar.

Lokale Snapshot-Rebuilds und Leser verwenden denselben thread- und prozessübergreifenden History-Lock. Ein Snapshot-Commit prüft den vollständig publizierten Zustand gegen seine Operations-/Checkpoint-Historie, einschließlich Sequenzlücken. Alte Snapshots ohne Commit sowie unterbrochene oder veraltete Veröffentlichungen werden beim nächsten Snapshot-Lesen automatisch neu aufgebaut. Das Operation Log bleibt maßgeblich; diese Wiederherstellung startet keine Bots neu und rotiert keine Credentials.

Credential-Protocol-Upgrades sind Zero-Order. Jeder aktualisierte Prozess haelt
seine eigenen Legacy-CMC-/TradFi-Credentials zuerst ueber einen lokalen
owner-only Shadow-Record verfuegbar, ohne die Legacy-Quelle zu aendern oder zu
publizieren. Gemischte v1/v2-Cluster bleiben passiv in **waiting for upgrade**.
Freeze, Inventur oder Loeschung beginnen erst, wenn jede aktive State-Replica v2
meldet; deaktivierte und entfernte Nodes werden ignoriert. Der letzte v2-Sync
startet den Cutover automatisch, ohne festgelegten letzten Node- oder
Service-Restart.

---

## PB7-/PB8-Bots und Desired State

Für jede PB7- oder PB8-Instanz speichert die jeweilige Runtime-Map im Desired State:

- die aktuelle Config-Version
- ob der Bot laufen oder gestoppt sein soll
- den zugewiesenen Node, der den Bot ausführen darf
- einen Manifest-Hash aller syncbaren Config-JSON-Dateien
- Conflict-Status
- Tombstone-Status für gelöschte Bots

PBRun prüft den Desired State vor jedem Bot-Start.

PBRun startet einen Bot nur, wenn:

- der Bot im Desired State existiert
- er nicht tombstoned ist
- er nicht conflicted ist
- der Desired State `running` sagt
- der zugewiesene Node dem lokalen Node entspricht
- lokale Config-Version und Manifest-Hash zum Desired State passen

Wenn eine Prüfung fehlschlägt, startet PBRun den Bot nicht und PBGui zeigt den Blockiergrund an.

Panic, Graceful Stop und Take Profit Only sind explizite PB7-Config-Änderungen. Cluster Sync verteilt sie wie jedes andere V7-Config-Update. Sie sind keine direkten Exchange-Orders und keine automatischen Panic-Entscheidungen von Cluster Sync.

---

## Bot-Moves und Deletes

Moves sind explizit. Wenn ein Bot von einer VPS auf eine andere verschoben wird, darf die alte VPS ihn nicht mehr starten, nachdem sie die Move-Operation gelernt hat.

Deletes sind explizit. PBGui löscht eine lokale V7-Instanz nie nur deshalb, weil sie in einer Remote-Datei oder Remote-Statusliste fehlt.

Tombstones verhindern, dass alte Configs von stale Nodes wieder eingebracht werden.

---

## Offline-Nodes und Reboots

Eine VPS kann neu starten, auch wenn kein Master online ist.

Boot-Verhalten:

1. Die VPS startet PBGui/PBRun.
2. Cluster Sync versucht kurz, bekannte Peer-Nodes zu erreichen.
3. Wenn Peers erreichbar sind, zieht die VPS fehlende Operationen und baut Desired State neu auf.
4. Wenn kein Peer erreichbar ist, nutzt die VPS ihren lokalen Desired State.
5. PBRun startet nur Bots, die dieser VPS zugewiesen sind.

Stale lokaler State ist nur eine Warnung. PBRun blockiert den Start nicht nur deshalb, weil der lokale Cluster-Zustand alt ist.

Das ist Absicht: Ein Host kann nachts für ein paar Stunden offline sein. Solange es kein automatisches Failover gibt, soll PBGui normale Reboot-Recovery nicht nur wegen stale State verhindern.

### Checkpoints und begrenzte Historie

PBCluster kann alte Operation-Historie durch einen verifizierten Checkpoint plus
einen aktuellen Operation-Tail ersetzen. Cleanup ist standardmäßig deaktiviert.
Unter **Cluster Sync -> Retention** siehst du die clusterweite Policy und den
laufend aktualisierten automatischen Cleanup-Status.

Die Werte in **Retention** und **History Days** sind Entwürfe, bis du **Save
Retention Policy** anklickst. Erlaubt sind 1 bis 3650 Tage; Standard sind sieben
Tage. Die Bestaetigung behaelt die Policy-Generation bei, die zusammen mit
diesen Entwurfswerten angezeigt wurde. Aendert ein anderer Operator die Policy,
waehrend der Dialog offen ist, wird das Speichern abgelehnt und die aktuelle
Policy muss erneut geprueft werden.

Verfügbare Einstellungen:

- **Disabled**: erstellt und prüft Checkpoints, löscht aber nie Historie oder Blobs.
- **Enabled (automatic)**: behält kontinuierlich das konfigurierte Operation-Historienfenster und entfernt unerreichbare Blobs, sobald alle Sicherheitsprüfungen erfüllt sind. Bestehende signierte `oplog`- und `oplog_and_blobs`-Policies gelten beide als dieser automatische Modus.

**Automatic cluster cleanup** ist die primäre Betriebsanzeige. Sie aktualisiert
sich alle fünf Sekunden aus dem persistenten PBCluster-Status, ohne SSH-
Verbindungen zu öffnen oder Cleanup voranzutreiben. Angezeigt werden Phase,
committed Checkpoint und Replica-ACKs, erhaltene und gelöschte Operationen und
Blobs, Blocker und Zeitpunkt der letzten Auswertung. Maintenance läuft nach
Policy-Änderungen und mindestens stündlich. **Run Node Diagnostics** unter
**Advanced node diagnostics** ist optional und berechnet nur die detaillierte
Projektion pro Node.

Die Report-Spalten bedeuten:

- **Projection**: `dry_run` bedeutet, dass die optionale Node-Diagnose nur Kandidaten berechnet und nichts gelöscht hat.
- **Checkpoint**: deterministische Shadow-Checkpoint-ID aus dem aktuell validierten Zustand und der effektiven Policy dieses Nodes.
- **Eligible Ops**: Operation-Dateien, die für das effektive Zeitfenster alt genug sind und höchstens auf der Checkpoint-Baseline liegen.
- **Eligible Size**: gemeinsame Dateigröße dieser löschbaren Operationen; Configs, Credentials, Checkpoints und Blobs sind darin nicht enthalten.
- **Retained Ops**: Operation-Dateien, die im aktuellen Tail erhalten bleiben.
- **Required Blob Set**: Anzahl und Digest der exakten Config-, Secret- und Sealed-Hashes, die Checkpoint und verbleibender Zustand benötigen. Gleiche Digests belegen die Konvergenz der benötigten Blobs auch bei unterschiedlichem lokalem Garbage.
- **Local Garbage Blobs** und **Local Garbage Size**: projizierte lokal gespeicherte unerreichbare Blobs und deren gemeinsame Größe vor dem Cleanup oder die Werte der letzten passenden automatischen GC-Auswertung nach dem Cleanup-Start.
- **Blob GC Projection**: `projected` für die reine Lese-Simulation oder der automatische Blob-GC-Zustand `blocked`, `ready` beziehungsweise `complete`. Die Projektion zeigt außerdem nach Abschluss die bereits gelöschte Blob-Anzahl und Größe.
- **Migration Seal / Error**: lokales Seal-Ergebnis oder Node-Fehler. `not reported` bedeutet, dass der Remote-Preview sein Seal-Ergebnis nicht liefert; das Commit-Protokoll prüft den Seal jeder Replica trotzdem unabhängig.

Die Werte gelten pro Node. Gleiche Zeilen beschreiben normalerweise denselben
replizierten Operation-Satz auf jedem Node und dürfen nicht als unterschiedliche
Cluster-Operationen addiert werden. Eine Operation ist nur eligible, wenn ihr
signierter Zeitstempel älter als der Cutoff ist und ihre Sequenz höchstens auf
der committed Checkpoint-Baseline liegt. Das lokale Dateialter ist bewusst kein
zweites Warte-Gate: Spät beigetretene Replicas enthalten dasselbe signierte
Operation-Alter, während verifizierter Checkpoint und Replica-ACKs die
Löschsicherheit herstellen.
Lokale Garbage-Werte beschreiben die Content-Addressed Stores jedes Nodes und
können sich berechtigt unterscheiden, wenn ein Node zusätzliche verwaiste
Kopien besitzt. Checkpoint-ID, Eligible Ops, Retained Ops und der Required-Blob-
Set-Digest müssen trotzdem auf allen Replicas konvergieren.

**Run Node Diagnostics** projiziert die Blob-Kandidaten aus dem
Shadow-Checkpoint, dem Schutz des aktuellen/vorherigen Checkpoints, einem
simulierten Oplog-Prune mit dem effektiven Zeitfenster, dem verbleibenden
Operation-Tail und aktiven Mailbox-Referenzen. Werte mit Status `projected` sind
daher eine Vorschau; Blocker wie `checkpoint_missing` verhindern weiterhin jede
Löschung. Sobald eine passende automatische GC-Auswertung existiert, zeigt die
Tabelle deren tatsächliche Kandidaten und Status. **Run Node Diagnostics**
verändert oder löscht niemals Daten.

PBCluster prüft nach dem normalen Operation-Sync zusätzlich die Abdeckung der
für die Replica relevanten Blobs. Aktive Master vergleichen validierte
Referenzen aus dem passenden Shadow- oder aktiven/vorherigen Checkpoint, dem
verbliebenen Oplog sowie aktiven Mailboxes und senden nur die auf einem fähigen
Peer fehlenden Blobs. Ein Master mit unvollständigem lokalem Store holt einen
fehlenden Blob außerdem verifiziert von einem anderen Master, bevor er ihn
weiterverteilt. Dadurch werden konvergierte Nodes trotz bereits passender
Operation-Counter repariert. Die Coverage-Abfrage materialisiert keine Configs
und gibt keine Secret-Inhalte preis.

Nach dem Speichern einer aktivierten Policy repliziert PBCluster sie, committed
einen passenden Checkpoint mit Bestätigungen aller aktiven State-Replicas und
wendet Retention automatisch an. Ist eine Replica nicht erreichbar oder schlägt
eine Zustandsprüfung fehl, zeigt der Status **Retention paused**, es wird nichts
gelöscht und Maintenance läuft automatisch weiter, sobald der Cluster wieder
gesund ist. Es gibt kein zeitbasiertes Aktivierungs- oder Stabilitäts-Gate. Alte
unerreichbare Blobs behalten ein technisches Mindestalter von einer Stunde,
damit ein Upload nicht vor seiner referenzierenden Operation gelöscht wird.

Eine Policy-Änderung schreibt eine signierte Cluster-Operation. Ein löschender
Modus umgeht keine Sicherheitsprüfung: Jede aktive State-Replica muss denselben
Checkpoint unabhängig bestätigen, die Credential-Protocol-v2-Migration muss
versiegelt sein und der Checkpoint-Reducer muss dem Full Replay entsprechen. Ein
Policy-Konflikt pausiert jede Löschung automatisch.

Bei `compact v2 reducer basis does not match full replay` müssen die bestehenden
Checkpoint- und Operationsdateien erhalten bleiben. Betroffene ältere Versionen
können nach Empfängeränderungen Abhängigkeiten verschlüsselter Zugangsdaten aus
der kompakten Historie auslassen. Der korrigierte Koordinator erhält diese
Abhängigkeiten und Migrationsbestätigungen; der exakte Vergleich mit der
vollständigen Historie bleibt Pflicht. Die normale Wartung versucht den
Checkpoint-Aufbau erneut. Manuelles Löschen oder erzwungene Aktivierung ist
nicht nötig. Andere Zustandsabweichungen pausieren die Bereinigung weiterhin.

Operationen nach einem Checkpoint sind signiert und an dessen Checkpoint-ID
gebunden. Ein Node hinter gelöschter Historie installiert zuerst den bestätigten
Checkpoint und die benötigten Blobs. Einen divergierenden alten Tail lehnt
PBGui ab, statt ihn zu mergen. Checkpoint-aware Join und Join Existing Cluster
benötigen keine alten Genesis-Oplog-Dateien.

---

## Conflicts

Ein Conflict kann entstehen, wenn zwei Master denselben Bot aus derselben Parent-Version ändern, bevor sie miteinander synchronisiert wurden.

Wenn PBGui einen Conflict erkennt:

- wird die Instanz als conflicted markiert
- PBRun darf sie nicht automatisch starten
- die Cluster-Seite zeigt die konkurrierenden Operationen
- der Benutzer muss die gewinnende Version auswählen oder erstellen
- die Auflösung schreibt eine neue Operation

PBGui nutzt für V7-Instance-Conflicts kein blindes Last-Write-Wins.

---

## Credentials

Cluster Sync verfolgt sowohl Änderungen am Exchange-`api-keys.json` als auch Generationen im Credential Vault.

Der Desired State speichert nur Metadaten wie Serial und Payload-Hash. Der API-Key-Inhalt wird als eingeschränkte Secret-Daten gespeichert und darf nicht in Logs oder im normalen Desired-State-JSON auftauchen.

**Vertrauensgrenze für Exchange-Konten.** Ein VPS, der die Exchange-Schlüssel synchronisiert, erhält die Zugangsdaten aller Exchange-Konten, auch wenn dort kein Bot läuft. Die Instanzzuordnung steuert den Ausführungsort der Bots. Sie begrenzt den Schlüsselerhalt der Replikate nicht. Die Migration auf Protokoll v2 trennt TradFi ab und behält die Exchange-Konten gemeinsam bei. Nimm nur Replikate auf, denen du alle Exchange-Konten anvertrauen kannst. Das Entfernen eines Knotens macht bereits erhaltene Kopien nicht ungültig. Wenn du einem Knoten nicht mehr vertraust, ersetze die betroffenen Schlüssel bei der Börse.

Cluster Sync schreibt `api-keys.json` in die konfigurierten Bot-Verzeichnisse. Ein Host mit ausschliesslich PB8 oder PB9 braucht kein PB7-Verzeichnis. Nach erfolgreicher Synchronisierung entfernt PBCluster die alte Kopie im PBGui-Hauptverzeichnis nur, wenn das lokale Journal ihre Herkunft bestätigt und sie mit allen aktiven PB8/PB9-Kopien bytegenau übereinstimmt. Auch die unbenutzte leere Sperrdatei wird entfernt. Schlägt die Prüfung fehl, bleiben die Dateien erhalten und PBCluster protokolliert eine Warnung. Behandle verbliebene Kopien als vertraulich. Falls ein PB7-Speichervorgang unterbrochen wurde, muss das ursprüngliche PB7-Verzeichnis wieder erreichbar sein, damit die Veröffentlichung fortgesetzt werden kann.

Die Installation von API-Keys auf einem Node nutzt die Sicherheitsstufen der Cluster-Sync-Materialisierung:

- Auf Master-Nodes die vorhandene PB7-Datei sichern, wenn der Inhalt abweicht
- lokale Backups auf VPS-Runnern ueberspringen
- neue Datei schreiben
- Payload verifizieren
- nach erfolgreicher Prüfung eine Credential-Version pro Account freigeben; der lokale PBRun startet gezielt betroffene laufende PB7/PB8-Bots geordnet neu
- deaktivierte Bots gestoppt lassen und keine weiteren Dateien deployen

CMC- und TradFi-Vault-Einträge verwenden nicht den Exchange-API-Key-Blob. Credential Protocol v2 signiert jede Operation und versiegelt jede Secret-Generation für ihre zulässigen Empfänger. CMC nutzt die Audience `cluster` (aktive Master und VPS-Replikas), TradFi die Audience `masters`. Eine VPS kann ein undurchsichtiges TradFi-Envelope validieren, speichern und weiterleiten, ist aber kein Empfänger und kann es nicht entschlüsseln.

Protocol-v1-Peers erhalten keine v2-Credential-Operationen. Credential-Migration und neue Credential-Veröffentlichung warten, bis jede aktive State-Replica Protocol-v2-Crypto-Capability meldet.

CMC-Leases sind Best-Effort-Koordinationsmetadaten und keine Voraussetzung für die Nutzung eines materialisierten Keys. Wenn Authority oder Relay nicht verfügbar sind, läuft die lokale Auswahl mit Soft-Budget weiter. Provider-`429` setzt den betroffenen Key auf Cooldown und wechselt nach Möglichkeit auf einen anderen geeigneten Pool-Key. Importierte, extern verwendete und Shared-Quota-Keys sind zulässige Pool-Mitglieder; Provider-Rotation ist optional.

Wenn sich die aktive Membership ändert, rewrappt PBGui bestehende Secret-Generationen für die neue Empfängermenge. Ein neuer Node darf Credential Capability erst nach Rewrap, Materialisierung der exakten Generation und ACK als aktiv melden. TradFi bleibt dabei master-only.

---

## Cluster-Sync-SSH-Keys

Cluster Sync nutzt dedizierte eingeschränkte SSH-Keys statt normaler Admin-SSH-Keys für reguläre Replikation.

Admin-SSH-Zugangsdaten werden nur für Bootstrap, Key-Installation und Recovery verwendet.

Cluster-Sync-Keys sind so eingeschränkt, dass sie keine normale Shell öffnen und keine beliebigen Kommandos ausführen können. Sie werden mit einem OpenSSH-Forced-Command installiert, der nur Cluster-Sync-Aktionen erlaubt, zum Beispiel State Vector lesen, Operationen senden, Blobs senden und Desired State neu bauen.

Das begrenzt den Schaden, falls ein Cluster-Sync-Key geleakt wird: Der Key soll keinen interaktiven Login, kein Port Forwarding, kein Agent Forwarding und kein uneingeschränktes SFTP erlauben.

---

## VPS-zu-VPS-Firewall-Regeln

Cluster Sync ändert keine Host-Firewall-Regeln. Administratoren müssen den
konfigurierten SSH-Port für jeden aktivierten Peer mit benötigtem Inbound-Zugriff
selbst freigeben, entweder über die Firewall-Steuerung im VPS Manager oder mit
eigenen Firewall-Werkzeugen.

**Repair SSH** und **Repair All SSH** installieren eingeschränkte Cluster-Sync-
Keys, öffnen aber keine Netzwerkports. PBGui lässt alle vorhandenen Firewall-
Regeln unverändert.

---

## Cluster-Seite

Die dedizierte **Cluster Sync**-Seite ist der zentrale Ort zur Überwachung von Cluster Sync.

Die Seite ist in Overview, Setup, Nodes, Credentials, Bot State, Tombstones, Retention und Oplog aufgeteilt. Bot State und Tombstones zeigen PB7 und PB8 in getrennten Tabellen mit einer unabhaengigen Sortierung pro Runtime. Node-Zeilen zeigen, ob `pb8_instances_v1` angeboten wird. Sie aktualisiert lokalen Status, Nodes, Desired State und aktuelle Oplog-Einträge im Hintergrund und ersetzt nur geänderte Karten und Node-Tabellenfelder, statt die ganze Seite neu zu laden.

Der Oplog zeigt die umgekehrte Replay-Reihenfolge des Clusters: neuere Zeitstempel zuerst, bei Gleichstand nach Node (Actor) und dessen numerischer Sequenz geordnet. Die Sequenzzähler verschiedener Nodes sind unabhängig und keine gemeinsame globale Uhr. Die Aktualisierung liest die validierte Operationsliste unter der Historien-Sperre, ohne zusätzlich den vollständigen Zustand neu aufzubauen. Verbliebene Cluster-Daten mit fehlender oder beschädigter Identität werden als Fehler gemeldet, nicht als leere Historie. Credential- und Policy-Eintraege zeigen ihre nicht geheimen IDs in der Target-Spalte. Schlaegt nur die Oplog-Anfrage fehl, werden Status, Nodes und Desired State weiter aktualisiert, waehrend das Historien-Panel den Ausfall meldet.

Die Seite zeigt:

- Cluster-Identität und lokale Node-Identität
- alle materialisierten Nodes und ihre Rollen
- V7 Desired State
- Conflict- und Tombstone-Status
- API-Key-Metadaten, falls vorhanden
- aktuelle lokale Operation-Log-Einträge
- eine explizite Join-Existing-Cluster-Aktion für einen zweiten Master, der einen bestehenden Master outbound erreichen kann
- eine Bootstrap-Preview/Apply-Aktion für bekannte VPS-Nodes und bestehende lokale V7-Configs
- read-only Remote-Hello-Probe-Status für bekannte Cluster-Nodes
- eine explizite Join-&-Sync-Aktion für erreichbare Nodes ohne Cluster-Identität
- eine read-only Preview-Aktion für gejointe Nodes, die Remote-State für Diagnose oder Retry vergleicht
- editierbaren Node-Sync-Modus, SSH-Endpunkt, Remote PBGui Dir und Outbound-Peer-Allowlist
- Disabled-Node-Removal für stale Nodes, die keine PB7- oder PB8-Configs mehr besitzen
- signierte History-Retention-Policy und begrenzte read-only Cleanup-Reports pro Node

Bootstrap schreibt explizite lokale `ADD_NODE`-Operationen für bekannte VPS-Manager-Hosts, `UPSERT_CONFIG`-Operationen für lokale V7-Configs und `UPSERT_PB8_CONFIG`-Operationen für vollständige lokale PB8-Bundles. Apply ist an die in der Preview gezeigte Cluster-Generation gebunden und wird abgelehnt, wenn parallele Cluster-Aktivitaet diese Generation vor der Bestaetigung aendert. Wenn VPS-Monitor-Metadaten verfügbar sind, übernimmt Bootstrap, ob ein bekannter Host Master oder VPS-Runner ist. Fehlende Dateien oder fehlende VPS-Einträge werden nie als Delete interpretiert und die Tombstones beider Runtimes werden dadurch nicht entfernt. Die Probe-Spalte führt, wenn verfügbar, nur ein read-only restricted `hello` aus; sie installiert keine Keys, schreibt keine Remote-Dateien, startet oder stoppt keine Bots und deployed nichts. Die PB8-Spalte bezieht ihre Capability aus der lokalen Runtime oder einem ausdruecklichen PBCluster-/Hello-Handshake; fehlende Evidenz wird als **Unknown** statt **Unsupported** angezeigt.

Wenn Bootstrap fehlschlaegt, wird die Schaltflaeche wieder verfuegbar, sofern der aktuelle Plan ausstehende Operationen enthaelt und Recovery entsperrt ist. Bei einer veralteten Generation muss die Vorschau neu geladen werden.

Der Node-Sync-Modus steuert, welche Nodes PBCluster kontaktieren darf:

- **Disabled** behält den Node in der Cluster-Historie, schließt ihn aber vom Sync aus.
- **Outbound Only** bedeutet, dass der Node kein inbound SSH braucht; er kann trotzdem selbst zu erlaubten Peers synchronisieren.
- **Reachable via SSH** erlaubt zugelassenen Peers, den Node über SSH-Host, SSH-User, SSH-Port und Remote PBGui Dir zu kontaktieren.

Eine explizite Liste **Allowed outbound peers** gilt verbindlich für automatische PBCluster-SSH-Zugriffe, auch auf VPS-Ziele sowie für Capability-Prüfungen, Config-Aktivierung und Checkpoints. Eine explizit leere Liste erlaubt keine ausgehenden Cluster-SSH-Verbindungen. Neue Repliken werden nicht automatisch angehängt; bei eingeschränkter Topologie müssen sie gezielt freigegeben werden. Ohne explizite Liste gelten weiterhin die rollenabhängigen Vorgaben.

Die PB8-/PB9-Bereitschaft kann öffentliche, vom Ursprungsknoten selbst signierte Unterstützungsnachweise über bereits erlaubte Verbindungen erhalten, etwa über eine gemeinsame VPS. Vor einer Veröffentlichung werden der aktuell vertrauenswürdige Mitgliedschaftsschlüssel, Cluster-/Node-Identität und Ablauf erneut geprüft. Zwischenknoten können den Nachweis weder ändern noch seine zweiminütige Gültigkeit verlängern. Fehlende, abgelaufene, negative oder unverifizierbare Nachweise blockieren weiterhin; es gibt keinen SSH-Fallback zu abgewählten Peers. Die Uhren müssen synchronisiert sein, und die erlaubten Routen müssen Nachweise rechtzeitig übertragen. Beim Ausrollen zuerst die gemeinsame Relay-VPS und die Ursprungsknoten aktualisieren, bevor ein eingeschränkter Master diesen Weg benötigt. Ältere Peers behalten direkte Handshakes auf erlaubten Routen, können die neuen Nachweise aber nicht weitergeben. Dadurch entsteht keine zusätzliche SSH-Freigabe.

Der lokale Master erkennt sein eigenes Remote PBGui Dir aus dem laufenden Checkout und speichert es, wenn möglich, relativ zum Home-Verzeichnis. Fehlende lokale SSH-Host-/User-Metadaten werden außerdem aus lokalem Netzwerk und Login-User ergänzt. Prüfe Remote-Node-Metadaten nach Join oder Import trotzdem, besonders wenn eine private VPN-Adresse statt einer öffentlichen Adresse verwendet werden soll.

VPS-Nodes sind nach Bootstrap oder Import haeufig zunaechst **Disabled**-Kandidaten. Nutze fuer Hosts aus dem VPS Manager **Add to Cluster** auf der VPS-Detailseite: Die Aktion fuehrt Reachable-Konfiguration, SSH-Repair, Identity-Probe, Join und abschliessende Synchronisation automatisch aus. Die einzelnen Aktionen **Edit**, **Repair SSH**, **Probe Active Nodes** und **Join & Sync** sind nur fuer Diagnose, eigene Topologieaenderungen oder Recovery noetig.

Wenn ein Node **No Identity** zeigt, schreibt **Join & Sync** die Remote-Cluster-Identität und überschreibt keine abweichende bestehende Identität. Danach pusht PBGui fehlende lokale Operationen, baut den Remote-Cluster-State neu, materialisiert zugewiesene V7-Configs und API-Keys und startet PBRun wieder, wenn der Remote-State aktuell ist. Auf VPS-Runnern stoppt Join vorher PBRun, damit laufende Bots während der Übergangsphase nicht bewertet werden; passivbot-Prozesse bleiben unangetastet. Auf Master-Nodes wird PBRun nicht gestoppt oder gestartet.

Nach dem Eintreffen von Protocol-v2-Operationen materialisiert PBCluster zusätzlich zulässige versiegelte Credentials in den owner-only Vault. Die Materialisierung von Exchange-`api-keys.json` und versiegelten Credentials sind getrennte Schritte.

Um einen neu eingerichteten VPS-Runner einem bestehenden Cluster hinzuzufuegen, lege die VPS unter **System -> VPS Manager** an, richte sie ein und klicke danach auf ihrer Detailseite **Add to Cluster**. PBGui nutzt SSH Host, User, Port und Remote PBGui Dir aus dem VPS Manager, installiert die eingeschraenkten Keys, blockiert fremde oder abweichende Identitaeten, joint den Node und schliesst Synchronisation und Materialisierung ab. Fuer diesen normalen Ablauf sind keine Aktionen auf der Cluster-Sync-Seite erforderlich.

Oeffne **System -> Cluster Sync -> Nodes** danach nur zur Statuskontrolle oder fuer eine eigene Peer-Topologie. Ein VPS-Runner muss nicht manuell zur Peer-Allowlist eines Masters hinzugefuegt werden, damit der Master zu dieser erreichbaren VPS pushen kann, solange die Outbound-Peer-Liste des Masters nicht explizit eingeschraenkt ist.

Die Spalte **Login Key** beschreibt den regulären PBCluster-Sync-Login, nicht das Ergebnis von Join. **Skipped** bedeutet, dass der Node aktuell nicht in der lokalen Outbound-Sync-Topologie liegt, zum Beispiel weil die Sync-Peer-Liste des lokalen Masters diese VPS noch nicht enthält. Es bedeutet nicht, dass Join fehlgeschlagen ist.

Nutze **Join Existing Cluster** auf einem zweiten Master, der vom primären Master nicht inbound erreichbar ist, aber selbst per SSH zum primären Master verbinden kann. Tue das vor Bootstrap, wenn der Master einem bestehenden Cluster beitreten soll. Die Aktion nutzt den VPS-Monitor-SSH-Pool, wenn Key-Login bereits funktioniert, oder fragt per Prompt ein einmaliges SSH-Passwort ab, solange noch keine Keys installiert sind. Sie sucht das Upstream-PBGui-Verzeichnis in derselben Reihenfolge wie der VPS Manager (`remote_pbgui_dir`, `~/software/pbgui`, `~/pbgui`), liest den Upstream-Master, übernimmt dessen `cluster_id` automatisch bei leerem lokalen Oplog, zieht Upstream-Operationen und Blobs, registriert den lokalen Master als `outbound_only` mit erkannten lokalen Pfad/IP/User-Metadaten, installiert den lokalen Cluster-SSH-Key auf dem Upstream-Master und pusht die Registrierungsoperationen zurück. Das SSH-Passwort wird nur für diesen Request verwendet und nicht gespeichert. Wenn diese lokale Installation bereits Cluster-Operationen für einen anderen Cluster hat, verweigert Self-Join das Überschreiben, außer die Recovery-Option ist aktiviert. Recovery archiviert den bisherigen lokalen Cluster-State unter `data/cluster/archives/`, bevor er durch den Upstream-Cluster-State ersetzt wird. Stelle diesen Master nach dem Join nur dann auf **Reachable via SSH**, wenn andere erlaubte Peers SSH zurück zu ihm initiieren sollen.

PBCluster-SSH-Zugriff ist technischer Setup-Status. Beim normalen PBGui-Setup/Update auf einem VPS erzeugt PBGui jetzt automatisch einen dedizierten lokalen PBCluster-SSH-Key und installiert den Public Key des Masters auf dem VPS mit einem Forced Command, das nur `cluster_sync_command.py` ausführen kann. PBCluster nutzt diesen dedizierten Key mit `IdentitiesOnly=yes`; User müssen keine SSH-Keys manuell erzeugen oder kopieren.

VPS-Nodes starten standardmäßig keinen SSH-Fanout zu anderen Peers. Ein Runner-VPS kontaktiert nur explizite `sync_peers`; dadurch entsteht kein versehentliches VPS-zu-VPS-Mesh. Master können weiterhin zu erreichbaren VPS-Nodes pushen, solange ihre Outbound-Peer-Liste nicht explizit eingeschränkt wurde.

Nutze **Edit** an einem Node, um Sync-Modus, SSH-Host/User/Port, Remote PBGui Dir und erlaubte Outbound-Peers zu konfigurieren. Nutze **Repair SSH** für einen einzelnen Node nach Änderungen an dessen Peer-Liste, SSH-Metadaten oder nach einem Node-Update: die Aktion liest den remote PBCluster Public Key, speichert den Fingerprint in den Cluster-Metadaten und installiert die nötigen restricted Keys für den Master und konfigurierte Peer-Quellen. Nutze **Repair All SSH** nach einem größeren Update oder einer Topologieänderung, wenn mehrere aktive erreichbare Nodes einen Key-Refresh brauchen können. Die Aktion führt denselben Repair-Flow für alle aktiven Nodes aus, meldet fehlgeschlagene Nodes, Outbound-Install-Fehler und fehlende Source-Keys, und lässt disabled Nodes sowie inbound-Ziele von outbound-only Nodes unangetastet. Wenn normaler SSH-Key-Login noch nicht verfügbar ist, fragt PBGui für den betroffenen Node das SSH-Passwort ab, wiederholt den Repair nur für diesen Request mit diesem Passwort und speichert es nicht. Nutze **Remove** nur für deaktivierte nicht-lokale Nodes, die keine V7-Configs mehr besitzen; die Aktion schreibt eine `REMOVE_NODE`-Operation und entfernt den Node aus der materialisierten Membership, während die Oplog-Historie erhalten bleibt.

Wenn ein gejointer Node **OK** zeigt, liest die **Preview**-Aktion den Remote-State-Vector und Desired State. Sie vergleicht Actor-Sequenzen, V7-Instance-Metadaten, Tombstones und API-Key-Metadaten mit lokalem State. Zusätzlich berechnet sie, welche lokalen Operationen remote fehlen, welche Remote-Operationsbereiche lokal fehlen und welche Hash-Referenzen eine spätere Write-Phase brauchen würde. Preview ist read-only; es kopiert keine Operationen, Blobs oder Configs.

Im Preview-Fenster ist **Push Missing Ops + Rebuild** eine explizite Retry-/Diagnose-Remote-Write-Aktion. Sie ist nur verfügbar, wenn dem lokalen Node keine Remote-Operationen fehlen. Die Aktion startet einen Backend-Push-Job, sendet aktuelle V7-Config-Blobs, API-Key-Payload-Blobs und API-Key-Secret-Blobs, sendet die lokalen Oplog-Einträge, die dem Remote-State-Vector fehlen, gesammelt in einem Bulk-Upload, meldet lokalen Fortschritt während der Job läuft und führt danach remote `rebuild` aus. Die Fortschrittsanzeige teilt oder verlangsamt den Remote-Sync nicht. Wenn der Remote-Wrapper noch zu alt für Bulk ist, fällt PBGui, wo möglich, auf langsamere Einzel-Uploads zurück.

Wenn Operationen und Config-Blobs synchron sind, zeigt das Preview-Fenster getrennte Karten fuer **V7 Config Materialization Preview** und **PB8 Config Reconciliation Preview**. **Materialize V7 Configs** schreibt zugewiesene, konfliktfreie V7-JSON-Configs nach remote `data/run_v7`. **Reconcile PB8 Configs** gleicht das zugewiesene `data/run_v8`-JSON-Bundle exakt ab, einschliesslich gesicherter Entfernung veralteter Dateien und tombstonter Verzeichnisse. Preview-Aktionen werden beim Schliessen des Fensters und vor dem Laden eines anderen Nodes zurueckgesetzt, damit keine Aktion des vorherigen Nodes verfuegbar bleibt. Beide manuellen Retry-Aktionen verweigern den Lauf, solange Remote-State abweicht oder benoetigte Blobs fehlen beziehungsweise ungueltig sind.

PB8-Live-Configs verwenden getrennte `UPSERT_PB8_CONFIG`- und `DELETE_PB8_INSTANCE`-Operationen, die Desired-State-Maps `pb8_instances` / `pb8_tombstones` und exakte Bundle-Manifeste fuer `data/run_v8`. Ein Peer muss `pb8_instances_v1` melden; bei aktivem PB8-Desired-State werden aeltere Peers blockiert, statt ihnen unverstaendliche Operationen zu senden. Die PB8-Tabelle bietet Start, Stop, Move fuer gestoppte Bots auf faehige Nodes und ein abgesichertes Delete. Jede Aktion ist an die angezeigte Cluster-Generation gebunden; Delete prueft zusaetzlich frische Stopped-Beobachtungen und sichert das aktuelle Bundle. Die Materialisierung benoetigt den lokalen PB8-Checkout und eine aktuelle owner-only PB8-Exchange-Key-Projektion. Sie gleicht das vollstaendige JSON-Bundle atomar ab, sichert entfernte Dateien unter `data/backup/v8` und startet oder stoppt niemals Bots. Nach einer manuellen Materialisierung startet PBRun nur, wenn V7-, PB8- und API-Key-Preview gemeinsam aktuell sind. **Remove** ist nur fuer deaktivierte nicht-lokale Nodes ohne PB7- und PB8-Configs zulaessig.

Das Preview-Fenster zeigt außerdem **API-key Materialization Preview**. **Materialize API Keys** ist die manuelle Retry-Aktion, die `api-keys.json` aus dem replizierten Secret-Blob installiert. Master-Nodes erstellen zuerst ein normales `data/api-keys/`-Backup, wenn eine bestehende Datei abweicht; VPS-Runner ueberspringen lokale Backups. Danach schreibt PBGui atomisch und prueft den finalen Hash.

Die CMC-/TradFi-Vault-Migration ist fortsetzbar und automatisch. Sie inventarisiert alte CMC-/TradFi-Felder, setzt einen signierten Writer Freeze über alle aktiven v2-Replikas, importiert und versiegelt unveränderliche Generationen, wartet auf ACKs der exakten Materialisierung und entfernt danach unveränderte Legacy-Felder mit Backup. CMC-Secrets nicht wieder in `pbgui.ini`, VPS-Inventar oder Automation eintragen und PB7-TradFi-Einträge nicht manuell bearbeiten. Rotation ist für den Abschluss des Cleanups nicht erforderlich.

---

## Was tun, wenn etwas nicht stimmt

Wenn ein Node offline ist:

- SSH-Erreichbarkeit über Cluster- oder VPS-Manager-Seite prüfen.
- Prüfen, ob der Node für Sync aktiviert ist.
- Host, Port, User und Host-Key-Metadaten prüfen.

Wenn ein Bot nicht startet:

- Cluster-Seite öffnen und Blocked-Start-Details prüfen.
- Prüfen, ob der Bot diesem Node zugewiesen ist.
- Auf Conflict- oder Tombstone-State prüfen.
- Prüfen, ob die lokale Config-Version zum Desired State passt.

Wenn ein Conflict erscheint:

- Dateien nicht manuell zwischen Nodes kopieren.
- Konkurrierende Operationen auf der Cluster-Seite prüfen.
- Die korrekte gewinnende Config auswählen oder erstellen.
- PBGui die Resolution-Operation schreiben lassen.

Wenn eine Foreign-Cluster-Warnung erscheint:

- Sync nicht erzwingen.
- Prüfen, ob der Node wirklich zu diesem PBGui-Cluster gehört.
- Remote-Cluster-Identität nur joinen oder zurücksetzen, wenn sicher ist, dass es der richtige Node ist.

Wenn **Repair All SSH** Outbound-Fehler meldet:

- Bei `SSH authentication failed` das angefragte SSH-Passwort für den genannten Node eingeben und aus dem Modal erneut versuchen. Das Passwort ist temporär und wird nicht gespeichert.
- Bei `Remote host is unreachable` die **Reachable via SSH**-Metadaten des Nodes sowie Netzwerk-/Firewall-Zugriff prüfen und danach **Probe Active Nodes** ausführen.
- Bei fehlenden Source-Keys zuerst **Repair SSH** auf dem Source-Node ausführen oder **Repair All SSH** wiederholen, nachdem der Source-Node einen gespeicherten Cluster-SSH-Public-Key hat.
- Nach dem Repair erneut **Probe Active Nodes** ausführen, bevor **Join & Sync** oder Remote-Preview-Aktionen genutzt werden.

---

## Sicherheitsregeln

- Lokale Bot-Verzeichnisse nicht löschen, um einen Delete auszulösen. PBGui verwenden, damit eine Delete-Operation geschrieben wird.
- Kopierte `data/cluster/node_id` Dateien nicht auf einer anderen Installation wiederverwenden.
- `desired_state.json` nicht manuell bearbeiten; die Datei wird aus dem Operation Log generiert.
- Admin-SSH-Zugang für Recovery behalten, auch wenn Cluster-Replikation eingeschränkte Keys verwendet.

## Übernahme nach einem Key-Wechsel

PBCluster verteilt Keys automatisch. Die verifizierte Ankunft der Datei und ein laufender Bot mit der neuen Version sind getrennte Zustände. Unter **System → Cluster Sync** zeigt **Preview** beim jeweiligen Node den automatisch aktualisierten Bereich **Credential adoption**: Key angekommen, Neustart ausstehend/läuft, Warten auf Bot-Start, übernommen, Fehler oder veraltete PBRun-Beobachtung. Ältere Nodes zeigen den Status erst nach Aktualisierung ihres PBGui-Codes und PBRun an.

PBRun verfolgt jede Instanz und jeden konkreten Prozess einzeln, auch wenn mehrere Instanzen denselben Account verwenden. Wiederholte Synchronisation und reine Metadatenänderungen starten unveränderte Bots nicht neu. Ein manueller Neustart nach der verifizierten Key-Ankunft wird erkannt. Ausstehende Änderungen überleben PBRun-Neustarts und unterbrochene Dateischreibvorgänge. Fehlgeschlagene Stops starten keinen zweiten Prozess; fehlgeschlagene Starts bleiben mit Wartezeit erneut ausführbar. Zuerst wird SIGINT gesendet, erst nach begrenzten Wartezeiten folgen TERM und KILL. Die Übernahme bestätigt einen laufenden Ersatzprozess; sie ist keine börsenseitige Prüfung der Zugangsdaten. Geheimnisse und Credential-Fingerprints erscheinen nicht im Status.

Die API-Antworten für Cluster-Status und Desired State berücksichtigen PB9-Instanzen, Tombstones und Konflikte. Ein deaktivierter Knoten mit verbleibender PB9-Zuweisung kann nicht entfernt werden. Native PB9-Bundle-Updates erhalten offene Logdateien; das destruktive Entfernen wartet auf PBRun, ohne andere bereite Abgleiche zu blockieren.
