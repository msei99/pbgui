# PBv8 Run

Beim Wechsel eines Kontos von PB7 zu PB8 ersetzt ein verifizierter Cluster-Stopp ältere aktivierte PB7-Metadaten auf Remote-Hosts. Ein noch laufender PB7-Prozess blockiert PB8 weiterhin bis zu seinem Ende. Fehlender, inkonsistenter, konfliktbehafteter oder älterer Cluster-Zustand kann den Kontoschutz nicht umgehen. Runtime-Warnungen prüfen das von der installierten Runtime tatsächlich verwendete Rust-Paket; ein neueres doppeltes Modul löst daher nicht irrtümlich **Update PB8** aus.

Speichern bestätigt die lokal gesicherte Config und Cluster-Operation, bevor die SSH-Aktivierung abgeschlossen ist. Activation pending bedeutet, dass das Ziel die Aktivierung noch nicht bestätigt hat; PBCluster kann die Übertragung nach einem API-Neustart fortsetzen. Lokale PB8-Config-Prüfungen nutzen den verwalteten Helper-Prozess erneut.

Antworten zu Backup-Aufbewahrungswerten erhalten während des Ladens eingegebene Werte. Laufende Delete- und Forced-Mode-Aktionen können keinen späteren Dialog schließen. Dynamic-Ignore-Vorschauen aktualisieren sich bei Tag-Änderungen.

Kann die Konfiguration einer bestehenden Instanz nicht geladen werden, zeigt der Editor einen Fehler und sperrt Save. Nach Behebung des Ladefehlers muss der Editor neu geladen werden.

PBv8 Run verwaltet Passivbot-V8-Live-Instanzen. PB7 und PB8 Run verwenden dasselbe Editor-Template; ein Versionsadapter bildet die sichtbaren Felder auf die passenden Config-Pfade und API-Vertraege ab.

## Parameter-Tooltips

Beim Überfahren eines Parameterlabels erscheint die Originalbeschreibung aus der Dokumentation des installierten Passivbot. Der Tooltip nennt die lokale Quelldatei; längere Texte lassen sich scrollen, wenn der Mauszeiger in den Tooltip bewegt wird. Derselbe Parameter erhält in Run, Backtest und Optimize dieselbe Erklärung, auch bei verschachtelten Bounds und Optimizer-Overrides. Die Dokumentation wird lokal geladen, ohne Internetanfrage oder funktionsfähige Rust-Erweiterung. PBGui-eigene Bedienelemente behalten ihre Eingabehinweise; generische Laufzeit-Platzhalter werden ausgeblendet, wenn upstream keine passende Beschreibung vorhanden ist.


## Einstellungen für PB8-Schema 8.4

Die Long/Short-JSON-Felder folgen dem installierten PB8-Schema. Die Preis-EMA-Spannen von Trailing Martingale liegen je Seite unter `strategy.trailing_martingale.entry.ema_span_0` und `ema_span_1`; die unabhängigen Auto-Unstuck-Spannen unter `unstuck.ema_span_0` und `ema_span_1`. PB8 migriert ältere Konfigurationen und ihre Overrides vor dem Speichern.

`live.risk_input_max_attempts` erscheint unter **Additional Parameters**, wenn die installierte Laufzeit dieses Feld liefert (Standard: 10). Es begrenzt fehlgeschlagene Wiederherstellungsversuche für Risikodaten pro Wiederherstellungsphase. Nach Ausschöpfen stoppt der Bot ohne vollständige Neustartschleife; nach erfolgreicher Wiederherstellung wird der normale Handel fortgesetzt. Die HSL-Schwellenwerte bleiben davon unabhängig.


Nur vor PB8 8.6: Unter **Advanced Settings → Modes & Policies** waehlt `live.hsl_engine` zwischen `legacy` (Standard) und dem experimentellen HSL-Modus `revised`. Der Wert gilt erst nach einem Bot-Neustart; `revised` erfordert eine passende Konfiguration und eine aktualisierte PB8-Laufzeit auf dem Zielhost. `live.hsl_unavailable_grace_seconds` bestimmt im Legacy-HSL die ununterbrochene Zeit ohne Signal vor der Notfall-Verlustpruefung (Standard 120 Sekunden; 0 bedeutet sofortige Pruefung). Die Felder erscheinen, wenn die installierte PB8-Laufzeit die Parameter meldet.

## Run-Liste

Die Bestätigungen für Delete sowie **P**, **G**, **T** und **N** lassen sich mit **Escape**, **Cancel** oder **Close** abbrechen, ohne eine Lösch- oder Forced-Mode-Anfrage zu senden. Ein Klick auf den Hintergrund schließt sie nicht. Beim Öffnen erhält der Bestätigungsbutton den Fokus; beim Schließen kehrt der Fokus zur auslösenden Aktion zurück. Nach einem Klick auf den Hintergrund oder Nachrichtentext führt **Tab** zum ersten und **Shift+Tab** zum letzten Dialogelement; die Tastaturnavigation erreicht die Seite hinter der Bestätigung nicht. Wiederholte Auslösungen werden während einer offenen Bestätigung oder laufenden Anfrage ignoriert; eine verspätete Antwort kann keinen neueren Dialog schließen.

Unter **PBv8 -> Run** werden Configs aus `data/run_v8` angezeigt. PB7 und PB8 verwenden dieselbe responsive Run-Listenansicht mit Sidebar-Suche und Statusfiltern. Die Tabelle zeigt die aktive PB8-Strategie, Exchange-User, Zielhost, Config- und laufende Version, Exposure-Uebersicht, bestaetigte Laufzeit-Hosts, Notiz und PBCluster-Sollzustand. Strategy ist sortierbar und Teil der Listensuche.

Die Hauptspalte **Status** kombiniert den veroeffentlichten Sollzustand mit exakten PB8-Prozessbeobachtungen des lokalen Runners und der Remote-Monitore:

- **synced** bedeutet, dass der exakt zugeordnete PB8-Prozess mit der aktuellen Config-Version laeuft.
- **outdated**, **sync needed** und **stop needed** kennzeichnen eine bestaetigte Abweichung zwischen Runtime und Config.
- **blocked** meldet einen konkreten Cluster-Gate- oder PB8-Runtime-Fehler. Nur wenn PBRun meldet, dass die validierte PB8-Runtime nicht bereit ist, zeigt die Run-Liste fuer den betroffenen Host den Hinweis **Open VPS Manager -> Update PB8**. Cluster-Gates und normale Prozess-Exit-Fehler zeigen diesen Update-Hinweis nicht. PBRun versucht den Start nach dem validierten Update erneut.
- **PB8 update required** bedeutet, dass der lokale Master wegen einer fehlgeschlagenen Readiness-Pruefung seiner eigenen PB8-Runtime keine PB8-Config laden kann. Das dauerhafte Banner und die Statuszelle zeigen den exakten sicheren Runtime-Grund und verlinken direkt auf **VPS Manager -> Update PB8**. Ein Fehler in nur einer Config bleibt **config error** und zeigt den eigenen Loader-Grund dieser Config, statt faelschlich ein Runtime-Update anzufordern.
- **collecting** bedeutet, dass noch keine exakte Prozessbeobachtung vorliegt; PBGui behauptet dann nicht, der Bot sei gestoppt.
- **disabled** bedeutet, dass das Ziel deaktiviert ist und kein laufender Prozess gemeldet wurde.
- **conflicted** kennzeichnet konkurrierende Cluster-Operationen, die aufgeloest werden muessen.

Die getrennte Spalte **Desired** zeigt weiterhin die veroeffentlichte Cluster-Anforderung. Der authentifizierte WebSocket aktualisiert beide Ansichten; veraltete REST-Antworten koennen neueren Socket-Status nicht ueberschreiben.

Die Zeilenaktionen **P**, **G** und **T** setzen nach einer expliziten Bestaetigung global `panic`, `graceful_stop` oder `tp_only` fuer Long- und Short-PB8-Positionen. Status zeigt den konfigurierten Globalmodus getrennt von der Prozesssynchronisierung. Sobald eine Seite erzwungen ist, leert **N** beide globalen Modi ueber eine versionsgebundene Bestaetigung; neue Entries koennen erst fortgesetzt werden, nachdem das Ziel die veroeffentlichte Config angewendet hat. Deaktivierte Seiten bleiben deaktiviert, Coin- und HSL-Overrides bleiben unveraendert und bereits ausgefuehrte Panic-Closes koennen nicht rueckgaengig gemacht werden. Jede Aktion verwendet die normale PB8-Bundle-Pipeline: Sie erstellt ein vollstaendiges Backup, erhoeht die Config-Version, validiert Config und Sparse Overrides durch PB8, veroeffentlicht die Cluster-Operation und versucht die sofortige Aktivierung auf dem Zielhost. Der Editor bildet PB8s kanonische Forced-Mode-Werte verlustfrei auf die sichtbaren Selektoren und zurueck ab.

## Erstellen Oder Bearbeiten

Der Editor bietet denselben Arbeitsablauf wie PBv7 Run:

- **User**, **Enabled on**, **Config version** und **Note** verwalten Deployment-Identitaet und PBGui-Metadaten. Wie bei PB7 ist der ausgewaehlte User zugleich der Instanzname; PBGui lehnt eine zweite Live-Instanz oder einen abweichenden Namen fuer denselben Exchange-User ab.
- **strategy_kind** wird aus den Metadaten der installierten PB8-Runtime befuellt und steht am Anfang von **Bot Configuration**. Ein Wechsel ersetzt sofort die aktiven Schluessel unter `bot.long.strategy` und `bot.short.strategy`, stellt beim Zurueckwechseln zuvor bearbeitete Werte wieder her oder laedt fuer eine noch nicht konfigurierte Strategie die Runtime-Defaults. Die Synchronisierung arbeitet in beide Richtungen: Wird in Long- oder Short-JSON genau ein unterstuetzter Strategie-Schluessel eingetragen, aktualisiert PBGui auch `strategy_kind` und die jeweils andere Seite. Aus Runtime-Defaults erzeugte Strategie-Bloecke werden bis zur Bearbeitung rot als **review** markiert.
- Die normalen Felder behalten von User und Enabled on bis zu den Execution-Flags die gewohnte PB7-Reihenfolge.
- Approved-/Ignored-Listen verwenden PB8s offiziellen Marktresolver. Normale Maerkte bleiben kurz; echte Kollisionen wie `CAT` und `1000CAT` werden mit kurzen Labels gezeigt, aber mit PB8s exaktem Exchange-qualifiziertem Identifier gespeichert. Importierte native IDs, CCXT-Symbole und Namespaced-Identifier bleiben unveraendert; ungueltige oder mehrdeutige Werte bleiben zur Korrektur sichtbar.
- **Apply Filters** ist eine explizite Sidebar-Aktion statt einer einmaligen Checkbox. Coin-Filter verwenden weiterhin PBGui-CoinData-Regeln, projizieren jedes aufgeloeste Ergebnis aber auf PB8s kollisionssicheren Marktkatalog; nicht verfuegbare Eintraege werden gemeldet und uebersprungen, waehrend gueltige Listen erhalten bleiben.
- **Apply Filters** prüft `minimum_coin_age_days` zum heutigen Stand. Null deaktiviert die Prüfung. Als Nachweis dienen das Listingdatum oder ausreichend alte Kerzendaten. Zu junge Märkte und Märkte ohne Altersnachweis kommen auf die Liste Ignored.
- `dynamic_ignore` wird deaktiviert als PB7-only Runtime-Funktion angezeigt. PB8s Supervisor ueberwacht die dynamischen PB7-Listendateien nicht; PB8 Run verwendet deshalb die expliziten Listen aus Apply Filters und speichert keinen wirkungslosen Schalter.
- **Coin Overrides** unterstuetzt eingebettete und separate sparse Override-Dateien. Exakte PB8-Marktschluessel bleiben getrennt; referenzierte Dateien werden gemeinsam mit der Config als exaktes Bundle gespeichert.
- Die Coin-Override-Auswahl stammt aus PB8s offizieller Policy fuer die aktive Kombination aus `strategy_kind` und `hsl_signal_mode`. HSL-Felder werden nur im Modus `coin` angeboten. Explizites `false`, Null als Zahl und Default-Werte bleiben sparse Overrides; JSON-`null` ist nur fuer `entry_cooldown.max_duration_minutes` erlaubt; ein fehlender Key bedeutet Vererbung. Beim Save prueft PB8s Runtime-Parser Inline- und referenzierte Datei-Overrides.
- Long-/Short-Exposure und Positionsanzahl werden auf `bot.<side>.risk` abgebildet; die vollstaendigen verschachtelten Side-Configs bleiben als JSON editierbar.
- Die normalen Felder und **Advanced Settings** zeigen alle von der installierten PB8-Runtime gemeldeten Live-, Logging- und Monitoring-Parameter. PB8-spezifische Felder fuer Fees, Order-Churn, WebSocket-Forager, Startup, Logging und Monitoring werden automatisch ausgeblendet, wenn eine aeltere Runtime sie nicht anbietet.
- Backtest-Uebergaben normalisieren alte nullartige Verzeichniswerte wie `None` auf PB8s kanonische Defaults `logging.dir = logs` und `monitor.root_dir = monitor`, damit neue Live-Instanzen nicht in versehentliche `None`-Verzeichnisse schreiben.
- **Advanced Settings** enthaelt fuer `hsl_signal_mode` die PB8-Auswahlwerte `coin`, `pside` und `unified`; der Vorgabewert des installierten Templates bleibt beim Oeffnen und Speichern erhalten.
- Strukturierte Felder, Long-/Short-JSON und Raw JSON werden in beide Richtungen synchronisiert. Numerische Nullwerte, nullable Auto-Werte, unbekannte Runtime-Felder sowie unbekannte verschachtelte oder Top-Level-JSON-Werte bleiben erhalten und werden nicht durch Editor-Defaults ersetzt.
- **Additional Parameters** ist fuer neu eingefuehrte Runtime-Live-Felder ohne eigenes Bedienelement reserviert. Sie bleiben editierbar und werden beim Speichern erhalten.
- PB8.1 besitzt eigene Felder fuer WebSocket-Forager-Candles, `exchange_symbol_unavailable_cooldown_hours`, die vier Order-Replacement-Churn-Gate-Werte und Expert-/Diagnosewerte unter `startup_phase_budgets`. Startup-Budgets beeinflussen nur das Reporting und sind kein Trading Gate. Beim Oeffnen normalisiert PB8 eine v8.0-Config nur im Speicher; die Quelldatei aendert sich erst beim expliziten Save.
- **Raw JSON** bleibt mit den strukturierten Feldern synchron und erhaelt unbekannte Top-Level- und verschachtelte Felder.

Import, Copy, Backtest-Uebergabe, **Strategy Explorer**, Live-Logs und Raw-JSON-Bearbeitung stehen im gleichen Sidebar-Ablauf bereit. PBGui AI kann fuer einen exakten aktiven Bot aus der Run-Liste oder von einer anderen Seite die angebotene Aktion `show_log` ausfuehren; PBGui behaelt die Aktion waehrend der Navigation ueber den Bot-Editor offen und verwendet danach die bereits vorhandene Live-Log-Funktion der Sidebar. Fuer einen aktiven PB8-Bot verwendet **Restart** eine eigene authentifizierte Backend-Aktion auf Basis der persistierten Host-Zuweisung; PBRun startet die gewuenschte Instanz erneut, waehrend der bestehende Log-Stream verbunden bleibt. Fuer gestoppte oder verschobene PB8-Bots ermittelt das Log-Panel den zuletzt beobachteten Host und die Config-Version, versucht diesen Host ueber den vorhandenen authentifizierten Log-Streamer und faellt danach auf mitgesicherte Backup-Logs zurueck. Kein roher Backup-Pfad gelangt in den Browser; der gemeinsame Viewer verwendet einen serverseitig allowlist-validierten PB8-Backup-Bezeichner. Strategy Explorer erhaelt die aktuelle ungespeicherte PB8-Config und alle referenzierten Sparse Overrides ueber einen authentifizierten opaken Draft. Der Import-Dialog bietet durchsuchbare User-Vorschlaege und weist Namen ausserhalb des konfigurierten Exchange-User-Katalogs ab. **Balance Calculator** oeffnet den gemeinsamen Rechner mit der aktuellen ungespeicherten Config; **Calc Balance** berechnet die Empfehlung direkt und kann sie als `balance_override` uebernehmen. Browser-Anfragen verwenden das HttpOnly-PBGui-Session-Cookie; der Editor rendert kein Session-Token.

Waehlt ein neuer Backtest-/Archive-Handoff-Draft einen User mit bereits vorhandener PB8-Run-Config, laedt Save die verbindliche aktuelle Version und fragt vor dem Ersetzen nach. Die Bestaetigung sichert das vorhandene Bundle, erhoeht dessen aktuelle Version und synchronisiert das ausgewaehlte `enabled_on`-Ziel; Abbrechen laesst die bestehende Instanz unveraendert.

Jedes Speichern verwendet PB8s installierte Prepare-/Save-Pipeline. PBGui prueft die erwartete Editor-Version, ersetzt das vollstaendige Config-und-Override-Verzeichnis atomar unter einem prozessuebergreifenden Lock, veroeffentlicht ein unveraenderliches Manifest und haengt eine explizite `UPSERT_PB8_CONFIG`-Operation an. Eine laufende Remote-Zuordnung wird als einzelnes Cluster-Bundle mit einem Transportlimit von drei Sekunden direkt an den Zielhost gesendet; falls diese schnelle Aktivierung nicht abgeschlossen werden kann, bleibt PBCluster der dauerhafte Wiederholungspfad. PBRun prueft PB8-Sollzustand und Config-Signaturen jede Sekunde, damit eine erfolgreiche Materialisierung sofort verarbeitet wird. Falls Operation oder lokale Platzierung fehlschlagen, bleibt das vorherige lokale Bundle erhalten oder wird wiederhergestellt.

## Backups

PBv8 Run verwendet denselben **Backups**-Ablauf wie PBv7. Bevor eine bestehende Instanz ueberschrieben oder geloescht wird, speichert PBGui das vollstaendige vorherige Bundle unter `data/backup/v8`: `config.json`, alle referenzierten Sparse-Override-Dateien und jedes verfuegbare Supervisor- oder PB8-Runtime-Log. Die Retention-Einstellung bestimmt, wie viele Versionen pro Instanz erhalten bleiben.

**Load in editor** erzeugt einen kurzlebigen Draft zur Pruefung und zum normalen Speichern. **Rollback** ist fuer eine bestehende Instanz verfuegbar und verlangt, dass der Bot lokal sowie auf jedem relevanten Remote-Host nachweislich gestoppt ist. Die Aktion sichert das aktuelle Bundle, stellt die gewaehlte `config.json` und alle referenzierten Sparse Overrides wieder her, veroeffentlicht eine neue monotone Cluster-Version und laesst die wiederhergestellte Instanz deaktiviert. Fehlende, stale oder mehrdeutige Runtime-Beobachtungen lehnen den Rollback mit HTTP 409 ab, statt zu raten. Das Loeschen eines Backups betrifft nur dieses unveraenderliche Backup-Bundle.

PBRun ueberwacht PB7 und PB8 mit demselben Controller-Dienst. Ein Neustart dieses Controllers stoppt bereits laufende Bots nicht; nach dem Start uebernimmt er passende Prozesse erneut. Explizites Deaktivieren, Verschieben, Loeschen, Runtime-Profilwechsel und Cluster-Tombstones stoppen den betroffenen Bot weiterhin.

## Zulaessige Hosts

Die Zielauswahl ist fail-closed. Ein Host erscheint nur, wenn eine dieser Quellen seine PB8-Faehigkeit bestaetigt und sein gemeldetes `pb8_config_schema` mindestens so neu wie `config_version` der aktuellen Config ist:

- Der lokale `pb8_runtime_status` ist bereit.
- VPS Manager meldet das Runtime-Profil `pb8` oder `pb7_pb8` und ein erfolgreiches Setup.
- Ein nicht verwalteter Remote-Host meldet ueber frische Host-Metadaten einen `pb8ready`-Wert.

Reine PB7-, nicht bereite, veraltete, schema-inkompatible und unbekannte neue Ziele werden mit HTTP 409 abgelehnt. Eine `v8.1.0`-Config kann zum Beispiel keinen Host verwenden, der nur Schema `v8.0.0` meldet; zuerst muss PB8 auf diesem Host aktualisiert werden. Ein unveraendertes unbekanntes Ziel aus einer aelteren gespeicherten Config darf erhalten bleiben, damit die Config ohne erzwungenen unsicheren Umzug bearbeitet werden kann; fuer ein neues Deployment kann es nicht ausgewaehlt werden.

## Cluster-Rollout

PB8-Live-Operationen verwenden einen getrennten Cluster-Protokoll-Namespace, damit aeltere Nodes sie niemals als PB7-Configs interpretieren koennen. Vor dem ersten PB8-Speichern oder -Loeschen muessen alle aktiven Cluster-State-Replikas auf eine PBGui-Version aktualisiert werden, die `pb8_instances_v1` meldet. Danach muss ein frischer erfolgreicher Cluster-Sync-Lauf abgewartet werden. Bis dahin lehnt die API PB8-Veroeffentlichungen mit HTTP 409 ab.

## Loeschen

Die Instanz vor dem Loeschen stoppen. PBGui prueft ihren exakten lokalen Prozess auch bei deaktiviertem, verschobenem oder momentan nicht startfaehigem Setup. Relevante Remote-Hosts muessen einen explizit gestoppten Zustand aus derselben Snapshot-Generation melden, der hoechstens 90 Sekunden alt ist. Fehlende, veraltete, ungestempelte oder widerspruechliche Beobachtungen fuehren vor Backup, Tombstone oder Verzeichnisentfernung zu HTTP 409. Frische Monitor-Diagnosen machen eine alte Instanzliste nicht aktuell; den naechsten vollstaendigen Instanz-Snapshot abwarten. Nach dem Update muss der Monitor-Dienst den neuen Collector-Code laden, bevor Remote-Loeschungen diese Beobachtungen nutzen koennen.

Loeschen veroeffentlicht `DELETE_PB8_INSTANCE`, bevor das lokale Bundle entfernt wird. PB8-Tombstones sind von PB7-Tombstones getrennt, sodass gleichnamige PB7- und PB8-Instanzen einander nicht beeinflussen. Cluster Sync und PBRun verwenden den Tombstone, um das PB8-Deployment zu stoppen und zu entfernen.

JSON Import fragt vor dem Ersetzen der aktuellen Editorwerte einschliesslich ungespeicherter Aenderungen nach einer Bestaetigung. Abbrechen behaelt den Entwurf und den Importtext bei.

Bei einer Cluster-Sperre beim Speichern unterscheidet die Meldung Verbindungsfehler, veralteten Sync-Status, fehlenden Handshake und ausdrücklich fehlende PB8-Replikationsunterstützung. Nur ausdrücklich fehlende Unterstützung verlangt ein PBGui-Update auf der genannten Replik. Der automatische Cluster-Sync aktualisiert die Bereitschaft; bis zur Bestätigung bleibt das Speichern gesperrt.

Die Run-Liste aktualisiert sich automatisch über ihren authentifizierten WebSocket; in der Sidebar gibt es keinen manuellen Refresh-Button. Such- und Statusfilter bleiben bei Aktualisierungen erhalten.

Suchtext, Statusfilter sowie Sortierspalte und -richtung werden nach einem Browser-Reload im selben Tab wiederhergestellt, getrennt für PB7 und PB8. Dabei werden weiterhin aktuelle Instanzdaten geladen. Gespeichert wird nur nicht geheimer Navigationszustand im Sitzungsspeicher; ist der Browser-Speicher nicht verfügbar, bleiben Filtern und Sortieren ohne Wiederherstellung nach einem Reload nutzbar.

## PB8 8.6: HSL und adaptiver Entry-Cooldown

Beim Auflisten einer gespeicherten alten HSL-Config wird die erwartete native Migrationsablehnung nicht wiederholt protokolliert. Die Quelldatei bleibt unverändert; Migration über den Editor und erneutes Backtesting bleiben vor der Nutzung mit einer Runtime nötig, die das alte Schema ablehnt. Unerwartete Validierungsfehler bleiben im Log sichtbar.

Beim Oeffnen einer gespeicherten HSL-Config vor 8.6 erstellt das installierte PB8-Migrationstool automatisch einen ungespeicherten Entwurf. Die bisherigen Long/Short-JSON-Editoren markieren geaenderte HSL-Zeilen. Raw JSON markiert alle Kompatibilitaetsaenderungen anhand ihrer exakten Parameterpfade, einschliesslich Cooldown-/EMA-Verschiebungen, ergaenzter Defaults und Optimizer-Aenderungen; entfernte Parameter markieren ihre noch vorhandene Elternzeile. Zugehoerige strukturierte GUI-Felder erhalten eine bernsteinfarbene Umrandung. Die Markierungen bleiben beim Bearbeiten erhalten und verschwinden nach erfolgreichem Speichern. Entfernte HSL-Felder werden mit ihren alten Werten direkt unter dem jeweiligen JSON-Editor angezeigt; diese Anzeige ist schreibgeschuetzt und wird nicht in die Config zurueckgespeichert. Unveraenderte Felder bleiben ohne Markierung. Gueltige Neustart-Policies bleiben erhalten. Bei aktivem `threshold` wird `always` oder `never` direkt im Editor ausgewaehlt. Fehlende Portfolio-Werte fuer unified bleiben zur expliziten Eingabe offen. Erst **Save** validiert und speichert. Das HSL-Verhalten hat sich geaendert: vor Live-Nutzung erneut backtesten. Ungueltige Optimizer- oder Override-Referenzen muessen weiterhin korrigiert werden.

Im Modus `unified` muss die Portfolio-Policy unter `bot.hsl` in **Raw JSON** bewusst erstellt und geprueft werden. PBGui uebernimmt keine Side-Policy automatisch. Erforderlich sind `enabled`, `red_threshold`, `ema_span_minutes`, `cooldown_minutes_after_red`, `restart_after_red_policy` (`always` oder `never`) und `panic_close_order_type` (`limit` oder `market`). Die Modi coin und pside verwenden `bot.long.hsl` und `bot.short.hsl`. Entfernte Engine-/Recovery-Felder werden ausgeblendet, wenn die installierte Runtime sie nicht mehr meldet.

HSL-, Entry-Cooldown- und Forager-Parameter werden in den bisherigen Long-/Short-JSON-Editoren bearbeitet. Der adaptive Cooldown verwendet `entry_cooldown.base_duration_minutes`, `min_duration_minutes`, das optionale `max_duration_minutes` sowie `weights_minutes.exposure_ratio` / `adverse_directionality`. Ein unbegrenztes Maximum wird als JSON-`null` eingetragen; ein positives Gewicht erfordert ein endliches Maximum. Der Forager erhaelt `score_weights.unilateralness` und `unilateralness_ema_span_1m`; Gewicht null deaktiviert dessen Score-Beitrag. Unterstuetzte Cooldown-Felder sind auch als typisierte sparse Coin Overrides verfuegbar. Optimizer-Bounds stammen aus der installierten Runtime; PBGui ergaenzt bei aktuellen Metadaten keine entfernten No-Restart-Threshold-Felder mehr.

Der PB8-Logzugriff ermittelt aktuelle und fruehere Host-Zuweisungen unabhaengig vom Laden des Editors und von der nativen Config-Migration. Alte flache Forager-Gewichtspfade werden im Migrationsentwurf in die nativen Punktpfade umgewandelt; die Auswahl fester Parameter bleibt erhalten. Erst explizites Speichern uebernimmt den Entwurf.
