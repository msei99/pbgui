# PB9 Run

Während eines PB9-Laufzeitupdates warten normale Policy-Speicherungen und
destruktive Änderungen auf Zielprüfung und Updateabschluss. Die Schutzaktionen
**panic**, **graceful_stop** und **tp_only** bleiben verfügbar; **normal** zum
Aufheben des Schutzes wartet auf den Abschluss. Reine PB8-Updates sperren keine
PB9-Bearbeitung. Ausstehende Cluster-Änderungen werden nach Freigabe automatisch
abgeglichen. Ein verwaister Update-Eigentümer wird erst nach Alters- und
Prozessprüfung entfernt; ein Marker ohne Eigentümer blockiert keine Änderungen.

PB9 ist optional und experimentell. Ein PBGui-Update installiert oder startet
PB9 nicht. Aktualisiere vor dem Speichern einer aktivierten PB9-Instanz im
bestehenden Cluster PBGui und die laufenden Cluster-Prozesse aller aktiven
Zustandsreplikate und warte auf deren PB9-Fähigkeitsbestätigung. Das gilt auch
für die Zuweisung zum lokalen Master. Nur PB9-Ausführungshosts benötigen eine
Passivbot-9-Installation. Ältere PBGui-Versionen ohne PB9-Unterstützung können
den gemeinsamen Operationsstrom danach nicht lesen. Die praktische Remote-/
Live-Trading-Abnahme steht noch aus; siehe den im Repository-README verlinkten
PB9-Entwicklungsstand.

Ein Config-Import verwirft zwischengespeicherte Strategiewerte der vorherigen Config. Raw-Änderungen am Konto oder Strategiebaum leeren diesen Cache ebenfalls; andere Raw-Änderungen behalten ihn. Beim Strategiewechsel innerhalb derselben Config bleiben Änderungen erhalten. Deaktivierung und destruktive Änderungen sind mit lokalen Prozessstarts koordiniert.

Unter **PBv9 → Run** verwaltest du PB9-Live-Instanzen. Liste und Editor verwenden dieselbe Oberfläche wie PB7/PB8 Run. PB9 hat einen eigenen Quellbaum, eine eigene Python-Umgebung sowie getrennte Instanz- und Backup-Verzeichnisse.

## Instanz konfigurieren

Die grundlegenden Live-Felder bleiben wie bei PB8 sichtbar. Advanced Settings bündelt die übrigen Live-, Logging- und Monitoring-Felder. PB9 zeigt seine eigenen Feldnamen und Einheiten. Insbesondere ist risk_bootstrap_max_lookback_minutes eine eigenständige Startup-Einstellung und kein Ersatz mit gleicher Bedeutung für den entfernten PB8-PnL-Rückblick.

Long- und Short-JSON verwenden den gemeinsamen Editor. **With global defaults** zeigt die geerbten Seiteneinstellungen; nur geänderte Werte werden zu expliziten Overrides. **Overrides only** zeigt die tatsächlich gespeicherte, sparsame Seitenkonfiguration. Lösche dort eine Eigenschaft, um wieder zu erben. Unveränderte Standardwerte bleiben beim Speichern ausgelassen; vorhandene explizite Werte bleiben erhalten. Die Seitenaktivierung ist immer explizit. Die Ansichtsauswahl bleibt beim Neuladen erhalten.

Ein globaler Wert `risk.total_wallet_exposure_limit_ratio` von `2` gilt beispielsweise für eine Seite ohne dieses Feld. Ein ausdrücklich gesetzter Seitenwert `0` bleibt `0`. Beim Öffnen und unveränderten Speichern eines importierten Entwurfs oder einer gespeicherten Instanz bleibt dieser Unterschied erhalten.

Wähle **Add PB9 Instance**, ein Börsenkonto und bearbeite Strategie, Portfolio, globale Vorgaben sowie Long-/Short-Overrides. Das Formular liest Felddefinitionen und Strategiemetadaten der installierten PB9-Version. Geerbte Seitenwerte bleiben geerbt, bis du ausdrücklich einen Override setzt. Aktiviere die gewünschten Seiten ausdrücklich.

Die Coin-Auswahl verwendet den gemeinsamen PB8-Katalogablauf mit dem nativen PB9-Resolver und vorhandenen lokalen öffentlichen Marktmetadaten. Normale Coins erscheinen einmal unter ihrem Namen; exakte Kennungen unterscheiden tatsächlich mehrdeutige Märkte. Bereits gewählte exakte Kennungen behalten ihre Identität. Apply Filters verwendet dieselbe Filterzuordnung wie PB8. Coin-Overrides sind eingebettete PB9-Patches. Dateibasierte Overrides und externe Konfigurationsverweise werden abgelehnt.

Unter **Coin Overrides** legt `wallet_exposure_limit_ratio` für **Bot Long** oder **Bot Short** das Basislimit (WEL) eines Coins fest. Beispielsweise steht `0.25` für 25 % des Wallet-Guthabens. Das Gesamtlimit der jeweiligen Seite (`risk.total_wallet_exposure_limit_ratio`) bleibt unverändert. HSL-Overrides pro Coin setzen `bot.portfolio.risk.hsl.scope` auf dem Wert `coin` voraus.

**Apply Filters** prüft `minimum_coin_age_days` zum heutigen Stand. Null deaktiviert die Prüfung. Als Nachweis dienen das Listingdatum oder ausreichend alte Kerzendaten. Zu junge Märkte und Märkte ohne Altersnachweis kommen auf die Liste Ignored. Für Long und Short gilt jeweils das eigene Mindestalter.

Der Katalog verwendet die native Standard-Abrechnungswährung der Börse: USDT für die üblichen Börsen und USDC für Hyperliquid/Lighter. Hyperliquid-HIP-3-Namensräume und numerische native Marktkennungen bleiben unterscheidbar.

Save erzeugt eine neue Konfigurationsversion. Bei vorhandenen Instanzen muss die geladene Version noch aktuell sein; konkurrierende Änderungen werden abgelehnt. PBGui speichert Laufzeit, Version, Notiz und Host-Zuordnung in einer privaten Begleitdatei. Die native Konfiguration enthält ausschließlich Passivbot-Felder. Für fortgeschrittene Bearbeitung gibt es Raw JSON.

Unter **Advanced Settings** speichert PBGui geänderte Werte automatisch als Overrides. Unbearbeitete Vorgaben bleiben geerbt. Um eine Vorgabe wieder zu übernehmen, entferne den zugehörigen Schlüssel in **Raw JSON**. Nur beim optionalen Grenzwert `max_realized_drawdown_fraction` gibt es das Kästchen **Explicit value**. Wenn das Loss Gate deaktiviert ist, kannst du den Grenzwert durch Entfernen des Häkchens löschen.

Felder aus der installierten Vorlage oder geladenen Konfiguration ohne eigenes Bedienelement erscheinen unter **Advanced Settings → Additional Parameters**. Unbearbeitete Vorgaben bleiben geerbt. Bearbeitung und Entfernen expliziter Werte erhalten native Datentypen und Vererbung.

## Lokaler Betrieb und Cluster

**Enabled on → disabled** speichert ohne geplanten Trading-Start. Mit Auswahl dieses PBGui-Hosts übernimmt der PBRun-Daemon die Instanz. Voraussetzung sind eine funktionierende separate PB9-Installation, eine aktuelle Rust-Erweiterung, verfügbare Kontozugangsdaten und der laufende PBRun-Dienst. Eine konkurrierende PB7-/PB8-/PB9-Zuordnung desselben Kontos blockiert die Aktivierung. Speichern umgeht diese Startprüfungen nicht.

Starte nach dem PBGui-Update die lokalen Dienste API und PBRun neu, damit sie den neuen Code laden. Die einzelnen Dienste findest du unter **System → PBGUI Services**. Die Neustartanzeige nennt Dienste, die noch mit einer älteren Code-Serial laufen.

**Enabled on** bietet auch beigetretene, erreichbare Cluster-Hosts mit aktuellen PB9-Laufzeit- und Schema-Metadaten an. Vor dem Aktivieren oder Verschieben müssen alle aktiven Zustandsreplikate das PB9-Protokoll bestätigen. Installiere beziehungsweise aktualisiere PBGui und die separate PB9-Laufzeit auf dem Ziel und schließe zuerst Cluster Join ab. Fehlende, alte oder inkompatible Metadaten halten das Ziel gesperrt; die vorhandene automatische Überwachung aktualisiert die Auswahl.

Beim Speichern einer verwalteten Instanz werden eine signierte PB9-Operation und ein unveränderliches Manifest aus nativer Config und Begleitdatei über denselben Cluster-Transport wie bei PB8 veröffentlicht. Die Synchronisierung kann bis zur automatischen Abgleichrunde ausstehen. PBRun prüft Zielknoten, vollständiges Manifest und Version vor dem Start. PB8- und PB9-Zustände bleiben auch bei gleichen Namen getrennt. Bestehende lokale PB9-Instanzen bleiben lokal, bis sie ausdrücklich in den Cluster gespeichert werden. Ein replizierter Name allein darf eine andere lokale Konfiguration nicht ersetzen; die Übernahme muss zu deren genauem Vorgängermanifest passen. Bereits verwaltete Instanzen lassen sich auch bei einem unerreichbaren Peer deaktivieren; eine ausstehende Synchronisierung bestätigt keinen Remote-Stopp.

Backtest ist über den gleichnamigen Editor-Button angebunden. **Strategy Explorer** öffnet die aktuelle ungespeicherte Konfiguration samt Inline-Coin-Overrides für die native PB9-Analyse. Der laufende Bot bleibt unverändert. Eine geänderte Host-Zuordnung kann Trading starten oder stoppen; wähle nur beabsichtigte Konten und Einstellungen.

Zum Verschieben einer bestehenden Instanz wählst du den neuen Host und Save. PBGui veröffentlicht zunächst eine deaktivierte Quellversion über den bestehenden Cluster-Transport, wartet auf den bestätigten Stopp und speichert und aktiviert erst dann das gewünschte Ziel. Das Ziel wird vor der Veröffentlichung erneut geprüft. Kann der Stopp innerhalb von 30 Sekunden nicht bestätigt werden, bleibt die Instanz deaktiviert. Der Editor erhält deinen Entwurf und übernimmt die deaktivierte Versionsnummer, damit du Save erneut versuchen kannst. Ein Remote-Stopp muss genau diese deaktivierte Config-Generation bestätigen. Parallele Speicherungen brechen den Move ab, statt neuere Änderungen zu überschreiben.

## Backups und Logs

Vorherige gespeicherte Versionen werden einschließlich PBGui-Begleitdatei gesichert. Öffne ein Backup als Editor-Entwurf oder stelle es als neue Version wieder her. Wiederherstellungen sind zunächst deaktiviert. Deaktiviere und stoppe die Instanz vor dem Löschen. Bei Remote-Instanzen muss zusätzlich ein frischer PB9-fähiger Snapshot ausdrücklich den gestoppten Zustand melden; alte Cache-Daten erlauben keine Bereinigung. Das gemeinsame Log-Panel folgt dem gespeicherten Ausführungshost. Fehlt dort bei einer aktivierten Remote-Instanz noch das Log, bleibt dieser Host ausgewählt; alte lokale Ausgaben ersetzen es nicht. Deaktivierte Instanzen behalten Zugriff auf lokale Logs und Backups. Bereits erkannte Ziele bleiben bei fehlgeschlagener Cluster-Prüfung sichtbar, aber gesperrt; ihre Verfügbarkeit aktualisiert sich automatisch, ohne deine Auswahl zu ändern. Restart verwendet denselben exakten nativen Prozesstransport wie PB8 und lehnt unbekannte oder gesperrte Remote-Zustände ab. Lokales Speichern erhält den Inode geöffneter stderr-Logs.

Die Liste aktualisiert sich automatisch. Browser-Neuladen erhält Suche, Sortierung und Navigationskontext. Guide öffnet sich über der aktuellen Seite; Information → Help öffnet die vollständige Dokumentation.

## Backtest aus dem Editor

**Backtest** übernimmt die aktuelle, auch ungespeicherte native Konfiguration als privaten Entwurf in die gemeinsame PB9-Backtest-Seite. Die Run-Instanz wird dabei nicht geändert. Details stehen im Guide **PB9 Backtest**.

## Aktuelles PB9-Risikolayout

Für die Ausführung benötigt PBGui das PB9-Risikolayout nach PR #2318. Ältere
PB9-Entwicklungsconfigs bleiben gespeichert und erscheinen als inkompatibel.
Bearbeiten, Speichern, Einreihen, Starten und Fortsetzen in diesem Layout bleiben
gesperrt. Eine deaktivierte, gestoppte Run-Instanz blockiert **Update PB9** nicht;
das Update-Log nennt die unverändert erhaltenen Instanzen. Entfernen ist nicht
nötig. Vor dem Aktivieren eine geprüfte Config im aktuellen nativen Schema
verwenden und erneut backtesten. PBGui stellt keine Risikopolicy stillschweigend
um. Alte Ergebnischarts und Metriken bleiben lesbar; das Starten ihrer alten
Konfiguration ist gesperrt.

HSL und Unstuck liegen je Scope unter `bot.<scope>.risk`, Portfolio-HSL unter
`bot.portfolio.risk.hsl`. Der gemeinsame Speicher für realisierte Verluste wird
unter `bot.portfolio.risk.loss_realization.memory_ema_span_minutes` eingestellt.
Sein Loss-Gate besitzt einen ausdrücklichen `enabled`-Schalter und einen separaten
`max_realized_drawdown_fraction` in `[0, 1)`, der nur bei aktiviertem Gate nötig
ist. Das alte `unstuck.close_fraction` entfällt. Die Einstellungen stehen über
normale GUI-Felder mit nativer Parameterhilfe zur Verfügung.

GPU-Ausführung benötigt eine von der installierten nativen PB9-Prüfung unterstützte
Policy. In diesem Stand erfordern aktives Unstuck oder Loss-Gate CPU, auch bei
Aktivierung über Szenarien oder Coin-Overrides. PBGui lehnt nicht unterstützte
GPU-Anfragen vor Start oder Miete ab und deaktiviert keine Risikoeinstellungen
stillschweigend. Ein Worker für einen anderen PB9-Quellstand kann den Job nicht
ausführen.

Der bestehende PB8-zu-PB9-Konverter verwendet den installierten offiziellen
Konverter und muss dieses aktuelle Layout liefern. Er erzeugt einen ungespeicherten
Entwurf und konvertiert keine bestehenden PB9-Entwicklungsconfigs. Aktualisiere die
separate PB9-Installation, wenn der Editor ein zu altes natives Template meldet.

Kann ein neuer Editor nicht starten, weil die installierte PB9-Laufzeit noch das frühere Risikolayout verwendet, nennt die Metadaten-Fehlermeldung jetzt das erforderliche Update. PB9 wird erst auf deine Anweisung separat aktualisiert; das Öffnen des Editors installiert, migriert oder löscht nichts.

Speicherungen und Forced-Mode-Änderungen versuchen eine zeitlich begrenzte direkte Cluster-Übertragung und fordern bei ausstehender Zustellung sofort die Hintergrundsynchronisierung an. Auch das Löschen einer verwalteten Instanz fordert die Synchronisierung an; das Löschen einer nicht übernommenen lokalen Instanz veröffentlicht keinen Cluster-Tombstone. Die Synchronisierung benötigt weiterhin einen erreichbaren Peer und bestätigt keinen Remote-Stopp.
