# PB9 Backtest

Bei aktiviertem Seitenkontext erhält die KI bis zu 120 aktuell sichtbare, gegen Zugangsdaten redigierte Zeilen eines offenen Backtest-Logs. Der zugehörige Auftrag bleibt das Ziel. Verzögerte KI-Vergleiche warten bei offenem Log und erhalten die aktuelle Ansicht und Auswahl. Es handelt sich um einen begrenzten Auszug, nicht um das vollständige Log.

Bei Tabellen mit verstellbaren Spalten richtet sich die Breite zunächst nach Überschrift und Inhalt. Weitere Spalten erreichst du durch horizontales Scrollen. Ziehe den rechten Rand einer Spaltenüberschrift, um die Breite selbst festzulegen. PBGui merkt sich die Breite für diese Tabelle in diesem Browser. Ein Doppelklick auf den Rand oder die Eingabetaste am Trenner passt die Breite an Überschrift und sichtbare Inhalte an. Bei fokussiertem Trenner ändern die Pfeiltasten links und rechts die Breite um 10 Pixel, mit Umschalt um einen Pixel. Pos1 setzt die Spalte zurück.

Wähle für einen lokalen PB9-Basistest ein einzelnes Ergebnis und nenne der KI die gespeicherte Optimizer-Config mit den Trainingsdaten. Prüfe vor der Freigabe die train_-Fenster mit reinen Datumsangaben. Bei aktivem Autostart kann die Suite sofort laufen. Holdout und Gesamtzeitraum bleiben ausgeschlossen. Die KI kann alle abgeschlossenen Fenster auswerten und aus dem höchsten Drawdown plus deinem Aufschlag eine gemeinsame Grenze bis zu deinem Höchstwert vorschlagen. Die Optimizer-Einstellungen bleiben unverändert.

Wähle ein lokales PB8- oder PB9-Einzelergebnis für eine Börse außerhalb einer Suite. Beispiel für den Chat „Bilde dieses PB8-Grid in PB9 nach, teste bis zu zwölf lokale Varianten, vergleiche die letzten 60 Tage und speichere die drei ähnlichsten als neue Backtest-Configs.“ PBGui nähert trailing_grid_v7 mit trailing_martingale an. Prüfe Übertragung, Startwerte, Suchbereich und Speicherauftrag. Eine Freigabe erlaubt bis zu 20 CPU-Backtests und bis zu drei neue Configs. Für unbeaufsichtigte Tests muss Autostart aktiv sein. Nach jeder Runde bildet PBGui Zwischenwerte rund um das beste Ergebnis. Ein gestoppter Job beendet weitere Runden. Der Chat muss für die Überwachung bis zu sieben Tage erhalten bleiben.

Beim PB8-Vergleich zählt die mittlere absolute Abweichung der logarithmierten Equity plus die Abweichung am Ende, die doppelte absolute Drawdown-Differenz und die mittlere Renditeabweichung über verfügbare 7, 14, 28, 60 und 90 Tage. Beide Kurven starten am ersten gemeinsamen Tag mit demselben Wert. Bei PB9 zählt das relative logarithmische Wachstum mit doppeltem Abzug für zusätzlichen Drawdown. Du kannst Ausführungen nach Typ und HSL-Auslösungen separat abfragen. Auswahl und Bewertung nutzen dieselben historischen Daten. Live-Bots und Original-Config bleiben unverändert.

Wähle ein einzelnes PB9-Ergebnis außerhalb einer Suite und bitte die KI, 1–12 Änderungen zu testen. Jede Variante kann bis zu zwölf Änderungen an Strategie, Risiko, Einstiegspause und dem EMA-Gate-Modus von Trailing Martingale kombinieren. Prüfe vor der gemeinsamen Freigabe die alten und neuen Werte sowie Warnungen zu Optimizer-Grenzen. Bei aktivem Autostart können die Jobs sofort starten. Bleib in der Queue, damit sich der Vergleich der fertigen Varianten mit dem Original automatisch öffnet. Original und Suchgrenzen bleiben unverändert.

## Ergebnisfilter

Ohne geöffnetes Diagramm nutzt die Ergebnisliste die verfügbare Höhe. Am unteren Rand der sichtbaren Liste kannst du in jeder Zeile horizontal bis zu **Actions** scrollen.

PB9 zeigt beim ersten Laden bereits die erste Ergebnisseite. Bei einer Aktualisierung bleibt die bisherige Tabelle sichtbar, bis die neue Liste vollständig geladen ist.

**Delete Selected** verarbeitet PB9-Ergebnisse in Paketen von bis zu 200 und zeigt den Fortschritt an. Prüfe bei Teilfehlern vor einem neuen Versuch die automatisch aktualisierte Liste.

Öffne unter **Results** den Bereich **Filters** für Zeitraum, Ergebnistyp und Zahlenfilter. Änderungen wirken sofort. **Close** oder **Esc** klappt die Eingaben zu und behält die Filter bei. Die Leiste zeigt aktive Bedingungen an, auch wenn die KI sie gesetzt hat. Ein Klick auf einen Filter entfernt genau diese Bedingung. Bei wenig Platz öffnet **+N more** die vollständige Liste. Auf schmalen Bildschirmen findest du Auswahl und Anheften unter **Actions**.

Gib unter **Results → Filters → Coins** einen Coin ein und wähle einen Vorschlag oder bestätige den vollständigen Namen mit Enter. **HYPE** findet auch Multi-Coin-Ergebnisse mit einem Hash als Namen. Die Großschreibung spielt keine Rolle. **HYPE2** zählt als eigener Coin. Bei mehreren Coins genügt ein Treffer. Alle anderen Filter bleiben aktiv. Entferne einzelne Coins mit × oder lösche alle Filter mit **Reset filters**. Die Auswahl bleibt beim Neuladen im selben Tab erhalten.

Wähle unter **Results → Filters → Show** die Option **Selected only**, um nur markierte Zeilen zu sehen. Hebst du eine Markierung auf, verschwindet die Zeile aus dieser Ansicht. **Liquidated only** nutzt das gespeicherte Liquidationsmerkmal unabhängig von Drawdown und Equity. **All results** hebt diese Einschränkung auf. Die übrigen Filter und die Markierungen bleiben erhalten.

**View Results** in **Queue** oder **Configs** setzt die bisherige Suche und die Filter zurück und zeigt die angeforderte Konfiguration. Markierungen bleiben erhalten. Öffnest du **Results** über die Seitenleiste, bleiben die Filter aktiv.

Mit **Add metric filter** lassen sich bis zu acht Bedingungen per UND kombinieren, etwa **Gain > 5** und **Worst DD Strategy <= 0.25**. Das Metrikmenü folgt den sichtbaren Zahlenspalten; aktive Bedingungen bleiben erhalten, wenn ihre Spalte ausgeblendet wird. Die Werte entsprechen den Rohwerten der Tabelle: Gain ist ein Faktor (5 bedeutet 5×), Drawdown ein Anteil (0.25 bedeutet 25 %). Leere Grenzwerte werden ignoriert; fehlende Messwerte zählen nicht als null.

**Result time** verwendet den Änderungszeitpunkt des Ergebnisses, nicht die Start-/Enddaten seines Backtests. Wähle die letzten 24 Stunden, 2 oder 7 Tage oder einschließlich geltende **From/To**-Kalendertage. Gleitende Zeitfenster aktualisieren sich automatisch. **Scope** erkennt Trainingsfenster, Holdout oder Combined/Full Range anhand von Bezeichnung, Name und Pfad; die tatsächliche Trainingsrolle wird damit nicht unabhängig geprüft. Der Zähler zeigt passende Ergebnisse. **Select All**, **Compare** und **Add to Archive** verwenden die sichtbaren Zeilen. **Reset filters** löscht Grenzwerte, Datumsbereich, Scope, Config und Namenssuche; die PB-Version bleibt erhalten. Die Filter überstehen Neuladen im aktuellen Browser-Tab und bleiben für ausdrückliche Loop-/Vergleichsziele getrennt.

Die interne KI kann Zahlen- und Zeitfilter gemeinsam setzen und erhält eine kompakte Bestätigung mit angewendetem Zustand und Treffer-/Ladezahl. Dynamisch erzeugte Eingabefelder muss sie dafür nicht einzeln suchen. Nicht genannte Filter, Auswahl und Navigation bleiben erhalten.

Ändern sich gemeinsame OHLCV-Dateien während der nativen Vorbereitung, wiederholt PBGui nur diese Vorbereitung automatisch bis zu dreimal, nach 1, 2 und 4 Sekunden. Das Job-Log zeigt jeden Versuch. Fertige Szenarien bleiben erhalten und die native Konsistenzprüfung bleibt aktiv. Bei dauernden Änderungen endet der Job weiterhin mit einem ausdrücklichen Datenänderungsfehler; andere Fehler und Abbrüche werden nicht wiederholt.

Der Queue-Status aktualisiert sich automatisch bei Änderungen an den Jobdateien.
Laufende Jobs und Startfreigaben verwenden weiterhin aktuelle native Prozessnachweise.
Fehlende Dateiereignisse führen zu vollständigen Dateiprüfungen. Ein automatischer
Abgleich spätestens alle 30 Sekunden erkennt auch externe Änderungen ohne Ereignis.
Die aktuelle Ansicht und Auswahl bleiben erhalten.

## Explizite Release-Migration

**V9** bei gespeicherten PB8-Konfigurationen/Ergebnissen zeigt die Vorschau des
offiziellen Konverters. **Migrate** bei einer gespeicherten PB9-Konfiguration
konvertiert ältere Distanzfelder auf `threshold_base`, `retracement_base`,
`offset_base` und die additiven Slopes des Releases. Die Quelldatei bleibt
unverändert; nach Annahme des Berichts öffnet sich ein privater ungespeicherter
Entwurf. Benötigt ein aktives v8-Verlustlimit eine neue Gedächtnispolitik, wird
die EMA-Spanne in Minuten ausdrücklich gewählt und das gemeinsame abklingende
Verlustgedächtnis separat bestätigt. Abbrechen verändert weder Quellen noch
Warteschlangen. Alle Warnungen prüfen, erneut backtesten und einen neuen
Optimizer-Lauf starten. Alte Checkpoints können die Formeländerung nicht
überspringen. Live-Instanzen müssen vor dem Laufzeitupdate als geprüfte Kopien
migriert werden.

Ein Neuladen stellt Migrationsquelle und numerischen Gedächtnisentwurf wieder
her, fordert aber eine neue Vorschau und ausdrückliche Bestätigung an. Es wird
nichts automatisch gespeichert oder gestartet; Cancel verwirft diesen Zustand.

Raw-JSON- und Formularänderungen werden in Bearbeitungsreihenfolge zusammengeführt, auch beim sofortigen Speichern. Unvollständiges JSON blockiert Save, ohne ausstehende Formularänderungen zu verwerfen.

Coin-Auswahl und Apply Filters verwenden die PB8-Katalog- und Filterlogik mit
dem nativen PB9-Resolver. Normale Coins erscheinen einmal unter ihrem Namen;
exakte Kennungen bleiben für mehrdeutige Märkte und bestehende exakte Auswahlen
erhalten. Die Auswahl liest nur vorhandene lokale öffentliche Marktmetadaten.

**Apply Filters** prüft `minimum_coin_age_days` zum Enddatum der Basiskonfiguration (UTC), höchstens bis heute. Null deaktiviert die Prüfung. Als Nachweis dienen das Listingdatum oder ausreichend alte Kerzendaten. Zu junge Märkte und Märkte ohne Altersnachweis kommen auf die Liste Ignored. Ein Coin muss auf mindestens einer ausgewählten Börse alle Filter erfüllen. Für Long und Short gilt jeweils das eigene Mindestalter.

Die Exchange-Auswahl zeigt alle von den installierten PB9-Konnektoren und CCXT unterstützten Börsen für historische Daten. Das Template legt nur die Vorauswahl fest. Suite Mode und Coin Sources verwenden denselben Katalog.

Öffne **PBv9 → Backtest** oder wähle **Backtest** im PB9-Run-Editor. Dabei wird die aktuelle, auch ungespeicherte native Konfiguration als privater Entwurf mit zehn Minuten Gültigkeit übernommen. Die gemeinsame PB8-Backtest-Seite verwendet getrennte PB9-Verzeichnisse für Konfigurationen, Warteschlange und Ergebnisse.

## Konfigurieren und einreihen

Beim Öffnen aus **AI Loops Results** führt **Back to AI Loop** zum ursprünglichen Loop, zur gewählten Runde und zum Berichtstab zurück. Der Rückweg bleibt beim Wechsel zwischen Backtest-Ansichten und nach Neuladen des Browsers erhalten. Bei gewöhnlichen Backtest-Aufrufen erscheint der Knopf nicht.

Der Editor folgt dem PB8-Aufbau: Börsen/Name/Zeitraum, Zeilen für Guthaben und Gebühren, OHLCV-Einstellungen, Quellen-Zuordnungen, **Coins & Filters**, **Coin Overrides**, **Suite Mode** und anschließend **Long** und **Short** nebeneinander. Die üblichen Zahlenfelder verwenden die gemeinsamen Plus-/Minus-Schaltflächen. Die Felder behalten ihre nativen PB9-Namen. Zusätzliche native Einstellungen stehen unter **Advanced Settings**.

Coin-Auswahl, Filter, Quellen-Chips, Market-Settings-Overrides und Suite-Editor verwenden die bestehenden Backtest-Komponenten. Apply Filters schreibt die eigenen Approved-/Ignored-Listen jeder PB9-Seite. Suite Mode verwendet native PB9-Parameterpfade und speichert die Aggregation als `backtest.reducer`. Die Börsenauswahl stammt aus der installierten nativen Vorlage und dem aktuellen Dokument.

Unter **Coin Overrides** legt `wallet_exposure_limit_ratio` für **Bot Long** oder **Bot Short** das Basislimit (WEL) eines Coins fest. Beispielsweise steht `0.25` für 25 % des Wallet-Guthabens. Das Gesamtlimit der jeweiligen Seite (`risk.total_wallet_exposure_limit_ratio`) bleibt unverändert. HSL-Overrides pro Coin setzen `bot.portfolio.risk.hsl.scope` auf dem Wert `coin` voraus.

Jede Seite zeigt zunächst **Full Config JSON** einschließlich geerbter Vorgaben. Änderungen erzeugen nur die tatsächlich geänderten Seiten-Overrides. **Overrides only** zeigt eigene Werte; lösche dort einen Override, um wieder zu erben.

Unter **Advanced Settings** speichert PBGui geänderte Werte automatisch als Overrides. Unbearbeitete Vorgaben bleiben geerbt. Um eine Vorgabe wieder zu übernehmen, entferne den zugehörigen Schlüssel in **Raw JSON**. Nur beim optionalen Grenzwert `max_realized_drawdown_fraction` gibt es das Kästchen **Explicit value**. Wenn das Loss Gate deaktiviert ist, kannst du den Grenzwert durch Entfernen des Häkchens löschen.

Offene Abschnitte und JSON-Ansichten bleiben nach Neuladen erhalten. Ungespeicherte Entwürfe werden geschützt im jeweiligen Browser-Tab wiederhergestellt; Felder mit Zugangsdaten werden dabei abgelehnt. Die Run-Instanz wird durch die Übergabe nicht geändert.

**Additional Parameters** direkt vor Raw JSON verwendet den PB8-Fallback für jeden Backtest-Schlüssel ohne eigenes Bedienelement. Er berücksichtigt Vorgaben der installierten Vorlage/des Feldregisters sowie zusätzliche Schlüssel der geladenen Konfiguration und bietet passende Zahlen-, Checkbox-, Text-, Null- und JSON-Felder. Vorgaben bleiben bis zur Bearbeitung geerbt; vorhandene Werte und Datentypen bleiben erhalten. Neue Bot-/Logging-Parameter erscheinen unter Advanced Settings, auch wenn das Feldregister noch keinen Eintrag hat. Ungültiges JSON blockiert Save und Queue. Das schreibgeschützte `base_dir` folgt dem Konfigurationsnamen; PB9-Aufträge erhalten getrennte verwaltete Ergebnisverzeichnisse. Welche Parameter gültig sind, entscheidet weiterhin die installierte native PB9-Version.

**Add to Run** übernimmt das aktuelle Formular einschließlich ungespeicherter Änderungen, Filter und Notizen in einen deaktivierten PB9-Run-Entwurf. Dabei wird keine Instanz gespeichert oder gestartet.

**Save** speichert die native Konfiguration. **Save & Queue** erzeugt einen unveränderlichen Snapshot des aktuellen Formulars mit Schema, Paketversion, Quell-Commit und Snapshot-Hash. Vorhandene Konfigurationen benötigen die beim Öffnen geladene Revision. Bei Konflikten erneut öffnen oder einen anderen Namen wählen. Browser-Neuladen erhält den Entwurf oder die geöffnete gespeicherte Konfiguration.

## Ausführen und prüfen

Ergebnislisten erscheinen schrittweise und laden die übrigen Seiten automatisch. Gültige Zusammenfassungen bleiben über PBGui-Releases erhalten; geänderte Ergebnisdateien werden erneut geprüft. Bei kaltem Cache begrenzt jede Seite die komprimierten Kurvendaten, ohne die angezeigten Werte zu ändern. Vollständige Diagramme werden beim Öffnen geladen.

Gemeinsame Backtest-Slots gehören zur aktuellen PBGui-Installation. Backtests einer getrennten Installation wie `pbgui-share` belegen deren Slots nicht, auch wenn beide dasselbe Passivbot-Verzeichnis verwenden.

Öffne **Strategy Explorer** im Editor, um ungespeicherte Einstellungen zu prüfen. Wähle unter **Results** ein PB9-Ergebnis und dann **Strategy Explorer → Compare**, um die gespeicherten Fills eines Marktes mit einem neuen nativen Replay zu vergleichen. Native KI-Vorschläge und AI Loops sind unter **PBv9 → Optimize** verfügbar. **Optimize from Result** öffnet wie bei PB8 einen nativen Entwurf unter **PBv9 → Optimize**. Noch nicht angebundene Werkzeuge werden ausgeblendet und leiten native Konfigurationen nicht an PB7-/PB8-Handler weiter. Editor, manuelle Warteschlange, Ergebnisdiagramme und versionsübergreifendes Compare sind verfügbar.

### Videobeispiel

In [Inside Passivbot 9 ab 13:03](https://youtu.be/2sTH_vQIc_g?t=783) handeln EMA Anchor und Trailing Martingale auf denselben historischen HYPE-Kursen von Bybit. Der [Holdout-Vergleich ab 15:13](https://youtu.be/2sTH_vQIc_g?t=913) zeigt, warum sich ein separater Test mit Daten lohnt, die beim Training ausgespart wurden. Im YouTube-Player kannst du unter **Einstellungen → Audiotrack** die deutsche Tonspur wählen.

### Optimize Preset aus einem Ergebnis

Existiert ein Preset-Name bereits, behält PB9 die vorhandene Config und erstellt eine nummerierte Kopie wie `_2` oder `_3`. Der Zusatz bleibt innerhalb der Namensgrenze von 64 Zeichen. Der angezeigte Name, **Create & Queue** und **Open Optimize** verwenden den tatsächlich gespeicherten Kopienamen. Andere Speicherfehler bleiben sichtbar und erzeugen keine weiteren Kopien.

**Only adjust parameters near optimize bounds** wählt Werte in den ersten oder letzten **10% ihrer ursprünglichen Bound-Spanne** aus. Dieser Filter ist unabhängig von **Bounds window (%)**: Der Regler legt das neue Fenster um den jeweiligen Ergebniswert fest, begrenzt durch die bisherigen Bounds und unter Beachtung der Schrittweite. Beispiel: `0.15` innerhalb von `[0, 2]` liegt nahe am unteren Rand; ein 20%-Fenster ergibt vor einer Risikoanpassung `[0.12, 0.18]`. Der Randfilter begrenzt auch Risikoanpassungen. Entferne das Häkchen, um die übrigen geeigneten variablen Bounds einzubeziehen. Feste Bounds bleiben fest; die Vorschau zeigt nur tatsächlich veränderte Bounds.

Wähle ein PB9-Ergebnis und **Optimize Preset**. Der gemeinsame Builder verwendet native PB9-Kennzahlen und Bounds einschließlich Global-/Portfolio-Regeln und geerbter Seitenwerte. Wähle Ziel, Namen, Bounds-Fenster und bei Bedarf eine Risikoanpassung. **Only adjust parameters near optimize bounds** ist anfangs aktiviert. Die Vorschau aktualisiert sich automatisch und wiederholt vorübergehend wegen belegter Helferplätze abgelehnte Anfragen, solange der Builder geöffnet ist; Validierungsfehler bleiben sichtbar. Geerbte Werte dienen der Berechnung, ohne die gespeicherte Bot-Regelstruktur mit Standardwerten aufzufüllen. Fehlen Optimizer-Einstellungen im Ergebnis, stammen sie aus dem installierten nativen Optimizer-Template. Originale Ergebnisdateien bleiben unverändert.

Beim Verfeinern bleiben vorhandene Local-/Vast-Ausführung, Iterationslimit, GPU-Einstellungen, Stagnation und Training-/Holdout-Metadaten erhalten. Das neue Preset startet mit dem ausgewählten Kandidaten statt mit dem alten Checkpoint. Ein geändertes Bounds-Fenster setzt die Ausführungseinstellungen nicht zurück.

Bei Cloud-Kandidaten stammen der ursprüngliche Trainingsplan und die Stoppregeln aus dem geprüften gespeicherten Auftrag. Ältere Backtests ohne diesen Verweis können sie anhand eines exakt und eindeutig passenden Optimizer-Ergebnisses wiederherstellen. Beschädigte oder mehrdeutige Verweise verhindern das Verfeinern mit einer Erklärung. Gemeinsame Mietvorgaben einschließlich des aktuellen Budgets werden nicht durch die alten Mietdaten ersetzt.

Vorschauprüfungen laufen nacheinander; überholte Eingaben werden übersprungen. Create wartet auf eine laufende Vorschau und anschließend bei vorübergehend belegten nativen Prüfplätzen automatisch bis zu 20 Sekunden. Schließen beendet ausstehende Wiederholungen. Speichern und Einreihen werden nicht automatisch wiederholt.

**Create Optimize Preset** speichert eine neue native Optimizer-Konfiguration und öffnet deren PB9-Seed-Entwurf. Bereits vorhandene PB9-Namen werden abgelehnt; wähle einen neuen Namen, statt die bestehende Konfiguration zu überschreiben. **Create & Queue** speichert und reiht die neue Konfiguration ausdrücklich in die PB9-Optimizer-Queue ein; deren normale Autostart-Regel gilt weiterhin. Schließen vor Abschluss der Erstellung bricht die ausstehende UI-Aktion ab. Quellergebnis, Ziel und aktuelle Eingaben bleiben nach Browser-Neuladen erhalten. Ist das Ergebnis nicht mehr verfügbar, zeigt die Vorschau den Fehler. **Back to Results** kehrt zur ursprünglichen Auswahl zurück.

Filter und Notizen bleiben beim Speichern, bei Entwürfen, Migration und Wiederverwenden eines Ergebnisses erhalten. Die native Ausführung erhält keine GUI-Metadaten. Save & Queue verhindert doppelte Klicks und verwendet bei einer Wiederholung nach unklarer Serverantwort dieselbe Auftragskennung.

**Balance Calculator** und **Calc Balance** verwenden den gemeinsamen Rechner mit aktiven nativen Seiten, geerbten Risikowerten und Einstiegsmenge. Diese Analysewerte werden niemals als Bot-Konfiguration gespeichert.

Stop erscheint als **stopped**. Restart erzeugt aus dem eingefrorenen Snapshot einen neuen Auftrag mit eigenem Ergebnisverzeichnis; der vorherige Lauf bleibt erhalten. Beim Löschen einer Konfiguration wird **Also delete results** berücksichtigt; ausgewählte Daten landen im verwalteten Papierkorb. Queue-Cleanup entfernt den privaten Workspace, folgt keinen Marktdaten-Links und behält Ergebnisse.

Öffne **Queue** und nutze Start in der jeweiligen Zeile oder aktiviere **Autostart** unter **Settings** und wähle **Backtest CPU Slots**. PB9 speichert seine Queue-Einstellungen getrennt; standardmäßig ist Autostart aus und das Limit beträgt einen Slot. Automatisch startet der älteste Eintrag zuerst. Laufende PB7-/PB8-/PB9-Backtests teilen sich die Kapazität. Autostart auszuschalten oder das Limit zu senken verhindert weitere Starts, ohne laufende Jobs zu stoppen. Änderungen erscheinen automatisch in offenen Tabs; ungespeicherte Dialogeingaben bleiben erhalten. PB9 benötigt eine getrennte installierte Runtime, unveränderte Quellen und eine dazu passende Rust-Erweiterung. Geänderte Quellen oder Queue-Snapshots werden abgelehnt; reihe dann bewusst einen neuen Auftrag ein. Backtest und Optimize laufen wie PB8 im konfigurierten PB9-Verzeichnis und teilen dessen dauerhaften Ordner `caches/`. Queue-Cleanup entfernt diesen Cache nicht. Der Backtest läuft unabhängig und übersteht API-Neustarts. Beim API-Ende werden nur deren Controller beendet, nicht der native Auftrag.

Stop/Restart betreffen ausschließlich den zugehörigen verwalteten Prozess. Das gemeinsame Logfenster zeigt dessen Ausgabe. Nach Abschluss findest du unter **Results** native Kennzahlen, Fills und Balance-/Equity-Charts. Die Anzeige übersetzt PB9-NPZ-Zeitstempel nach UTC und interpretiert sie nicht als PB8-Minutenindizes. **Backtest** aus einem Ergebnis öffnet dessen ursprüngliche Konfiguration für einen bewusst neu eingerichteten Lauf, nicht stillschweigend den aktuellen gespeicherten Stand. Jedes erfolgreiche Ergebnis behält eine private Kopie seines ursprünglichen Snapshots samt Herkunftsnachweis auch nach dem Leeren der Warteschlange. Fehlende native Balance-Werte bleiben Lücken im Chart. Ergebnisfilter, Auswahl und geöffnete Chart-Ansichten bleiben beim Neuladen erhalten.

Wenn du ein PB9-Ergebnis auswählst und auf **Backtest** klickst, schlägt der Editor den ursprünglichen Konfigurationsnamen mit dem Zusatz `_rerun` vor. Ist der Name belegt, nummeriert PBGui ab `_rerun_2` weiter. Du kannst den Namen vor dem Speichern der Kopie ändern.

Der Equity-Leser begrenzt die entpackten Spalten für Zeitstempel, USD-Balance und USD-Equity zusammen auf 256 MiB. Ungenutzte native BTC-, Cash- und Strategiespalten zählen nicht zu diesem Anzeigebudget. Lange gültige Ergebnisse, die wegen dieser Zusatzspalten an der früheren Gesamtdateigrenze scheiterten, können nach dem PBGui-Update aus den vorhandenen Dateien erscheinen. Dafür sind weder ein neuer Backtest noch das Leeren des Ergebnisindex nötig. Fehlerhafte oder zu große angeforderte Arrays werden weiterhin abgelehnt.

Diese Anbindung unterstützt lokale native PB9-Aufträge mit optionalem Queue-Autostart. VPS-Ausführung bleibt nicht verfügbar. Native Optimierung verwendet die gemeinsame Optimize-Seite; die Voraussetzungen für Cloud-Ausführung stehen im Optimize-Guide. Ein Backtest startet keinen Live-Trading-Bot.

Unter **Results** funktionieren PB9-Aktionen auch mit Versionsfilter **All**, wenn
die ausgewählten Zeilen zu PB9 gehören. Wähle ein Ergebnis für **Add to Run**,
**Backtest**, **Optimize from Result** oder eines der Balance-Werkzeuge.
**Add to Run** öffnet einen ungespeicherten, deaktivierten PB9-Run-Entwurf und
startet keinen Handel. Bei gemischten Versionen bleiben **Compare** und
**Delete Selected** verfügbar. Neue PB9-Ergebnis-Hüllen und ältere flache Configs
verwenden denselben Metadaten- und Config-Leser, auch im Archiv. Anzeige und
Übergaben schreiben keine Ergebnisdateien um.
Ergebnisse werden automatisch in Seiten mit höchstens 100 Einträgen geladen.
Dadurch bleiben native Aktionen nutzbar, während Ergebnisse einer anderen
Version noch laden. Filterwechsel und Navigation brechen überholte Anfragen ab;
verspätete Antworten können die aktuelle Ansicht nicht ersetzen.
Große Tabellen werden gebündelt ergänzt, während der Ladezähler weiterläuft.
Geöffnete Diagramme und Auswahl bleiben erhalten. Vorübergehend fehlgeschlagene
Seitenanfragen werden automatisch bis zu zweimal wiederholt; Konfigurationsfehler
werden sofort gemeldet.

## Mit einem PB8-Backtest beginnen

Wähle unter **PBv8 → Backtest** bei einer gespeicherten Konfiguration oder einem lokalen Ergebnis **V9 — Open as PB9 Backtest**. PBGui nutzt den offiziellen Konverter deiner installierten PB9-Laufzeit und zeigt vor der Übernahme alle Best-effort-Änderungen und Warnungen. Risiko-Speicher und Metrikformeln können anders abgeleitet werden; teste das Ergebnis neu. PB8-Dateien werden nicht überschrieben und es startet kein Job automatisch.

Nach **Open PB9 draft** zeigt der native Editor den Migrationsbericht, Zeitraum, Kontostand und die migrierten Einstellungen. Der private Entwurf gehört zu deiner Anmeldung und läuft nach zehn Minuten ab; speichere ihn rechtzeitig. Ein Neuladen stellt den noch gültigen Entwurf wieder her. Unterstützt werden die PB8-Schemas `v8.0.0`, `v8.1.0` und `v8.6.0`. Lokale JSON-Overrides werden eingebettet; externe Verweise und alte Coin-Flags müssen vor der Konvertierung aufgelöst werden.

## OHLCV-Datenquelle

Der Editor verwendet dasselbe Feld **ohlcv_source_dir** und denselben Button **PBGui Data** wie PB7/PB8. Neue PB9-Backtests und Entwürfe aus Run verwenden standardmäßig das gemeinsame PBGui-OHLCV-Verzeichnis. Gespeicherte und importierte Konfigurationen behalten ihre gewählte Quelle. Leere das Feld für die eigene Candle-Verwaltung von Passivbot oder gib ein anderes Quellverzeichnis ein. Die Auswahl wird in Konfiguration und unveränderlichem Queue-Snapshot gespeichert; der Start ersetzt sie nicht stillschweigend. Die getrennte Einstellung **offline** steht unter **Additional Parameters**. Ein Wechsel der Quelle ändert den Offline-Modus nicht automatisch.

PB9 liest bestehende PBGui-Candles direkt. Fehlt beim Offline-Start die markets.json einer Börse, prüft PBGui die lokalen Daten aus Coin Data und legt die Datei einmalig im PB9-Cache an. Vorhandene Dateien bleiben unverändert. PB9 prüft weiterhin Marktkennungen, Listing-Metadaten und Abdeckung. Zum Anlegen der Datei sind weder ein Netzwerkzugriff noch Links zu anderen Installationen nötig.

Fehlen Offline-Marktmetadaten, bleibt der Job mit einer konkreten Meldung in der Warteschlange. Aktualisiere die Börse in Coin Data, prüfe den nativen PB9-Cache oder deaktiviere offline bewusst. Offline lädt fehlende Daten nicht stillschweigend nach. Vorhandene Quelldateien bleiben unverändert.

## Kursüberlagerung

Öffne das Balance-/Equity-Diagramm über das Auge. **Price (PBGui MarketData)** liest vorhandene PBGui-Candles mit demselben Leser wie PB7/PB8 und zeigt den Schlusskurs auf der rechten Achse. Kombinierte Ergebnisse bieten jede konfigurierte Börse einzeln zur Auswahl. Die anfängliche Auswahl bevorzugt eine Börse, die den gesamten Diagrammzeitraum abdeckt. Fehlende oder teilweise Daten werden ausdrücklich angezeigt. Beim Neuladen werden das geöffnete Diagramm und deine Börsenauswahl wiederhergestellt. Native HSL-Diagramme sind über die Plot-Bilder verfügbar; die PB8-spezifische HSL-Rekonstruktion wird nicht auf native PB9-Ergebnisse angewendet. Diese Ansicht lädt oder kopiert keine Candle-Daten.

## Fills-Bericht

Klicke unter **Results** bei einem PB9-Ergebnis auf **Fills report** (📋). PB9 erstellt aus den gespeicherten Fills und den Kerzen in seinem Cache einen interaktiven Bericht; die Strategie läuft dafür nicht erneut. Das erste Öffnen dauert einige Sekunden, bei großen Läufen mit vielen Coins bis etwa eine Minute. Danach öffnet sich der Bericht aus dem PBGui-Cache.

Der Bericht zeigt Equity, alle Positionen, die Gründe für Schließungen, Kerzen mit Fills, durchschnittlichem Positionspreis und Wallet Exposure sowie eine Liste aller Fills. Ziehe im Kursdiagramm einen Bereich auf, um hineinzuzoomen, setze ihn mit einem Doppelklick zurück und klicke eine Position an, um sie im Diagramm zu öffnen. **Open in new tab** nutzt das ganze Fenster.

**Range** begrenzt den Bericht auf die letzten 90 oder 365 Tage vor dem letzten Fill oder auf eigene Daten (UTC, einschließlich Endtag). Ein kürzerer Zeitraum zeigt feinere Kerzen. **Automatic** verwendet den ganzen Lauf und wechselt nur bei sehr großen Backtests auf 90 Tage. Beim Neuladen des Browsers bleiben der offene Bericht und sein Zeitraum erhalten.

Lässt sich der Bericht nicht erstellen, steht der Grund darüber:

- **Candle data no longer in the PB9 cache:** Führe den Backtest erneut aus. Archive enthalten keine Kerzen, deshalb erscheint die Meldung meist bei archivierten Ergebnissen von einem anderen PC.
- **Not enough free memory:** PB9 lädt unabhängig vom Zeitraum alle Kerzen des Backtests. 27 Coins über sechs Jahre brauchen etwa 3 GB.
- **Update PB9:** Die installierte PB9-Version hat keinen Fills-Bericht.

PBGui behält bis zu 30 Berichte oder 300 MB in `data/bt_v9_reports` und entfernt die ältesten automatisch. Ergebnisse und Archive bleiben unverändert. PB7- und PB8-Ergebnisse zeigen weiterhin ihre gespeicherten Fills-Bilder.

## PB7, PB8 und PB9 vergleichen

PB9 erweitert die bestehende Ansicht **Compare**. Wähle unter **Results** PB7, PB8, PB9 oder **All**, markiere mindestens zwei Zeilen und drücke **Compare**. Jedes Ergebnis lädt seine eigene versionsgerechte Equity-CSV; das bestehende Diagramm überlagert Equity und Balance auf einer gemeinsamen UTC-Achse. Unterschiedlich definierte Metriken werden nicht in vermeintlich gleiche Scores umgerechnet. Versionsfilter, Auswahl und geöffneter Vergleich bleiben beim Neuladen erhalten.

Beim Überfahren einer Kurve erscheint nur der vollständige Name, das Datum und der Wert dieser nächstgelegenen Kurve.

Neue Konvertierungen aus einem lokalen PB8-**Ergebnis** behalten eine PBGui-Vergleichsreferenz über Entwurf, gespeicherte Konfiguration und Queue bis zum fertigen Ergebnis. **Compare with PB8 source** in der Ergebniszeile wählt dieses konkrete Paar und öffnet dasselbe Diagramm direkt. Die Referenz bleibt nach Entfernen des Queue-Eintrags erhalten. Sie bezeichnet das Vergleichsziel und bestätigt keine Gleichwertigkeit nachträglich geänderter PB9-Parameter. Wurde das Original entfernt oder seine Konfiguration/Analyse geändert, meldet der direkte Vergleich dies, statt ein anderes Ergebnis zu erraten. Diese GUI-Metadaten bleiben von den nativen Bot-Parametern getrennt.

Ältere PB9-Läufe und Konvertierungen aus gespeicherten Konfigurationen ohne konkretes Ergebnis lassen sich über die normale manuelle Compare-Auswahl vergleichen. Dafür ist kein neuer Backtest nötig; Ergebnis- und Candle-Daten werden nicht verändert.

## OHLCV Readiness und 1st/All

**OHLCV Readiness** in der Backtest-Seitenleiste prüft das aktuelle native PB9-Formular. Panel und Berichtslogik stammen von PB8; Coin-Auswahl, Seitenaktivierung, Mindestalter und Warmup kommen aus der installierten PB9-Version. Das Panel aktualisiert sich nach Änderungen, bei Rückkehr zum Fenster und regelmäßig automatisch. Browser-Neuladen stellt ein geöffnetes Panel für dieselbe Konfiguration bzw. denselben Entwurf wieder her. Es gibt keinen manuellen Refresh-Knopf.

Standard für **ohlcv_source_dir** bleiben die gemeinsamen PBGui-Candles. Diese Werkzeuge kopieren, importieren oder laden keine Candle-Historie vor. Readiness akzeptiert absolute eigene Quellen unterhalb des PBGui-Marktdatenverzeichnisses oder des PB9-Checkouts. Ein leeres Feld prüft den dauerhaften nativen PB9-Cache, den auch die Ausführung verwendet; fehlende Daten kann der native Backtest bei ausdrücklich deaktiviertem Offline-Modus beziehen. Fehlende Historie der PBGui-Quelle wird über **Market Data** beschafft.

**1st** verwendet den frühesten bekannten OHLCV-Beginn eines gewählten Markts zuzüglich nativem PB9-Warmup. **All** verwendet den gemeinsamen Beginn aller gewählten Börsen-/Coin-Paare zuzüglich Warmup. Wähle explizite Approved Coins auf einer aktiven Seite mit positivem Exposure und Positionslimit. `all` und mehr als 200 Börsen-/Coin-Paare benötigen eine engere Auswahl. Fortschritt und Stop verwenden denselben Controller wie PB8. Ein verspätetes Ergebnis ändert das Datum nicht mehr, nachdem Formulareingaben geändert wurden.

Beide Knöpfe folgen der BTC-Collateral-Regel der installierten nativen Version. Mit **btc_collateral_target_ratio = 0** benötigt ein USD-only-Datensatz keine separate lokale BTC-Referenz; optionale BTC-Historie verschiebt sein Trading-Startdatum nicht. Native Suite-Overrides werden je benötigtem Datensatz berücksichtigt. Bei benötigtem BTC-Collateral gelten zusätzlich die lokale **BTC-Referenz** und das native Warmup; fehlt die Referenz bis zum eingestellten Enddatum, wird kein Datum übernommen. Diese Prüfung liest Kataloggrenzen oder höchstens zwei Rand-Tagesdateien pro Börse, ohne Download oder vollständigen Historien-Scan. Ältere Runtimes ohne explizite Regel für optionale Referenzen behalten die strikte Prüfung. Später gelistete Trading-Coins bestimmen weiterhin nicht pauschal das Datum von **1st**. Trading-Historie und interne Datenlücken prüfen weiterhin OHLCV Readiness und die native Ausführung. Die PB8-Datumssuche bleibt unverändert.

Offline werden öffentliche Börsen-/Inception-Metadaten aus vorhandenen Caches gelesen. Bei deaktiviertem Offline-Modus können fehlende Metadaten in einem privaten temporären Cache ermittelt werden. Öffentliche Metadaten-Links werden nur lesend verwendet und vor einem Online-Fallback entfernt. Gemeinsame Metadaten und Candles werden nicht überschrieben. Readiness prüft denselben dauerhaften nativen Cache wie die Ausführung und lässt den nativen Loader den ersten Tag einer externen Quelle prüfen; Runtime, Dataset und Herkunft prüft der native Backtest weiterhin beim Start. Bei einem vorbereiteten Dataset über **hlcvs_data_dir** ist die Rohdatenprüfung nicht anwendbar und 1st/All nicht verfügbar; verwende dessen Datumsbereich.


## Gemeinsames Archiv

**Calc Balance** berechnet die Balance direkt für ein ausgewähltes Archivergebnis; native PB9-Vererbung wird nur für die Analyse aufgelöst. **Refine Optimize Preset** öffnet den gemeinsamen Builder in der PB7-/PB8-/PB9-Version des Ergebnisses, auch bei fremden Archiven. Vorschauparameter und Quellkontext bleiben beim Neuladen erhalten. **Back to Archive** stellt Archiv, Filter und Ergebnisauswahl wieder her. Create, Queue und Open Optimize nutzen die vorhandenen APIs der Quellversion und verändern das Archiv nicht.

Wähle genau einen archivierten Backtest und **Optimize from Result**, um einen ungespeicherten Optimize-Entwurf mit **Starting Seeds = self** zu öffnen. Das funktioniert auch in fremden Archiven. Das ausgewählte Ergebnis bestimmt das PB7-/PB8-/PB9-Ziel, unabhängig von der aktuellen Backtest-Seite. Das Archiv bleibt unverändert; eine Optimierung startet nicht automatisch.

Mit dem Augensymbol öffnest du die Diagramme eines archivierten Backtests. Das Archiv verwaltet sie getrennt von **Results**. Beim Sortieren und Neuladen bleiben die Diagramme dem jeweiligen Ergebnis zugeordnet.

Interaktive Ergebnis- und Vergleichsdiagramme nutzen beim erneuten Einblenden sowie nach Änderungen der Seitenleisten- oder Browsergröße automatisch die verfügbare Breite. Zoom, logarithmische Skala und gewählte Diagrammhöhe bleiben bei Breitenanpassungen erhalten.

**Add to Archive** unter Results exportiert ausgewählte PB9-Ergebnisse in das bestehende eigene Archiv aus **Archive → Setup**. PB7, PB8 und PB9 verwenden dieselbe Archivliste, Transaktionen, versionierte Struktur und Manifeste. Native Konfiguration, Originalquelle, Herkunftsnachweis, NPZ-Equity, Fills und Berichte bleiben als Ergebnisdateien erhalten; Candle-Daten werden nicht kopiert. Export startet keinen Auftrag und führt keinen Git-Push aus.

**Archive** in der Seitenleiste öffnet die Ergebnisse. PB9-Zeilen verwenden dieselben Kennzahlenformeln wie lokale PB9-Results und laden Charts, Bilder, Dateien, Kursüberlagerung und Originalkonfiguration über den PB9-Leser. Browsen aus PB9 migriert kein Archiv automatisch. Auswahl, Such-/Konfigurations-/Coinfilter und geöffnetes Archiv bleiben nach Browser-Neuladen erhalten; der bestehende Archiv-Watcher aktualisiert die Ansicht automatisch.

**Backtest** auf ausgewählten Archivzeilen öffnet den vorhandenen Datums-/Balance-/Börsendialog und reiht einen neuen nativen PB9-Snapshot ein. Importierte Candle-/Datasetpfade müssen unter PBGui Market Data oder dem konfigurierten PB9-Verzeichnis liegen; nutze die PBGui-Datenoption im Dialog oder bearbeite einen fremden, hier nicht verfügbaren Pfad. Gemischte Auswahlen landen jeweils in der zuständigen Queue. **Add to Run** öffnet einen deaktivierten PB9-Run-Entwurf. Umbenennen einer nativen Archivgruppe lässt Ergebnisdateien und Herkunftsnachweise unverändert.

**Optimize Settings** zeigt die PB9-Optimizer-Konfigurationen des Archivs. Wähle eine Zeile für **View Config**, **Import Config** oder **Optimize from Config**. Öffnen importiert über den gemeinsamen Kollisionsdialog und öffnet die zurückgegebene Konfiguration unter **PBv9 → Optimize**, ohne einen Auftrag einzureihen. Löschen ist nur im eigenen Archiv mit der gemeinsamen Bestätigung verfügbar. Aktiver Tab, Suche und Zeilenauswahl bleiben bei automatischen Updates und Browser-Neuladen erhalten. Entfernte Konfigurationen werden gemeldet; ein entferntes Archiv führt mit Erklärung zur Archivliste zurück. PB9-Einstellungen fallen nie auf einen PB7-Optimizer zurück.

Archiv-Setup gibt gespeicherte Zugriffstoken nicht an den Browser zurück. Ein leeres Tokenfeld behält den gespeicherten Wert; **Clear stored token** entfernt ihn ausdrücklich. Git verwendet serverseitige Authentifizierung über HTTPS in der temporären Prozessumgebung mit übereinstimmenden Push-/Fetch-Zielen, ohne Token in Befehlsargumenten oder Repository-URLs. Git Push, Pull und History-Compaction bleiben ausdrückliche Benutzeraktionen.

### Retest & Replace und Zeitpläne

Unter **PBv9 → Backtest → Archive** öffnest du **My Archive**, markierst Ergebnisse und klickst **Retest & Replace**. Der gemeinsame PB8-Dialog bietet **Queue Now** oder **Create Schedule** mit täglicher/wöchentlicher Wiederholung, Uhrzeit und Wochentag. Wähle die ursprüngliche Dauer oder die letzten X Tage; der neue Zeitraum endet gestern. Balance, Börsen und PBGui Market Data verwenden dieselben Bedienelemente wie PB8.

Unter **Retest Schedules** kannst du Zeitpläne ausführen, pausieren/aktivieren oder löschen. Navigation und Zeitplan-Tab bleiben beim Browser-Neuladen erhalten. Einreihen startet noch keinen Backtest: Aktiviere für unbeaufsichtigte Ausführung den nativen PB9-**Autostart** unter **Settings**. API-Neustarts lassen laufende native Aufträge bestehen und nehmen den Ersetzungs-Controller wieder auf.

Nur ein erfolgreiches, eindeutig zugeordnetes natives Ergebnis mit passendem Snapshot/Schema/Commit ersetzt das Original. Liquidierte Ergebnisse werden standardmäßig übersprungen; geänderte Originale, fehlende Herkunftsnachweise und mehrdeutige Multi-Result-Suites lassen das Original bestehen. Das Original bleibt als private Wiederherstellungssicherung erhalten; nur der lokale Retest-Auftrag wird ausgeräumt. Zeitplan-Ziele folgen der Ersetzung automatisch; Git Push bleibt manuell.

## Entwurfs-Wiederherstellung und native Quellgrenzen

Browser-Neuladen stellt ungespeicherte Namen, Werte und offene Abschnitte über dieselbe geschützte Entwurfs-Speicherung wie Optimize wieder her. Native Revisionsprüfungen bleiben an die ursprüngliche Quelle gebunden. Benutzerdefinierte Credential-Felder werden nie im Browserspeicher abgelegt. Unveränderte Konfigurationen werden erneut aus ihrer aktuellen Quelle geladen.

Der Umgang mit dem Beginn externer Quellen hängt vom installierten PB9-Build ab. Der lokale Source-Window-Testfix verwendet bei ausdrücklich gewähltem externen Ordner die erste verfügbare echte Kerze je Coin und Quelle, online und offline. Das begrenzt das ausgewählte Datenfenster und behauptet keinen Marktstart. Angeforderte Datumswerte bleiben dokumentiert; frühere Kurse werden nicht erfunden und Rohkerzen nicht kopiert. Interne Lücken und ein vollständiges Offline-Ende werden weiter geprüft. Ungepatchte PB9-Builds können einen späteren externen Datenbeginn weiterhin ablehnen. Nach Änderung des nativen Quell-Commits einen frischen Auftrag einreihen; alte Queue-Snapshots behalten ihre ursprüngliche Zuordnung.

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

Die Vorschau erfasst auch veraltete Abstandsparameter von EMA Anchor und
Trailing Martingale, selbst wenn das Risikolayout bereits aktuell ist.

Um einen alten PB9-Backtest erneut zu testen, wähle in **Results** oder
**Archive** genau ein Ergebnis und klicke auf **Backtest**. Bei einer
gespeicherten Backtest-Config wählst du **Migrate** unter **Configs**.
Prüfe die Änderungen an Risiko und Einstiegsabständen. **Open PB9 draft**
öffnet eine ungespeicherte Kopie. **Cancel** bricht die Vorschau ab.
Das Original bleibt in beiden Fällen erhalten und die Queue unverändert.
Bei widersprüchlichen Regeln oder nicht unterstützten alten Overrides musst
du die betreffenden Einstellungen in der aktuellen Vorlage neu anlegen.
Speichere die Kopie unter einem neuen Namen und teste sie erneut. Die neue
Unstuck-Ordergröße und der gemeinsame Verlustspeicher können das Ergebnis verändern.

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

### Readiness und Market Data

**Use Market Data** öffnet den vorhandenen Historien-Builder in einem separaten Tab mit Börsen, Coins und Warmup-Daten; der Editor bleibt geöffnet. Zusätzlich zeigt die Anforderung die für den Cloud-Export benötigten BTC-Referenzkerzen, getrennt von Trading-Coins. Prüfe die vorhandenen Build-Felder für jede Börse; es wird nichts automatisch eingereiht. Market Data schreibt in seinen konfigurierten PBGui-Speicher, nicht in beliebige eigene Editor-Quellen.


### Zuordnung lokaler Prozesse

Neue Linux-Jobs bleiben nach Änderungen der Systemzeit korrekt zugeordnet. Verhindern ältere Records mit ausschließlich Zeitstempel oder nicht lesbare Prozessdaten eine sichere Prüfung, zeigt PBGui den Job weiterhin an und reserviert seine Kapazität. Stoppen, Neustarten und Löschen können dann wegen ungeklärter Prozesszuordnung mit HTTP 409 gesperrt sein. Ownership-Dateien nicht zur Umgehung löschen; den genauen Queue-Dateinamen behalten und die Prozessdiagnose prüfen. Bereits laufende alte Jobs erhalten keinen nachträglich erfundenen Kernel-Nachweis.

## Live-Konten mit Backtests vergleichen

Markiere unter **Results** mindestens einen Backtest und öffne **Compare**. Wähle bei **Live account** bis zu sechs Dashboard-Konten. Mit **×** entfernst du ein Konto. Ohne Live-Konto erscheinen wieder Balance und Equity. Beim Neuladen desselben Vergleichs bleiben Auswahl und Skalierung erhalten. Änderst du die Backtests oder ihre Reihenfolge, wird die Live-Auswahl aufgehoben. KI-Migrationen öffnen zunächst nur Balance und Equity.

Ein Klick auf eine Zeile markiert sie oder hebt die Markierung auf. Ein Klick auf ein Symbol unter **Actions** bringt die zugehörigen Details unter dem Vergleich ins Blickfeld. Ein weiterer Klick auf dasselbe Symbol schließt die Details. Die Namenssuche und **Select All** berücksichtigen auch Zeilen außerhalb des sichtbaren Bereichs der gefilterten Liste.

Das Diagramm zeigt den gesamten täglichen Balance-Verlauf jedes Backtests und die verfügbaren Live-Daten in diesem Zeitraum. Nur die Tabelle und die Tagesdifferenzen nutzen gemeinsame UTC-Schlusswerte. Der laufende Live-Tag bleibt außen vor. **Normalize to first backtest** setzt alle Kurven am ersten gemeinsamen Tag auf die Balance des ersten Backtests. Die Tabelle zeigt Rendite, maximalen Rückgang der Tagesschlusswerte und geometrische Tagesrendite. **Δ** gibt die Differenz zum ersten Live-Konto in Prozentpunkten an. Beim Überfahren der Kurve siehst du die Differenz für den einzelnen Tag.

PBGui speichert pro Konto und UTC-Stunde den letzten von PBData gemeldeten Kontostand. Die Rendite verknüpft die realisierten Erträge zwischen den Messungen. **Unexplained net** zeigt die Summe der beobachteten Saldoänderungen, die sich nicht durch gebuchte Erträge erklären lassen. Das können Einzahlungen, Auszahlungen, Transfers oder Datenlücken sein. Ein Strich bedeutet, dass keine Messung möglich war. **Estimated days** zählt unzureichend abgedeckte Tage. Vor der ersten Messung rechnet PBGui vom frühesten bekannten Stand zurück. Diese Werte können durch Geldbewegungen verzerrt sein. Bei ausgeschalteter Normierung siehst du die Kontostände inklusive Geldbewegungen. Die Kennzahlen bleiben bereinigt. Offene Verluste und untertägige Rückgänge sind im Drawdown nicht enthalten.

Für KI-Wiederholungen eines Ergebnisses prüft `get_pb9_backtest_readiness` die native Datenbereitschaft für Zielbörse und Zeitraum. Der Bericht enthält den Download-Zeitraum mit Warmup und BTC-Referenzkerzen getrennt von den Handelscoins. Fehlende Daten über einen geprüften Market-Data-Vorschlag laden und die Bereitschaft danach erneut prüfen. Abgeschlossene Bybit-/Binance-Downloads aktualisieren den vorhandenen Bestand sofort; BTC-Daten einer anderen Börse belegen die Bereitschaft dieser Börse nicht. Eine Verkürzung des Testzeitraums erfordert eine Rückfrage.

Für lokal von der KI angelegte Jobs liefert `get_pb9_backtest_job` ohne Argumente die in diesem Chat freigegebenen Job-IDs und aktuellen Zustände. Zum Start des nächsten Jobs reicht seine genaue Job-ID: PBGui ordnet die ursprüngliche Queue-Freigabe serverseitig zu, auch nach einer weiteren Startfreigabe oder einem Neustart. Gemeinsame CPU-Grenzen und die separate Startfreigabe gelten weiterhin.


Ein ausdrücklich freigegebener KI-Start wartet dauerhaft auf einen gemeinsamen CPU-Slot, auch bei ausgeschaltetem globalem Autostart. Nur der exakt geprüfte Job darf starten; andere wartende Jobs bleiben unverändert. Stop widerruft einen wartenden Start. Ein API-Neustart stellt die Startabsicht wieder her. Geänderte Eingaben und Laufzeitfehler erfordern einen Eingriff statt automatischer Wiederholungen. Die Readiness für unabhängige Börsenvergleiche prüft jede Börse mit eigenem Vorlauf, BTC-Referenz und Lücken. Der Status des exakten abgeschlossenen Jobs liefert dessen Ergebnisressourcen, auch wenn sein erzeugter Name von der Quelle abweicht.

### Begrenzte Kurven und KI-Belege

PB9-Anzeigekurven erhalten Endpunkte, Drawdown-Hoch/Tief-Paare und Bucket-Extrema innerhalb ihres Zeilenlimits; sie bleiben Stichproben. Native Ergebnisse bleiben unverändert. KI-Projektionen benennen ihre Grenzen. Für exakte Fills kann die KI ein natives UTC-Fenster von höchstens sieben Tagen mit exklusivem Ende und verlustfreier Seitennavigation abrufen. Erst alle Seiten ab Offset null ohne Scanlimit belegen ein vollständiges Fenster. Dünne Gesamtlauf-Stichproben belegen keine vollständigen Zahlen oder minutengenauen Ursachen. Die Kerzenanalyse liefert explizite UTC timestamp_ms und fehlende Minuten.

Die KI-Readiness trennt UTC-Grenzen der konfigurierten Quelle von fehlenden Coins. Ein earliest_ready_start_date wird nativ mit Vorlauf und allen erforderlichen Paaren geprüft; Grenzen allein belegen weder Lückenfreiheit noch Remote-Inception. Der angefragte Zeitraum bleibt bis zur Zustimmung unverändert.
