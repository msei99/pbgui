# PBv7 Backtest

## AI Migration

Wähle bei einem V7-Ergebnis vor der Freigabe das Mindestalter unter **Minimum coin age**. **Keep days per exchange** wendet die konfigurierten Tage auf jede Börse einzeln an. V7 bestimmte das Alter eines Coins global. **Use 0 days for V7 coverage** deaktiviert den Altersfilter in der migrierten Konfiguration. Das Original bleibt unverändert.

**Backtest exchanges** erlaubt mehrere Börsen. Ohne Auswahl verwendet Run die Kontobörse und Results das gewählte Ergebnis. Pro ausgewählter Börse laufen das Original und alle Varianten über die dort lokal verfügbare Historie. Zwei Börsen und zehn Varianten ergeben bis zu 22 Backtests mit einer Freigabe. Erst nach allen Vergleichen zählt die Variante. Der kleinste mittlere Abweichungswert gewinnt, jede Börse zählt gleich. Der Chat zeigt denselben Gewinner je Börse neben dem Original. Gespeicherte Configs übernehmen die Backtest-Einstellungen der zuerst gewählten Börse. Das Live-Konto bleibt unverändert.

Wähle in **Results** ein einzelnes Ergebnis und **AI Migration**. Aus PB7 kannst du nach PB8 oder PB9 wechseln, aus PB8 nach PB9. PB7 verwendet zuerst den offiziellen PB8-Konverter. Offene Prüfpunkte wie HSL müssen zuerst manuell geklärt werden. Unterstützt werden Einzeltests mit einer Börse ohne Coin-Overrides.

Wähle das Modell vorab in PBGui AI. Du kannst die Migrationseinstellungen sofort bearbeiten, während PBGui das Modell im Hintergrund prüft. Nach erfolgreicher Prüfung wird **Review in AI chat** aktiv. Ein Klick darauf öffnet einen neuen Chat. Eine Freigabe deckt einen PB8-Vergleichstest oder bis zu 20 PB9-Varianten je Börse und bis zu drei neue Configs ab. Claude Agent kann PB9-Varianten anhand der Zwischenergebnisse verfeinern. Andere Anbieter starten mit einer Variante. Bei Trailing-Grid-Quellen ist auch ohne Claude eine automatische Interpolation möglich. Unbrauchbare Equity oder zu wenige gemeinsame Tage auf einer Börse schließen die Variante aus. Andere gültige Varianten bleiben im Vergleich. Nach sieben Tagen ohne Fortschritt läuft die Studie ab. Neue Backtests verwenden die konfigurierten Gebühren oder die Börsenstandards. Nur beim Vergleich mit einem gespeicherten PB7-Ergebnis werden Gebühren aus dessen Trades abgeleitet. Für den automatischen Ablauf muss Autostart in allen beteiligten lokalen Queues aktiv sein. Der Chat zeigt die Equity ab 100 und den Namen der ähnlichsten Variante. Suche in Results der Zielversion nach `_AI_`.

Bei Tabellen mit verstellbaren Spalten richtet sich die Breite zunächst nach Überschrift und Inhalt. Weitere Spalten erreichst du durch horizontales Scrollen. Ziehe den rechten Rand einer Spaltenüberschrift, um die Breite selbst festzulegen. PBGui merkt sich die Breite für diese Tabelle in diesem Browser. Ein Doppelklick auf den Rand oder die Eingabetaste am Trenner passt die Breite an Überschrift und sichtbare Inhalte an. Bei fokussiertem Trenner ändern die Pfeiltasten links und rechts die Breite um 10 Pixel, mit Umschalt um einen Pixel. Pos1 setzt die Spalte zurück.

Unter **Results → Filters** findest du numerische UND-Bedingungen (**Add metric filter**), Zeitvorgaben/eigene Datumsbereiche und Ergebnistypen anhand von Namen/Pfaden. Ein Klick auf einen aktiven Filter entfernt ihn. **+N more** zeigt alle Regeln. Bedingungen verwenden die Rohwerte der Tabelle, darunter Gain-Faktoren und Drawdown-Anteile. Leere Grenzwerte werden ignoriert; aktive Zahlenfilter schließen fehlende Messwerte aus. Filter bleiben beim Neuladen des Tabs erhalten; **Reset filters** löscht sie ohne Wechsel der PB-Version. Auswahl, Vergleich und Archivexport verwenden sichtbare Zeilen. Die gemeinsamen Controls und Datumsregeln stehen unter [Ergebnisfilter](54_pbv9_backtest.md#ergebnisfilter).

Gib unter **Results → Filters → Coins** einen Coin ein und wähle einen Vorschlag oder bestätige den vollständigen Namen mit Enter. **HYPE** findet auch Multi-Coin-Ergebnisse mit einem Hash als Namen. Die Großschreibung spielt keine Rolle. **HYPE2** zählt als eigener Coin. Bei mehreren Coins genügt ein Treffer. Alle anderen Filter bleiben aktiv. Entferne einzelne Coins mit × oder lösche alle Filter mit **Reset filters**. Die Auswahl bleibt beim Neuladen im selben Tab erhalten.

Wähle unter **Results → Filters → Show** die Option **Selected only**, um nur markierte Zeilen zu sehen. Hebst du eine Markierung auf, verschwindet die Zeile aus dieser Ansicht. **Liquidated only** nutzt das gespeicherte Liquidationsmerkmal unabhängig von Drawdown und Equity. **All results** hebt diese Einschränkung auf. Die übrigen Filter und die Markierungen bleiben erhalten.

**View Results** in **Queue** oder **Configs** setzt die bisherige Suche und die Filter zurück und zeigt die angeforderte Konfiguration. Markierungen bleiben erhalten. Öffnest du **Results** über die Seitenleiste, bleiben die Filter aktiv.

Fehlt die konfigurierte PB7-Laufzeit oder deren Rust-Erweiterung, liefern Einstellungsabfragen einen HTTP-503-Konfigurationsfehler mit Angaben zur fehlenden Abhängigkeit. Repariere die konfigurierte PB7-Installation vor einem erneuten Versuch.

Die **PBv7 Backtest** Seite ermöglicht das Erstellen, Ausführen und Auswerten von Passivbot v7 Backtests.
Es handelt sich um eine eigenständige FastAPI-Seite — kein Seitenneustart nötig. Queue-Updates kommen in Echtzeit per WebSocket.
Draft-Übergaben aus den FastAPI-Seiten **Run** und **Optimize** landen jetzt ebenfalls direkt hier als FastAPI-Drafts, sodass der Wechsel zwischen diesen PBv7-Seiten keinen Legacy-Relay-Pfad mehr benötigt.
PBv8 Backtest rendert dieselbe Seitenvorlage und denselben visuellen Editor; ein kleiner Versionsadapter ändert ausschließlich generationsspezifische Config-Pfade und API-Endpunkte.

Die Seite ist in fünf Panels gegliedert, die über die linke Sidebar gewechselt werden:

| Panel | Zweck |
|-------|-------|
| **Configs** | Backtest-Konfigurationen erstellen und bearbeiten |
| **Queue** | Backtest-Runner überwachen und steuern |
| **Results** | Abgeschlossene Backtest-Ergebnisse durchsuchen und analysieren |
| **Archive** | Community- und eigene Config-Archive aufrufen |
| **Legacy** | Alte Ergebnisordner unter `pb7/backtests` außerhalb des PBGui-verwalteten `pbgui`-Pfads durchsuchen |

Die **obere Navigationsleiste** enthält:

| Schaltfläche | Aktion |
|--------|--------|
| 🔔 | Notification-Log öffnen (schwebendes Panel zeigt `PBV7UI.log`) |
| 📖 Guide | Diese Hilfeseite öffnen |
| ℹ️ About | PBGui-Versionsinformationen anzeigen |

---

## Panel: Configs

### Listenansicht

Die Tabelle zeigt alle gespeicherten Backtest-Konfigurationen mit den Spalten:
**Name**, **Exchange**, **Start Date**, **End Date**, **Created**, **Modified**, **Actions**.

**Selektion:** Zeile anklicken zum Auswählen/Abwählen. Gedrückt halten und ziehen für Mehrfachauswahl.
Über die Tabelle stehen **Select All** / **Deselect** Schaltflächen zur Verfügung.

**Sidebar-Aktionen:**

| Schaltfläche | Aktion |
|--------|--------|
| **+ New Config** | Neue Backtest-Konfiguration erstellen |
| **🗑 Delete Selected** | Ausgewählte Configs löschen (Bestätigungsdialog mit Option, auch Ergebnisse zu löschen) |

Doppelklick auf eine Zeile öffnet den Editor direkt.

### Bearbeitungsansicht

Die Bearbeitung öffnet sich inline im Hauptbereich. Felder:

Ein ungespeicherter Editor-Draft bleibt aktiv, waehrend Queue, Results, Archive oder Legacy geoeffnet werden. Die Rueckkehr zu **Configs** zeigt denselben Editor wieder an, ohne seine Felder neu aufzubauen oder zu verwerfen.

| Feld | Beschreibung |
|------|-------------|
| **Name** | Config-Name (wird für Ergebnisse und Queue-Anzeige verwendet) |
| **Exchange(s)** | Eine oder mehrere Exchanges für den Backtest |
| **start_date / end_date** | Datumsbereich des Backtests |
| **starting_balance** | Startguthaben in USD |
| **hsl_signal_mode** | Aus PB7 abgeleiteter Selektor für das HSL-Verhalten auf Kontoebene: `pside` trennt Long/Short-Drawdown-Signale, `unified` verwendet ein gemeinsames Signal |
| **logging_level** | Run-ähnlicher Selektor für die Verbosität `warning`, `info`, `debug` und `trace` |
| **approved_coins / ignored_coins** | Explizite Coin-Listen; automatisch befüllbar über **Apply Filters** |
| **Coin sources** | Quelle der Coin-Listen (PBGui Coin-Datenbank, manuell, etc.) |
| **Market settings sources** | Quelle für marktspezifische Einstellungen |
| **Bot-Parameter** | Strategie-Parameter (Long/Short-Seite, TWE, etc.) |

**Apply Filters** prüft `minimum_coin_age_days` zum Enddatum der Basiskonfiguration (UTC), höchstens bis heute. Null deaktiviert die Prüfung. Als Nachweis dienen das Listingdatum oder ausreichend alte Kerzendaten. Zu junge Märkte und Märkte ohne Altersnachweis kommen auf die Liste Ignored. Ein Coin muss auf mindestens einer ausgewählten Börse alle Filter erfüllen.

**Aktionsschaltflächen im Editor:**

| Schaltfläche | Aktion |
|--------|--------|
| **💾 Save** | Konfiguration auf Disk speichern |
| **← Back** | Zurück zur Config-Liste ohne Speichern |
| **Add to Queue** | Speichern und einreihen → wechselt in Queue-Panel |
| **Apply Filters** | Approved/Ignored-Coin-Listen anhand der aktuellen Filter befüllen |
| **📊 Results** | Den Editor verlassen und die vollständige, ungefilterte Results-Liste öffnen; Config-spezifische Result-Icons an anderen Stellen filtern weiterhin auf diese Config |
| **⏩ Convert to V8** | Die aktuell gespeicherte V7-Config mit PB8s offiziellem Migrator konvertieren und in PBv8 Backtest öffnen; bis zum ersten Speichern deaktiviert |
| **💰 Balance Calculator** | Den gemeinsamen Balance Calculator unter Information mit der aktuellen Editor-Config als Draft öffnen |
| **⚡ Calc Balance** | Dieselbe Balance-Berechnung inline in einem Modal ausführen, ohne die Backtest-Seite zu verlassen |
| **🧭 OHLCV Readiness** | Öffnet ein verschiebbares und resizebares Floating-Fenster und führt darin einen PB7-basierten Read-only-Preflight für die aktuelle Config aus. Angezeigt wird, ob die aktuellen Approved Coins lokal bereit sind, aus Legacy-OHLCV-Daten importiert werden können, beim Start nachgeladen würden oder durch persistente Gaps blockiert sind; ausgewertet wird die Vereinigung aus `approved_coins_long` und `approved_coins_short`, und jeder Eintrag zeigt jetzt direkt, ob er aus `long`, `short` oder aus beiden Listen stammt. Wenn PB7 fehlende Bereiche sonst erst beim Start fetchen würde, bietet das Fenster zusätzlich **Preload OHLCV Data** zum Vorwärmen des Caches im Hintergrund an, springt beim Start dieses Preloads automatisch zum Job-Logbereich, zeigt den laufenden Download jetzt mit echten, aus den PB7-Archiv-/CCXT-Logzeilen abgeleiteten Fortschrittsbalken plus Laufzeit, PID, Log-Zählern und Zeitstempel der letzten Aktualisierung an, leitet den CCXT-Fortschritt dabei aus dem vorwärts laufenden Request-Cursor ab statt bei Börsen mit neueren Rückgabedaten ständig auf 100% zu springen, verwendet für den Preload jetzt denselben warmup-korrigierten effektiven Start wie der Readiness-Check, damit nach einem fertigen Preload nicht mehr genau diese Warmup-Tage fehlen, stuft Märkte, die erst nach dem angeforderten Fenster gestartet sind, jetzt korrekt als zu jung ein statt so zu tun, als ließen sich diese alten Kerzen noch preloaden, blendet während des laufenden Downloads zusätzlich eine **Stop Preload**-Aktion ein, bietet oben rechts außerdem einen Button zum Aufziehen des Fensters auf die Browserfläche, hält dieses Log sauber am Live-Tail statt wieder nach oben zu springen und lässt das fertige Preload-Ergebnis sichtbar, bis ein frischer Readiness-Check es ersetzt |
| **📥 Import** | Den Run-ähnlichen Paste-JSON-Dialog öffnen und die importierte Config zur Prüfung in den Editor laden; gepastete Configs laufen dabei durch dieselbe PB7-Ladepipeline wie normal geladene Backtest-Configs, sodass ergänzte Parameter sowie `neutralized`- / `review`-Markierungen erhalten bleiben |

Der **Raw JSON**-Expander, die JSON-Editoren für **Bot Configuration** `long` / `short`, JSON-basierte **Additional Parameters** und der **Import**-Dialog nutzen jetzt ein gemeinsames JSON-Validierungsmuster. Ungültiges JSON wird direkt im Editor markiert, die fehlerhafte Zeile kann per Button angesprungen werden, der Fehlerhinweis erscheint an einer gemeinsamen festen Stelle im Viewport, und Speichern/Import bleibt blockiert, bis das JSON wieder gültig ist.

Die **Coin Overrides → Config File**-Editoren für `long` / `short` nutzen dasselbe JSON-Validierungsmuster und dieselbe gemeinsame feste Position für den Fehlerhinweis wie die Haupteditor-Felder. Ungültiges JSON wird direkt im Editor markiert, und das Schließen des Coin-Override-Editors bleibt blockiert, bis diese JSON-Snippets wieder gültig sind.

### Coins & Filter

Bei Hyperliquid stehen aktive HIP-3-Märkte aller gemappten DEXe zur Verfügung. Coin-Auswahl und Statusprüfung ausgewählter Coins erhalten vollständige Ticker wie `NEWDEX-FOODAI`; Doppelpunkt- und Paar-Aliase werden nur für bekannte oder durch das Mapping bestätigte DEX-Identitäten aufgelöst. Ein unbestätigter Alias bleibt ungültig, statt stillschweigend einen kürzeren Ticker auszuwählen.

Diese Felder steuern, welche Coins über die PBGui-Coin-Datenbank einbezogen werden.
Nach dem Anpassen **Apply Filters** klicken, um die Approved/Ignored-Listen zu aktualisieren.

| Feld | Beschreibung |
|------|-------------|
| **market_cap (min M$)** | Minimale Marktkapitalisierung in Millionen USD. `0` = kein Limit. |
| **vol/mcap** | Maximales 24h-Volumen-zu-Marktkapitalisierung-Verhältnis. Sehr hohe Werte deuten oft auf manipulierte Coins hin. |
| **tags** | CoinMarketCap-Kategorietags. Nur Coins mit mindestens einem passenden Tag werden berücksichtigt. Leer = alle. |
| **only_cpt** | Nur Copy-Trading-fähige Coins einbeziehen. Erfordert aktuelle Daten (Coin-Data-Seite). |
| **notices_ignore** | Coins mit aktiven CoinMarketCap-Hinweisen ausschließen (z. B. Untersuchung, Insolvenz). |

---

## Panel: Queue

Zeigt alle ausstehenden, laufenden und abgeschlossenen Backtest-Jobs mit Echtzeit-Updates.

Wird ein Results-Rebacktest oder Queue-Draft in mehrere Exchange-Jobs aufgeteilt, erhalten die Namen einen Exchange-Suffix wie `_binance` oder `_bybit`, damit die Ausgabeverzeichnisse getrennt bleiben. Einzel-Exchange-Jobs behalten ihre bisherigen Namen.

Backtest-Parameterdialoge behandeln importierte Startbalances als endliche Zahlen, niemals als HTML. Ungueltige oder nicht endliche gespeicherte Werte verwenden den Dialogstandard; die angezeigte Balance vor dem Einreihen pruefen.

### Tabellenspalten

| Spalte | Beschreibung |
|--------|-------------|
| **Status** | `queued` / `running` / `backtesting` / `complete` / `error` |
| **Name** | Config-Name |
| **Exchange** | Verwendete Exchange(s) |
| **Created** | Zeitstempel der Einreihung |
| **Actions** | Kontextabhängige Aktionsschaltflächen |

**Selektion:** Klick zum Auswählen, ziehen für Mehrfachauswahl.
**Select All** / **Deselect** stehen in der Toolbar über der Tabelle bereit.

### Aktionsschaltflächen pro Zeile

| Schaltfläche | Bedingung | Aktion |
|--------|-----------|--------|
| ▶ (gelb) | `error` | Neustart — den fehlgeschlagenen Backtest sofort neu starten |
| ▶ | `queued` | Start — diesen Job sofort starten |
| ⬛ (rot) | `running` / `backtesting` | Stopp — laufenden Prozess beenden |
| 📊 (grün) | `complete` | Ergebnisse anzeigen — zu Results wechseln, gefiltert auf diese Config |
| 📜 | immer | Log — schwebendes Log-Panel für die Log-Datei dieses Jobs öffnen |
| 🗑 | immer | Entfernen — Queue-Eintrag löschen (stoppt falls läuft) |

Wenn genau eine Queue-Zeile ausgewaehlt ist oder ausserhalb des Queue-Panels ein laufender Backtest verfuegbar ist, kann PBGui AI die von der Seite angebotene Aktion `show_log` ausfuehren. Sie ruft dieselbe vorhandene `showLog`-Funktion wie der Log-Button der Zeile auf. Seitenuebergreifende Aktionen navigieren zu Backtest und warten vor der Ausfuehrung auf dessen Queue-Daten.

### Sidebar-Aktionen

| Schaltfläche | Aktion |
|--------|--------|
| **📈 Compare** | Die passenden Ergebnisse für die ausgewählten abgeschlossenen Queue-Jobs laden, zu Results wechseln und den Vergleich direkt öffnen |
| **✓ Clear Finished** | Alle `complete`- und `error`-Jobs entfernen |
| **⬛ Stop All** | Alle laufenden Backtest-Prozesse beenden |
| **🗑 Delete Selected** | Ausgewählte Queue-Einträge entfernen |
| **⚙ Settings** | Einstellungs-Modal öffnen |

Wenn du mehrere abgeschlossene Queue-Zeilen auswaehlst und **📈 Compare** klickst, loest PBGui pro ausgewaehltem Queue-Eintrag den passenden Ergebnis-Batch auf, oeffnet das **Results**-Panel, markiert diese Ergebniszeilen vor und rendert den Vergleich sofort. Queue-Eintraege, die noch nicht abgeschlossen sind oder kein passendes gespeichertes Ergebnis haben, werden uebersprungen. Ein freigegebener PBGui-AI-Pareto-Batch verfolgt seine exakten Queue-Zeilen zusaetzlich automatisch und oeffnet denselben Compare, sobald die konfigurierten Timeframe-, Holdout- und Full-Range-Jobs beendet sind.

Die grüne Result-Aktion setzt ihren Config-Filter vor dem Öffnen von **Results** und fordert beim Backend nur diese Config an. Die globale Liste lädt neueste Results zuerst in kleinen Batches und rendert jeden Batch sofort, sodass bereits geladene Results nutzbar sind, während ältere Einträge weitergeladen werden.

### Einstellungs-Modal

PB7 und PB8 verwenden eine gemeinsame Queue-Settings-Konfiguration. Speichern auf einer der beiden Backtest-Seiten aktualisiert beide Worker. Der CPU-Wert ist ein globales automatisches PB7/PB8-Prozesslimit und keine separate Freigabe pro Version. Der Dialog erscheint sofort mit dem aktuellen Zustand und aktualisiert verbindliche Host-Werte im Hintergrund, ohne Eingaben zu ueberschreiben.

Der Queue-Settings-Dialog enthält zusätzlich `Use PBGui Market Data`. Wenn diese Option aktiv ist, setzt PBGui `backtest.ohlcv_source_dir` unmittelbar vor jedem gequeueeten oder manuell gestarteten Backtest auf das aktuelle PBGui-Market-Data-Root um, unabhängig davon, welcher Pfad im Config-Editor gespeichert ist.

| Einstellung | Beschreibung |
|-------------|-------------|
| **CPU** | Globale Anzahl automatischer PB7/PB8-Backtest-Prozesse (max = CPU-Kernanzahl) |
| **Autostart** | Wenn aktiviert, starten beide Versions-Worker `queued`-Jobs innerhalb des gemeinsamen CPU-Limits |
| **Use PBGui Market Data** | Überschreibt `backtest.ohlcv_source_dir` direkt vor dem Start, sodass Queue-Jobs immer den von PBGui verwalteten OHLCV-Datensatz verwenden |
| **HLCVS Cache Cleanup — Enabled** | Die versionsspezifischen PB7- und PB8-Cache-Roots regelmaessig bereinigen |
| **Retention (days)** | Verzeichnisse löschen, die älter als dieser Wert sind (Standard: 7) |
| **Check interval (h)** | Prüfintervall in Stunden (Standard: 24) |
| **🧹 Clean Now** | Bereinigung sofort fuer die Runtime der aktuell geoeffneten PB7- oder PB8-Seite ausfuehren |

---

## Panel: Results

Ohne geöffnetes Diagramm nutzt die Ergebnisliste die verfügbare Höhe. Am unteren Rand der sichtbaren Liste kannst du in jeder Zeile horizontal bis zu **Actions** scrollen.

Alle abgeschlossenen Backtest-Ergebnisse durchsuchen.

### Filter & Sortierung

- **Version**-Dropdown — Wähle PBv7, PBv8, PBv9 oder **All**. Auf dieser Seite ist PBv7 vorausgewählt.
- **Config**-Dropdown — nach Config-Name filtern (exakte Übereinstimmung)
- **Suchfeld** — Freitext-Filter über alle Spalten
- **Columns** — sichtbare Result-Spalten waehlen. **Start Date** und **End Date** zeigen den mit jedem Ergebnis gespeicherten Zeitraum und sind standardmaessig sichtbar. **Defaults** stellt die Standardtabelle wieder her; **All** aktiviert zusaetzlich verfuegbare optionale Werte wie Final Equity und Equity/Balance Difference. Lokale Results und Archive speichern ihre Auswahl getrennt im Browser.
- Spaltenheader anklicken zum Sortieren; erneut klicken für umgekehrte Reihenfolge

Zeilen einer Optimize-Validation-Gruppe stehen vom fruehesten zum spaetesten Startdatum; der gesamte Zeitraum steht am Schluss. Start Date und End Date zeigen nur das Datum ohne Uhrzeit.

Eingeklappte Optimize-Validation-Gruppen verwenden dieselben einzeiligen Spalten wie ein einzelner Backtest. Die Zeile zeigt Strategie, Coins, Exchanges, Ergebniszeit, Zeitraum, alle verfuegbaren Kennzahlen, Salden, Exposure-Limits und Positionszahlen des Full-Timerange-Ergebnisses; im Namen steht auch die Anzahl der Gruppenergebnisse. Fehlt das Full-Ergebnis, wird dies im Namen angezeigt und die Kennzahlen bleiben leer. Fuer einzelne Trainings- und Holdout-Werte die Gruppe aufklappen.

Abgeschlossene Queue-Jobs invalidieren jetzt sofort den gecachten Results-Stand. Wenn du bereits im Results-Panel bist, lädt PBGui die Tabelle automatisch neu, sodass der neue Eintrag ohne Panel-Wechsel erscheint.

Beim Wechsel vom Config-Editor zu Results, Queue, Archive, Legacy oder Refine wird die normale Panel-Aktionssidebar sofort wiederhergestellt; eine veraltete Editor-Sidebar kann nicht an einem anderen Panel haengen bleiben.

### Toolbar-Aktionen

| Schaltfläche | Aktion |
|--------|--------|
| **🔄 Backtest** | Ausgewählte Ergebnisse als neue Backtests neu ausführen (öffnet Datums-/Balance-/Exchange-Modal) |
| **▶ Add to Run** | Live-Run aus der ausgewählten Config erstellen |
| **📈 Compare** | Ausgewählte Ergebnisse zur Vergleichsansicht hinzufügen |
| **🗄 Add to Archive** | Ausgewaehlte Ergebnisse nach **My Archive** exportieren; PBGui kopiert den Batch und aktualisiert nur dessen Manifest-Eintraege, statt das komplette Archiv erneut zu scannen |
| **⬆ Git Push** | Erscheint bei lokalen, noch nicht gepushten Aenderungen in **My Archive**, damit neue Archiv-Results ohne Wechsel ins Archive-Panel gepusht werden koennen |
| **🔍 Strategy Explorer** | Genau ein ausgewaehltes Result im zugehoerigen PB7- oder PB8-Strategy-Explorer oeffnen; PB8 verwendet einen authentifizierten opaken Draft und behaelt lokale Stored-Fill-Provenance fuer Compare |
| **🧬 Optimize from Result** | Den Optimize-Editor direkt mit dem ausgewählten Ergebnis als Draft und `Starting Seeds = self` öffnen |
| **🗑 Delete Selected** | Ausgewählte Ergebnisse von Disk löschen |

Exchange-Listen in Backtest-/Rebacktest-Dialogen verwenden eine modifier-freie Toggle-Auswahl: Ein Klick auf eine nicht ausgewaehlte Exchange fuegt sie hinzu, ohne bestehende Auswahlen zu leeren; ein Klick auf eine ausgewaehlte Exchange entfernt nur diese Exchange.

### Aktionsschaltflächen pro Zeile

| Symbol | Aktion |
|--------|--------|
| 📊 | Ergebnis-Charts öffnen (Equity-Kurve, TWE, etc.) |
| **V8** | Die exakte `config.json` dieses Ergebnisses mit PB8s offiziellem Migrator konvertieren und in PBv8 Backtest öffnen |
| 🗑 | Dieses einzelne Ergebnis löschen |

Auch die Configs-Tabelle bietet **V8** fuer die gespeicherte V7-Backtest-Config. Beide Konvertierungen lassen die V7-Quelle unveraendert und uebergeben die vollstaendige Config an PB8. Bei der Konvertierung eines Results ermittelt PBGui vor der Migration die effektiv verwendeten Maker- und Taker-Raten aus dessen linearen `fills.csv`-Daten. Vor der Migration laesst PBGui retired nur fuer Live-Ausfuehrung relevante Felder weg, kanonisiert `backtest.aggregate` zu `backtest.reducer` und entfernt einen doppelten singulaeren Exchange, wenn er bereits `backtest.exchanges` entspricht. Nach PB8s offizieller Migration entfernt PBGui strategy-inkompatible Optimizer-Overrides, kanonisiert Fixed-Runtime-Override-Pfade, fixiert bereits deaktivierte Bot-Seiten und stellt V7s implizites WEL-/TWEL-Enforcer-Verhalten bei positiven Schwellen wieder her. Aktuelles PB8 begrenzt die Excess Allowance auf das Exposure-Limit der jeweiligen Seite und unterstuetzt keine rohe/unbegrenzte Exposure mehr. Konvertierte Drafts zeigen PB8s Hinweise zu Verhaltensaenderungen; pruefe sie und teste die geaenderte Positionsgroesse erneut per Backtest. PBGui bietet keine Raw-/Bounded-Modusauswahl an. Ein positives `minimum_coin_age_days` verlangt weiterhin eine ausdrueckliche Auswahl und wird markiert, weil PB7 globales Coin-Alter und PB8 Exchange-spezifisches Marktalter verwendet; der Benutzer muss `0` fuer PB7-Datenabdeckung oder den Originalwert fuer PB8s Age-Gate waehlen. Deterministische Anpassungen werden als `ok_with_adjustments` protokolliert; Konflikte bleiben blockierende Manual-Review-Befunde. Jede erfolgreiche Konvertierung oeffnet einen ungespeicherten PB8-Backtest-Editor-Draft und erstellt oder ersetzt niemals selbst eine V8-Config. Der Migrationsreport bleibt am Draft und wird erst beim ausdruecklichen Klick auf **Save** oder **Save & Queue** neben die Config geschrieben. Das Backtest-Review blendet Live- und Optimize-Befunde aus, behaelt aber Strategy-Bot-Befunde bei, weil sie das simulierte Ergebnis beeinflussen. Bleiben echte kontextrelevante Felder offen, markiert der Draft verfuegbare strukturierte Felder rot; ungueltiger Output bleibt blockiert.

### Ergebnis-Charts

Ein Klick auf eine Zeile öffnet ein vollständiges Chart-Panel mit:
- **Equity-Kurve** (log-Skala umschaltbar)
- **Price (PBGui MarketData)**-Auswahl, um die Schlusskurse einer Result-Exchange/Coin-Kombination als gedämpfte gepunktete Linie auf einer kontrastierenden zweiten Y-Achse einzublenden; die Abdeckung wird gegen den sichtbaren Equity-Chart-Zeitraum geprüft, und partielle oder fehlende Daten werden neben der Auswahl angezeigt, während der Equity-Chart sichtbar bleibt
- **PnL** über Zeit, nach Symbol gruppiert, abzüglich erfasster Trading-Gebühren und auf den verbindlichen Fill-Zeitstempeln
- **TWE** (Total Wallet Exposure) Chart
- **Hedged PnL** falls vorhanden
- Vollständige **Analyse-Metriken** Tabelle
- **Config JSON** Viewer

📌 **Pin** drücken, um das Chart beim Durchsuchen anderer Ergebnisse sichtbar zu lassen.
📈 **Compare** drücken, um mehrere Ergebnisse auf einem Chart zu überlagern. Wähle unter **Version** die Option **All**, um PBv7-, PBv8- und PBv9-Ergebnisse gemeinsam auszuwählen. PBGui lädt jede Equity-Datei vom passenden Backend und kennzeichnet die Kurven mit ihrer Version.

### Re-Backtest Modal

Verfügbar über die **🔄 Backtest**-Schaltfläche in der Toolbar. Optionen:

| Option | Beschreibung |
|--------|-------------|
| **start_date / end_date** | Datumsbereich für den erneuten Lauf überschreiben |
| **starting_balance** | Startguthaben überschreiben |
| **Exchange(s)** | Zu verwendende Exchange(s) überschreiben |
| **📂 Use PBGui Market Data** | Wenn aktiviert, wird `ohlcv_source_dir` auf den PBGui-Datenpfad gesetzt |

Bei archivierten Ergebnissen verwenden diese Controls zunächst die Werte aus der archivierten `config.json`, einschließlich Enddatum und Market-Data-Auswahl. Das Deaktivieren von **Use PBGui Market Data** ist ein expliziter Override und wird beim Queue-Start nicht durch die globale Backtest-Einstellung ersetzt.

Die Datumsfelder verwenden denselben sichtbaren Kalender-Button und PBGui-Date-Picker wie der Backtest-Editor anstelle des nativen Browser-Datumssymbols.

---

## Panel: Archive

Community- und persönliche Config-Archive, gespeichert als Git-Repositories. Nur das als **My Archive** ausgewählte Archiv ist für PBGui beschreibbar. Andere Archive sind inhaltlich read-only: Durchsuchen, Importieren, Vergleichen, Re-Backtests und Pulls sind möglich, PBGui fügt dort aber keine Einträge hinzu, benennt oder löscht sie nicht und führt weder Commit noch Push aus. Sobald ein Clone lokale Änderungen hat, wird Pull vor jedem Remote-Kontakt blockiert; Änderungen in **My Archive** müssen zuerst gepusht oder anderweitig aufgelöst werden, während ein Dirty-Fremdarchiv unangetastet bleibt.

Die README-Vorschau unterstützt Markdown für Links, Bilder, Tabellen und Code. HTML aus dem Archiv erscheint als Text. Namen und Coin-Bezeichnungen behalten ihre Anführungszeichen.

### Archiv-Listenansicht

| Schaltfläche | Aktion |
|--------|--------|
| **⬇ Pull All** | Neueste Commits aus allen konfigurierten Archiven holen |
| **⬆ Git Push** | Änderungen aus **My Archive** committen und auf das Remote schieben |
| **+ Add Archive** | Neues Archiv über Name und Git-URL klonen |
| **⚙ Setup** | **My Archive**, Git-Identität, Token, Auto-Pull-Intervall und README-Text einstellen |
| **📋 Log** | Archiv-Sync-Log in schwebenden Panel öffnen |

Klick auf eine Archivzeile öffnet es und zeigt seine Ergebnisse. Die Zähler stammen aus `pbgui/archive_manifest.json`, wenn das Manifest gültig ist; andernfalls verwendet PBGui einen read-only Dateisystem-Scan.

PBGui leitet Archivziele aus der PB7-`config_version` ab; einen manuell editierbaren Archivpfad gibt es nicht. Backtest-Ergebnisse liegen unter `pbgui/configs/{config_version}/backtests/`, Optimize-Configs unter `pbgui/configs/{config_version}/optimize/`. Fehlende oder ungültige Versionen verwenden ein `unknown`-Verzeichnis plus Content-Fingerprint, um Kollisionen zu vermeiden.

Wenn **My Archive** sauber ist, migriert PBGui beim Öffnen des Panels einen begrenzten Batch alter Ergebnisse und prüft vor Add oder Push eine vollständige Migration. Ein Dirty Worktree oder ein fehlgeschlagener Git-Status blockiert die Migration, ohne bestehende Änderungen zu verwerfen. Die Statuszeile zeigt verbleibende Legacy-Einträge und lokal migrierte, noch zu pushende Änderungen.

### Archiv-Inhaltsansicht

Mit dem Augensymbol öffnest du die Diagramme eines archivierten Backtests. Das Archiv verwaltet sie getrennt von **Results**. Beim Sortieren und Neuladen bleiben die Diagramme dem jeweiligen Ergebnis zugeordnet.

Interaktive Ergebnis- und Vergleichsdiagramme nutzen beim erneuten Einblenden sowie nach Änderungen der Seitenleisten- oder Browsergröße automatisch die verfügbare Breite. Zoom, logarithmische Skala und gewählte Diagrammhöhe bleiben bei Breitenanpassungen erhalten.

Die Ansicht enthält die Tabs **Backtests**, **Optimize Settings** und nur für **My Archive** **Schedules**.

Der Tab **Backtests** besitzt einen eigenen **Columns**-Picker. Seine Auswahl wird getrennt vom lokalen Results-Panel gespeichert, damit eine kompakte Archivansicht die normale Results-Tabelle nicht veraendert.

| Schaltfläche | Aktion |
|--------|--------|
| **🏠 Archives** | Zurück zur Archiv-Liste |
| **🔄 Backtest** | Ausgewählte Configs als neue Backtests einreihen → wechselt zu Queue |
| **▶ Add to Run** | Live-Run erstellen |
| **📈 Compare** | Zur Vergleichsansicht hinzufügen |
| **🧮 Balance** | Ausgewähltes Ergebnis im Balance Calculator öffnen |
| **⚡ Calc Balance** | Balance direkt für genau ein ausgewähltes Archivergebnis berechnen |
| **🧬 Optimize from Result** | Genau ein ausgewähltes Ergebnis als ungespeicherten Optimize-Entwurf seiner PB7-, PB8- oder PB9-Version öffnen, mit Starting Seeds = self |
| **Refine Optimize Preset** | Ein lokales Optimize-Preset mit der PB7-/PB8-/PB9-Version des Ergebnisses vorbereiten und erstellen; Back to Archive stellt Quellauswahl und Filter wieder her |
| **🧬 Score Preview** | Archiv-Scoring ohne Schreibzugriff vorab anzeigen |
| **🗑 Delete Selected** | Ausgewählte Ergebnisse nur aus **My Archive** löschen |

Weitere Aktionen für **My Archive** sind Config-Gruppen umbenennen, **Retest & Replace**, Scores neu aufbauen, Git-Historie kompaktieren, Duplikate entfernen und **Remove Liquidated**. Liquidated Cleanup zeigt immer zuerst einen Dry Run und verlangt vor der verifizierten Löschung eine ausdrückliche Bestätigung. Geplante Retests ersetzen archivierte Ergebnisse erst nach einem erfolgreichen, nicht liquidierten Lauf.

Der Tab **Optimize Settings** kann archivierte Optimize-Configs aus jedem Archiv anzeigen oder importieren. Existiert der lokale Name bereits, stehen **Overwrite**, **Import as Copy** und **Cancel** zur Auswahl. Hinzufügen und Löschen archivierter Optimize-Configs ist auf **My Archive** beschränkt. Ein erneuter Export identischer Inhalte verwendet den bestehenden Fingerprint-Pfad und dessen Metadaten statt einer weiteren nummerierten Kopie.

---

## Panel: Legacy

Das **Legacy**-Panel ist für alte oder falsch abgelegte Ergebnisordner gedacht, die unter `pb7/backtests/*` liegen, aber nicht unter dem normal von PBGui verwalteten Baum `pb7/backtests/pbgui/*`.

Dieses Panel ist sinnvoll, wenn ein Backtest auf Disk fertig vorliegt, aber im normalen **Results**-Panel nicht erscheint, weil er in einen Legacy-Pfad wie `pb7/backtests/combined/...` geschrieben wurde.

### Toolbar-Aktionen

| Schaltfläche | Aktion |
|--------|--------|
| **↻ Refresh** | Legacy-Ergebnisordner erneut scannen |
| **🔄 Backtest** | Ausgewählte Legacy-Configs als neue Backtests erneut einreihen |
| **▶ Add to Run** | Live-Run aus der ausgewählten Legacy-Config erstellen |
| **📈 Compare** | Ausgewählte Legacy-Ergebnisse in einem gemeinsamen Vergleichschart überlagern |
| **🗑 Delete Selected** | Ausgewählte Legacy-Ergebnisordner von Disk löschen |

### Hinweise

- Die Tabelle unterstützt dasselbe Zeilen- und Drag-Selection-Verhalten wie **Results** und **Archive**.
- Ergebnisnamen werden bei Bedarf aus dem Verzeichnispfad abgeleitet, wenn der ursprüngliche Config-Name in der Legacy-Config nicht mehr sauber vorhanden ist.
- Mit **🔄 Backtest** lassen sich Legacy-Läufe wieder in den normal von PBGui verwalteten Workflow überführen.

---

## Typische Workflows

### Neuen Backtest ausführen
1. **Configs** → **+ New Config** → Config ausfüllen → **Add to Queue**
2. **Queue** → **⚙ Settings** → CPU einstellen, **Autostart** aktivieren → **Save**
3. Status-Badge beobachten: `queued` → `running` / `backtesting` → `complete`
4. 📜 in der Job-Zeile klicken, um das Live-Log in einem schwebenden Panel zu verfolgen
5. 📊 (grün) klicken nach Abschluss → springt zu Results

### Ergebnis erneut ausführen / verfeinern
1. **Results** → Ergebnis auswählen → **🔄 Backtest** → Datum/Balance anpassen → **OK**
2. **Queue** → Fortschritt überwachen

### Backtest-Ergebnis als Optimize-Draft verwenden
1. **Results** → genau ein Ergebnis auswählen → **🧬 Optimize from Result**
2. PBGui öffnet direkt den FastAPI-Optimize-Editor und nicht erst die Config-Liste
3. Der importierte Draft wird mit **Starting Seeds = self** vorbelegt, sodass der Optimize-Run mit genau dieser Config startet

### Community-Config verwenden
1. **Archive** → **⬇ Pull All** → Archiv öffnen → Configs auswählen → **🔄 Backtest**
2. **Queue** → überwachen; oder Autostart aktivieren
3. Nach Abschluss → **Results** zur Analyse

### Mehrere Ergebnisse vergleichen

Der AI-Assistent kann exakte verwaltete PB7-Backtest-Ressourcen ebenfalls in dieser Results-Compare-Ansicht oeffnen. Er kann die Auswahl durch 2-20 exakte Results ersetzen oder 1-20 neue Results zur aktuellen Auswahl hinzufuegen. PBGui loest dabei jeden sicheren Selektor eindeutig gegen die vollstaendig geladene Result-Liste auf, entfernt Duplikate aus der kombinierten Auswahl und verwendet denselben vorhandenen Vergleichschart statt generischer UI-Klickfolgen. Grosse Vergleiche reservieren zusaetzliche Zeilen oberhalb der Plotflaeche fuer die umgebrochene Legende, damit Result-Labels die Backtest-Kurven nicht verdecken.
1. **Results** → Ergebnisse auswählen → **📈 Compare**
2. Das Vergleichschart öffnet sich mit allen ausgewählten Equity-Kurven überlagert

### Speicherplatz freigeben (HLCVS-Cache)
1. **Queue** → **⚙ Settings**
2. **HLCVS Cache Cleanup** aktivieren, **Retention** und **Check interval** einstellen
3. **🧹 Clean Now** für sofortige Bereinigung klicken — die Toast-Meldung zeigt die freigegebenen MB
4. **Save** klicken, um den automatischen Zeitplan zu speichern

Wenn ein Suite-Szenarioeditor geoeffnet ist, erfordern Templates, Reset to Base und Apply Training Scenarios eine Bestaetigung, bevor ungespeicherte Aenderungen verworfen werden. Abbrechen behaelt den Entwurf bei.

Wenn Add to Run keinen Editorentwurf erstellen kann, zeigt Backtest den Serverfehler und behaelt die aktuelle Seite bei. Der Editor wird erst nach Erhalt einer gueltigen Entwurfs-ID geoeffnet.

Im visuellen Szenarioeditor bleibt der Zoom innerhalb der konfigurierten Daten. Ein erfolgreicher neuer Versuch entfernt frühere Fehler, und beim Abbrechen des Szenarioersatzes bleibt der offene Editor unverändert.

Die Ergebnisansicht behält passende Zeilen und den gewählten Config-Filter beim Nachladen bei. Schlägt die erste Ergebnisabfrage fehl oder läuft sie in einen Timeout, zeigt die Liste den Fehler statt dauerhaft „Loading results…“. Auch große Config-Auswahllisten werden zusammen aktualisiert; verfügbare Ergebnisse und Sortierung bleiben erhalten.

Archiv-Setup behält gespeicherte Token serverseitig. Ein leeres Tokenfeld erhält den gespeicherten Wert; **Clear stored token** entfernt ihn ausdrücklich. Native PB9-Archivzeilen verwenden ihren eigenen Ergebnisleser und ihre eigene Queue; **Retest & Replace** und tägliche/wöchentliche **Retest Schedules** unterstützen auch native PB9-Ergebnisse. Aktiviere für unbeaufsichtigte Ausführung den nativen PB9-Autostart.

## Live-Konten mit Backtests vergleichen

Markiere unter **Results** mindestens einen Backtest und öffne **Compare**. Wähle bei **Live account** bis zu sechs Dashboard-Konten. Mit **×** entfernst du ein Konto. Ohne Live-Konto erscheinen wieder Balance und Equity. Beim Neuladen desselben Vergleichs bleiben Auswahl und Skalierung erhalten. Änderst du die Backtests oder ihre Reihenfolge, wird die Live-Auswahl aufgehoben. KI-Migrationen öffnen zunächst nur Balance und Equity.

Ein Klick auf eine Zeile markiert sie oder hebt die Markierung auf. Ein Klick auf ein Symbol unter **Actions** bringt die zugehörigen Details unter dem Vergleich ins Blickfeld. Ein weiterer Klick auf dasselbe Symbol schließt die Details. Die Namenssuche und **Select All** berücksichtigen auch Zeilen außerhalb des sichtbaren Bereichs der gefilterten Liste.

Das Diagramm zeigt den gesamten täglichen Balance-Verlauf jedes Backtests und die verfügbaren Live-Daten in diesem Zeitraum. Nur die Tabelle und die Tagesdifferenzen nutzen gemeinsame UTC-Schlusswerte. Der laufende Live-Tag bleibt außen vor. **Normalize to first backtest** setzt alle Kurven am ersten gemeinsamen Tag auf die Balance des ersten Backtests. Die Tabelle zeigt Rendite, maximalen Rückgang der Tagesschlusswerte und geometrische Tagesrendite. **Δ** gibt die Differenz zum ersten Live-Konto in Prozentpunkten an. Beim Überfahren der Kurve siehst du die Differenz für den einzelnen Tag.

PBGui speichert pro Konto und UTC-Stunde den letzten von PBData gemeldeten Kontostand. Die Rendite verknüpft die realisierten Erträge zwischen den Messungen. **Unexplained net** zeigt die Summe der beobachteten Saldoänderungen, die sich nicht durch gebuchte Erträge erklären lassen. Das können Einzahlungen, Auszahlungen, Transfers oder Datenlücken sein. Ein Strich bedeutet, dass keine Messung möglich war. **Estimated days** zählt unzureichend abgedeckte Tage. Vor der ersten Messung rechnet PBGui vom frühesten bekannten Stand zurück. Diese Werte können durch Geldbewegungen verzerrt sein. Bei ausgeschalteter Normierung siehst du die Kontostände inklusive Geldbewegungen. Die Kennzahlen bleiben bereinigt. Offene Verluste und untertägige Rückgänge sind im Drawdown nicht enthalten.
