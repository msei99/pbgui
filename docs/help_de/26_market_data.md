# Market Data

Öffne **Information → Market Data → Settings → Coin Refresh**. Die Auswahl **Exchange** bestimmt das lokale Coin-Data-Mapping für die Coin-Auswahl und die Verfügbarkeitsprüfung des nativen **Build Best 1m**. Das Öffnen der Einstellungen fragt Hyperliquid nicht ab und erzeugt keinen Coin-Data-/CMC-Client. Downloads behalten ihre operative Livevalidierung; eine lokale Option garantiert nicht, dass die Börse einen späteren Download akzeptiert.

Coin-Optionen folgen unmittelbar dem zuletzt lokal veröffentlichten Mapping. Sichtbare Settings prüfen Optionen und Tiingo-Status/Verbrauch automatisch alle 15 Sekunden sowie bei der Rückkehr zur Seite. Ungespeicherte Formularwerte, ausgewählte Coins, Fokus und Coin-Filter bleiben dabei erhalten. Exchange, Settings-Unterbereich und Coin-Filter werden beim Browser-Neuladen wiederhergestellt; geheime Felder und ungespeicherte Formularentwürfe werden nicht im Browser gespeichert.

Beim Exchange-Wechsel während eines Settings-Saves bleibt das Formular gesperrt, bis der Save beendet und der zuletzt gewählte Exchange geladen ist. Der laufende Save gehört weiterhin zum ursprünglichen Exchange. Bei aktivem Auto-Enable markieren neu verfügbare Coins das Formular nicht als bearbeitet; die Rücknahme einer tatsächlichen Feldänderung stellt den unveränderten Zustand wieder her.

Ohne Mapping zeigen Settings die fehlende Coin-Data-Verfügbarkeit und behalten die gespeicherte Auswahl. Gewöhnliche Einstellungen bleiben speicherbar; Auto-Enable leitet aus fehlenden oder leeren Optionen keine leere Auswahl ab. Der übliche Coin-Data-Ablauf veröffentlicht ein Mapping. Ein ausgewählter Coin, der aus einem verfügbaren Mapping entfällt, bleibt als **(unavailable)** sichtbar, bis du die Auswahl änderst. Bei Lesefehlern bleibt der letzte gültige Anzeigestand mit Fehlermeldung erhalten; weitere Versuche erfolgen automatisch. Der Server meldet veraltete Daten nicht als erfolgreichen Lesezugriff. Best 1m legt bei unlesbarem Mapping keine Jobs an.

Unter Status ist Refresh Now während einer laufenden, vorgemerkten oder gerade angeforderten Aktualisierung deaktiviert. Aktionsfehler werden auch bei nicht als JSON gelieferten Serverfehlern angezeigt. Delete by Date erlaubt nur eine Bestätigung/Löschung gleichzeitig; bei Löschfehlern schließt der Datumsdialog und der Fehler erscheint als Toast und in der Sidebar.

Die Aktionen Delete, Retry und Requeue im Hyperliquid-Auftragsverlauf zeigen HTTP- und Verbindungsfehler sichtbar an.

Das Loeschen eines Hyperliquid-Verlaufsjobs erfordert eine Bestaetigung, bevor der Job und seine Logs entfernt werden. Cancel behaelt den Job; wiederholte Klicks koennen waehrend der Bestaetigung oder Anfrage keine doppelten Loeschungen ausloesen.

Beim Wechsel der Börse mit ungespeicherten Einstellungen erscheint eine Bestätigung. **Keep editing** behält die aktuelle Börse und Änderungen bei; **Discard and switch** verwirft sie und lädt die andere Börse.

Diese Seite steuert die PBGui-Market-Data-Workflows für Hyperliquid, Binance USDM, Bybit, OKX und Bitget: l2Book-Archiv-Downloads, TradFi-Symbol-Mapping, 1m Auto-Refresh-Loops und Build best 1m OHLCV Jobs.

## Empfohlener Workflow — Best Practice

Das ist der schnellste und speichereffizienteste Weg, damit alle Coins aktuell sind und Backtests sofort starten.

### Schritt 1 — Alle Coins für Auto-Refresh aktivieren

1. **Settings (Binance USDM Latest 1m Auto-Refresh)** öffnen → Filter leeren → **Select visible** → **Save**
2. **Settings (Latest 1m Auto-Refresh) — Hyperliquid** öffnen → Filter leeren → **Select visible** → **Save**
3. Exchange-Dropdown auf **Bybit** umschalten → **Settings (Bybit Latest 1m Auto-Refresh)** öffnen → Filter leeren → **Select visible** → **Save**
4. Für **OKX** und **Bitget** wiederholen, wenn deren lokale 1m-Datensätze verwendet werden.

Damit sind alle Coins für den fortlaufenden Update-Loop registriert. Der Loop hält die letzten Tage automatisch aktuell — nach dem ersten vollständigen Download ist kein weiterer manueller Eingriff nötig.

Antworten der Settings-API enthalten additiv ein `apply`-Objekt mit `timing`,
`restart_required` und einer sicheren `message`. Latest-1m-Einstellungen
gelten im nächsten PBData-Zyklus; Archivpfade und TradFi-Profile werden bei der
nächsten Operation gelesen. Daraus folgt weder ein globaler Market-Data-Watcher
noch ein erforderlicher Dienstneustart.

### Schritt 2 — „Build best 1m all" für den initialen Backfill starten

Unter **Build best 1m OHLCV** auf **Build best 1m all** klicken (oder alle Coins auswählen und abschicken).

Damit wird ein Background-Job pro Exchange gestartet, der die komplette Historie von Inception bis heute herunterlädt:

| Exchange | Download-Methode | Erwartete Dauer (erstmaliger Download) |
|---|---|---|
| **Binance** | Parallele monatl. + tägl. ZIPs (data.binance.vision) + CCXT-Lückenfüllung | ~2–4 Stunden (~550 Coins) |
| **Bybit** | CCXT (async) | ~3 Stunden (~550 Coins) |
| **OKX** | Offizielle Archiv-ZIPs plus REST-Reparatur | abhängig von ausgewählten Coins und Historie |
| **Bitget** | Nur REST `USDT-FUTURES`, optional verteilt | ~7–9 Minuten für die vollständige BTC-Historie auf einem Downloader |
| **Hyperliquid** (Crypto) | l2Book-Archiv + 1m\_api-Konvertierung | abhängig von der l2Book-Archivgröße |
| **Hyperliquid** (XYZ Stock-Perps) | Tiingo IEX/FX 1m | abhängig von der Anzahl gemappter Symbole + Tiingo-Quota |
**Gemessene Werte aus echten Jobs:**
- Binance LINK (6+ Jahre, 2 239 Tage, 74 monatliche ZIPs): **41 Sekunden** mit parallelem ZIP-Download
- Binance alle ~550 Coins (parallele ZIPs): **geschätzt 2–4 h** (Hochrechnung: Ø Coin ~3 Jahre ≈ 24 monatliche ZIPs → ~20 s/Coin)
- Bybit alle 548 Coins (CCXT, gemessen): **~3 h** (BTC allein = 102 min, kurze Coins anteilig wenig)
- Bitget BTC ab Inception (nur REST, gemessen): **~8 min 39 s** für 3,66 Millionen Candles; die Laufzeit für mehrere Coins hängt von Auswahl und optionalen Downloadern ab.

Beide Jobs laufen im Hintergrund. Browser schließen und später zurückkommen ist problemlos. Im **Running**-Panel kann der Fortschritt beobachtet werden.

### Schritt 3 — Letzten abgeschlossenen Job prüfen

Nach Abschluss des Jobs den **Done**-Eintrag im Job-Panel öffnen und **🔍** (Raw JSON) anklicken. Prüfen:
- `status: done` (nicht `failed`)
- `last_result.days_checked` — entspricht der erwarteten Abdeckung
- `last_result.minutes_written` > 0
- Eventuelle `notes`-Einträge (z. B. `monthly_download_failed=...` bedeutet, dass der Daily-ZIP-Fallback für diesen Monat verwendet wurde — normal, wenn das neuste Monats-ZIP noch nicht veröffentlicht ist)

### Schritt 4 — Auto-Refresh hält Daten aktuell

Nach dem initialen Backfill ist das tägliche Update automatisch:

- Binance: letzte **2–7 Tage** werden per CCXT alle 3 600 s (1 h) pro Zyklus aktualisiert
- Bybit: letzte **2–7 Tage** werden per CCXT alle 3 600 s (1 h) pro Zyklus aktualisiert
- OKX: letzte **2–7 Tage** werden alle 3 600 s (1 h) pro Zyklus aktualisiert
- Bitget: letzte **2–7 Tage** werden per öffentlichem REST alle 3 600 s (1 h) pro Zyklus aktualisiert
- Hyperliquid: letzte **2–4 Tage** werden per API alle 1 800 s (30 min) pro Zyklus aktualisiert

Für sofortiges Update auf **⏩ Run now** im jeweiligen **Market Data Status**-Panel klicken.

### Warum diese Vorgehensweise

- **Minimaler Speicherbedarf** — Daten werden als komprimierte `.npz`-Dateien gespeichert (eine pro Tag und Coin); `.npz` ist ~35% kleiner als der unkomprimierte `.npy`-Cache von PB7 — z. B. BTC/USDT Binance: **61 MB** (pbgui `.npz`, Sep 2019 – heute) vs **89 MB** (PB7 `.npy`-Cache, Dez 2019 – heute)
- **Backtests starten sofort** — kein On-Demand-Fetch nötig; die lokalen Dateien sind fertig aufgebaut
- **Inkrementell** — bei einem erneuten „Build best 1m all" werden bereits vollständige Tage übersprungen (Pre-Scan), nur neue Daten werden heruntergeladen
- **Kein doppelter Speicher** — eine `.npz` pro Tag und Coin ersetzt jede frühere partielle Version

---

## Seitenaufbau

Die Expander erscheinen in dieser Reihenfolge:
1. Settings (Latest 1m Auto-Refresh) für die gewählte Exchange
2. Market Data Status für die gewählte Exchange
3. Build best 1m OHLCV
4. TradFi Symbol Mappings
5. Download l2Book from AWS (nur Hyperliquid)

## Market-Data-Seite

Die Seite `Market Data` läuft jetzt direkt auf der FastAPI-Implementierung und teilt den Bereich `Settings` in der Sidebar in drei klare Unterbereiche auf:

Die Sidebar selbst ist jetzt reine Navigation: Sie enthält nur die Hauptbereiche der Seite plus die kontextbezogenen `Settings`-Aktionen, aber keine separate Overview- oder Status-Infofläche mehr.

- `Coin Refresh` — Exchange-Refresh-Einstellungen und der Enabled-Coins-Workflow
- `AWS / l2Book` — Hyperliquid-Archiv- und Download-Einstellungen
- `TradFi / Tiingo` — serverseitiger Tiingo-Profilstatus und TradFi-Mapping-Steuerung

Der gemeinsame `Guide`-Button auf dieser Seite öffnet dieses `Market Data`-Thema direkt in einem Overlay innerhalb der Seite, sodass die aktuelle Market-Data-Ansicht beim Lesen sichtbar bleibt.

Die Sidebar zeigt keinen separaten Bereich `Actions` mehr. Stattdessen gibt es dort direkte Shortcuts, die innerhalb der Seite bleiben:

- `OHLCV Data` bleibt ebenfalls vollständig in FastAPI: Wenn dieses Panel aktiv ist, zeigt die Sidebar datasetspezifische Buttons für die gewählte Exchange statt interner Tabs.
- `Build Best 1m` öffnet ein eigenes FastAPI-Panel für die aktuell gewählte Exchange.
- `Download l2Books` öffnet bei `Hyperliquid` direkt das eingebettete Hyperliquid-Data-Actions-Panel.

`Build Best 1m` und `Download l2Books` verwenden jetzt außerdem dieselbe aktive Button-Markierung wie die übrigen Market-Data-Sidebar-Einträge, sodass der aktuell geöffnete Shortcut-Bereich direkt in der Sidebar sichtbar bleibt.

Innerhalb dieses FastAPI-`Best 1m`-Panels nutzt Hyperliquid die vollständige Download-/Build-Komponente weiter, aber fokussiert: `Best 1m` zeigt nur den Build-Inhalt, und `Download l2Books` zeigt nur den Download-Inhalt. Die zusätzliche äußere Header-Karte, die Fenster-in-Fenster-Optik und auch der Expander-Kopf entfallen dort, sodass nur noch der eigentliche Formularinhalt sichtbar bleibt.

Hyperliquid `Best 1m` folgt jetzt auch den neueren FastAPI-Editor-Mustern: Für den Build-Zeitraum wird derselbe Popup-Kalender wie in den Backtest-/Optimize-Editoren verwendet, und die Coin-Auswahl erscheint als mehrspaltiges Enabled-Coins-Grid mit `Filter enabled coin list`, `TradFi only`, `No downloaded history`, `Select visible` und `Clear all` statt des alten kompakten Dropdowns. XYZ-Build-Optionen sind auf kanonische Mappings mit nutzbarem Tiingo- oder Tiingo-FX-Ticker begrenzt; `pending`, `no_provider` und `delisted` werden nicht angeboten, weil der Downloader sie nicht laden kann. Bei XYZ-Coins behält `No downloaded history` Symbole ohne eine einzige Tiingo-gestützte `other_exchange`-Minute im lokalen Source-Index. Ein einzelner aktueller Hyperliquid-Tag blendet einen Coin, dessen historischer Backfill noch fehlt, dadurch nicht aus. Beide Schalter lassen sich mit dem Textfilter kombinieren. Die sichtbaren Coin-Zeilen sind jetzt direkt anklickbar und unterstützen zusätzlich Maus-Drag-Selektion, damit größere Bereiche ohne Checkbox-Klicks markiert oder entfernt werden können. Auch schnelle Drag-Bewegungen interpolieren jetzt die Zwischenzeilen, sodass beim zügigen Durchziehen keine Coins mehr übersprungen werden.

Hyperliquid `Download l2Books` verwendet jetzt ebenfalls genau dieses Coin-Grid-Muster statt des alten kompakten Dropdowns. Du kannst die aktivierten Coins filtern, sichtbare Zeilen direkt anklicken, den aktuell gefilterten Ausschnitt gesammelt auswählen, die explizite Auswahl zurücksetzen oder per Maus-Drag größere Download-Bereiche schnell durchziehen. `XYZ-*`- bzw. TradFi-Symbole werden dort ausgefiltert, weil es für sie keinen Hyperliquid-l2Book-Archivdownload gibt. Wenn keine explizite Auswahl gesetzt ist, werden weiterhin alle verbleibenden downloadbaren Coins eingereiht.

Wird eine Hyperliquid-Download- oder Best-1m-Build-Anfrage abgelehnt, zeigt das Action-Panel den Servergrund als Fehler. Eine abgelehnte Anfrage wird nie als eingereihter Null-Coin-Job gemeldet.

Das fokussierte Hyperliquid-Panel passt beim Wechsel zwischen `Best 1m` und `Download l2Books` jetzt außerdem seine eingebettete Höhe korrekt neu an, sodass die kürzere Download-Ansicht keinen leeren Restbereich und keinen zusätzlichen Scrollbalken der zuvor höheren Build-Ansicht mehr mitzieht.

Die eingebettete Hyperliquid-Ansicht vermeidet jetzt außerdem einen zweiten internen Seiten-Scrollbalken, sodass das Scrollen auf der eigentlichen Market-Data-Seite bleibt und nicht zwischen Seite und fokussiertem Panel aufgeteilt wird.

Für Binance, Bybit, OKX und Bitget nutzt die Coin-Auswahl direkt ein Settings-ähnliches Available-Coins-Grid im FastAPI-Panel: `Filter available coin list` schränkt das Grid ein, `Select visible` übernimmt den aktuell gefilterten Ausschnitt, `Clear all` setzt die explizite Auswahl zurück, und du kannst mit der Maus über sichtbare Coin-Zeilen ziehen, um größere Bereiche schnell zu markieren oder wieder zu entfernen. Schnelle Drag-Bewegungen füllen auch die Zwischenzeilen. Wenn die Auswahl leer bleibt, werden alle verfügbaren Coins eingereiht; eine explizite Auswahl begrenzt den `Best 1m`-Job auf genau diese Coins.

Diese FastAPI-`Best 1m`-Ansicht startet für Binance, Bybit, OKX und Bitget direkt mit den eigentlichen Build-Feldern. Der redundante Einleitungskopf mit Text und der zusätzliche obere `Refresh`-Button wurden entfernt.

Für Binance, Bybit, OKX und Bitget zeigt das FastAPI-`Best 1m`-Build-Panel direkt unter dem vollständigen Build-Formular den gefilterten Job Monitor an. Damit bleiben eingereihte, laufende, erfolgreiche und fehlgeschlagene Jobs der gewählten Exchange sichtbar, ohne in das separate Activity-Log-Panel wechseln zu müssen.

Dieser Build-Bereich ist jetzt außerdem flacher aufgebaut: Der Coin-/Build-Teil sitzt nicht mehr in einer zusätzlichen abgerundeten Kartenhülle, und der eingebettete Job Monitor blendet seinen Standalone-Seitenkopf aus, sodass die Ansicht wie ein durchgehendes Market-Data-Panel wirkt.

Dieser eingebettete Job Monitor wächst jetzt außerdem mit seiner eigenen Inhaltshöhe mit, sodass im Monitorbereich kein zweiter unnötiger Scrollbalken mehr erscheint, während die äußere Market-Data-Seite bereits scrollbar ist.

Die URL des eingebetteten Monitors trägt jetzt zusätzlich die aktuelle PBGui-Serial als Cache-Buster. Dadurch lädt das iframe nach Frontend-Updates auch wirklich die neue `jobs_monitor.html`, und neue Aktionen wie `View` bleiben nicht mehr an einer alten gecachten Monitor-Version hängen.

Hyperliquid verwendet statt dieses gemeinsamen iframes eine eigene Inline-Data-Actions-Seite. Dieser Inline-Job-Monitor zeigt jetzt ebenfalls die `View`-Aktion für aktive, erfolgreiche und fehlgeschlagene Jobs an, sodass dieselbe Detailansicht wie unter `System -> Services` verfügbar ist. Pending-Zeilen in beiden Monitor-Varianten bieten jetzt zusätzlich `Run`; damit wird ein zusätzlicher manueller Parallel-Slot für denselben Job-Typ angefordert, sodass genau ein ausgewählter Pending-Job neben dem bereits laufenden Job dieses Typs starten kann. Aktive Zeilen bleiben jetzt außerdem in einer stabilen Queue-/Start-Reihenfolge, sodass Live-Progress-Updates zwei laufende Jobs nicht mehr ständig gegeneinander umsortieren. `View`- und `Log`-Dialoge sind jetzt ebenfalls auf den sichtbaren Browser-Viewport begrenzt und berücksichtigen zusätzlich sowohl die Browser-Scrollposition als auch clippende Eltern-Panels wie den scrollbar eingebetteten `Build Best 1m`-Bereich, sodass der Close-Button innerhalb des tatsächlich sichtbaren Monitorbereichs bleibt statt darüber zu öffnen.

Beide Monitor-Varianten rendern Job-Payloads, Fortschrittswerte und Backend-Fehler strikt als Text, waehrend Karten, Buttons, Dialoge und Expander unveraendert bleiben. Unerwartete Werte aus gespeicherten Jobs oder externen Fehlermeldungen koennen dadurch nicht als ausfuehrbares Seiten-Markup interpretiert werden. Im gemeinsamen Monitor bleiben Run- und Cancel-Aktionen sichtbar in Bearbeitung und koennen bis zum Eintreffen eines frischen Jobstatus nicht doppelt gesendet werden. Auch das massenhafte Loeschen laeuft nur einmal gleichzeitig und aktualisiert den betroffenen Tab vor der Erfolgsmeldung.

Auch seine Aktionsdialoge sind jetzt im Seitenstil eingebettet: Cancel-, Delete-, Retry-, Requeue- und Bulk-Delete-Bestätigungen fallen nicht mehr auf browsernative Popup-Fenster zurück.

Das FastAPI-Panel `OHLCV Data` bündelt den kompletten Datenprüfungsablauf an einer Stelle. Für die gewählte Exchange erscheinen die Dataset-Buttons direkt in der Sidebar: `1m`, `PB7 cache`, `PB8 cache` und `PB9 cache` sind immer verfügbar, auf Hyperliquid zusätzlich `1m_api` und `l2Book`. Im Hauptbereich erscheinen Summary-Metriken, eine filterbare Inventory-Tabelle, Delete-Tools für schreibbare Datasets, eine Coverage-Heatmap, bei Verfügbarkeit eine Minute-Heatmap und optional ein OHLCV-Detailchart. Alle drei Passivbot-Cache-Ansichten sind read-only und bleiben getrennt, auch wenn Exchange, Timeframe und Coin identisch sind.

Exchange, Dataset, Filter, Sortierung, ausgewählte Zeilen, Minuten-Monat und ein geöffneter Chart werden in diesem Browser je Exchange und Dataset gemerkt und nach einem Neuladen wiederhergestellt. Gibt es einen ausgewählten Eintrag nicht mehr, weist die Seite darauf hin.

#### PB8 cache und PB9 cache

Diese Ansichten zeigen die Kerzendateien, die in den lokalen PB8- und PB9-Installationen tatsächlich vorhanden sind. PBGui liest sie nur: Es konvertiert, kopiert, erstellt und löscht dort nichts, deshalb gibt es hier keine Lösch- und Build-Aktionen. Die Spalte `store` unterscheidet die beiden wiederverwendbaren Kerzenbestände:

| Store | Ort unter `caches/` | Inhalt |
| --- | --- | --- |
| Live candles | `ohlcv` | Tagesdateien des Live-Bots, meist `1m` und `1h`, mit Open, High, Low, Close und Volumen |
| Candle store | `ohlcvs` | Monatsdateien, die für Backtests und Optimierungen geladen wurden, mit High, Low, Close und Volumen |

Vorbereitete Backtest-Arrays in `hlcvs_data` sind interne Berechnungscaches. Market Data liest und listet sie nicht, zählt ihre Größe nicht mit und liefert dafür keine Charts oder Heatmaps. Die Dateien bleiben für Passivbot erhalten. Temporäre Materialisierungen und Lock-Dateien sind ebenfalls ausgeschlossen. Alle Zeiten sind UTC.

- `first candle`, `last candle` und `candles` beschreiben gespeicherte Kerzen. `coverage %` ist der Anteil der gespeicherten Kerzen zwischen der ersten und der letzten, `incomplete days` zählt die Tage in diesem Bereich, an denen mindestens eine Kerze fehlt. Dateinamen, Dateigrößen und Zeilenzahlen gelten nie als Nachweis: Doppelte Zeitstempel zählen einmal, Kerzen mit ungültiger Zeit oder ungültigem Preis werden ignoriert und gemeldet.
- `status` ist `ok`, `gaps` (im Bereich fehlen Kerzen), `partial` (etwas ließ sich nicht bestätigen), `damaged`, `unsupported` oder `empty`, gefolgt vom Grund.

Wähle eine einzelne Zeile für ihre Coverage-Heatmap. Für `1m`-Daten gibt es zusätzlich eine Minuten-Heatmap, und der `OHLCV chart` lässt sich öffnen. Nur Live candles enthalten einen Open-Preis, deshalb erscheinen die anderen Speicher als Close-Linie mit High und Low beim Überfahren. Das Lesen vieler Jahre an Minutendaten kann mehrere Sekunden dauern.

Die geöffnete Ansicht prüft alle 30 Sekunden und beim Zurückkehren in den Tab, ob sich Caches geändert haben. Auswahl und Filter bleiben erhalten. Hat sich der ausgewählte Eintrag geändert, laden Heatmap und geöffneter Chart die neuen Kerzen; der Chart behält Zoom, Ausschnitt und Werkzeug, nur ein ganz herausgezoomter Chart wächst mit den Daten.

Dieses FastAPI-OHLCV-Detailchart nutzt Lazy-Zoom-Laden. Das Iframe lädt anfangs nur grobe Layer, dadurch öffnen lange Historien wieder zuverlässig, und feinere Kerzen werden beim Reinzoomen gezielt nachgeladen statt den kompletten `15m`-/`5m`-/`1m`-Pyramiden-Block sofort einzubetten.

Auch das Iframe-Template selbst wird jetzt wieder als echtes HTML/JS ausgeliefert, sodass der Chart nicht mehr wegen versehentlich escapeter Anführungszeichen im eingebetteten Script auf einem leeren `Loading chart...`-Panel stehen bleibt.

In Hyperliquid `OHLCV Data` → `l2Book` gibt es jetzt zusätzlich einen standardmäßig ausgeschalteten Toggle neben `Select All` / `Deselect`, der aktivierte non-XYZ Coins ohne jegliche l2Book-Dateien mit in die Tabelle aufnimmt. Dadurch lassen sich Coins mit komplett fehlender l2Book-Abdeckung direkt in der Inventory-Tabelle erkennen, statt nur Coins zu sehen, für die bereits mindestens eine Archivstunde vorhanden ist.

Die `OHLCV Data`-Sidebar bleibt jetzt wieder button-only. `Delete older than` wurde durch `Delete by Date` ersetzt; ein Klick darauf öffnet ein kleines Fenster mit Date-Picker und Löschvorschau, statt diesen Zusatzblock dauerhaft in der Sidebar einzublenden.

Dieses Fenster folgt jetzt außerdem stärker dem klareren Datumsfeld-Muster aus dem Backtest-Editor: Das Cutoff-Feld hat einen gut sichtbaren Kalender-Button, und der aktuelle Löschumfang zeigt die ausgewählten Coin-Namen in einer kleinen scrollbaren Liste, damit Mehrfachlöschungen vor dem Bestätigen eindeutig bleiben.

Auch die letzte Löschbestätigung bleibt jetzt im PBGui-Stil: Statt des browsernativen Popups öffnen Delete-Aktionen ein zentriertes Bestätigungsfenster mit aktuellem Scope und, falls passend, den ausgewählten Coins.

Sobald du in `OHLCV Data` einen oder mehrere Coins auswählst, erscheint in der Sidebar jetzt die Queue-Aktion passend zum aktuellen Dataset-View. In `1m`, `1m_api` und `PB7 cache` bleibt das `Build best 1m` für die ausgewählten Coins auf der aktuellen Exchange. `PB8 cache` und `PB9 cache` bieten keine Queue-Aktion. In Hyperliquid `l2Book` erscheint stattdessen eine l2Book-Download-Queue-Aktion für genau diese ausgewählten Coins, sodass dort nicht mehr der unpassende Best-1m-Job angeboten wird. Die Inventory-Sidebar selbst ist jetzt button-only: Queue-/Delete-Bestätigungen und Fehler bleiben nicht mehr als persistente Sidebar-Hinweise stehen, sondern laufen über die normalen Toast-/Notification-Meldungen bzw. die vorhandenen Bestätigungsdialoge. Die sichtbaren Coin-Beschriftungen in diesem Inventory-Bereich zeigen jetzt außerdem nur noch den Short-Namen, also in Tabelle, Sidebar-Aktionsbuttons sowie in den Heatmap-/OHLCV-Beschriftungen.

In `PB7 cache`, `PB8 cache` und `PB9 cache` gibt es oberhalb der Tabelle einen kleinen Timeframe-Schnellfilter direkt neben `Select All` und `Deselect`. Damit kannst du vor der Auswahl zwischen `all`, `1m` und `1h` umschalten, sodass Short-Name-Dubletten wie `ADA` getrennt nach Cache-Timeframe eingegrenzt werden können. `PB8 cache` und `PB9 cache` haben zusätzlich einen `Store`-Filter, sobald mehr als ein Speicher Einträge enthält.

In den Hyperliquid-Inventory-Views unterstützt der Typ-Filter jetzt zusätzlich `xyz only`, `xyz mapped` und `xyz not mapped`. Außerdem zeigt die Tabelle dort eine Spalte `mapping`, damit du direkt den effektiven TradFi-Mapping-Status für jedes sichtbare XYZ-Instrument siehst, also z. B. `mapped`, `no provider` oder `pending`. Aktive XYZ-Instrumente werden dabei nicht mehr nur wegen eines veralteten Eintrags in `tradfi_symbol_map.json` als `delisted` angezeigt; solange das aktuelle Hyperliquid-Mapping den Coin noch führt, löst PBGui jetzt einen aktiven Nicht-`delisted`-Status auf.

Die Inventory-Tabelle verwendet jetzt außerdem dasselbe Maus-Selektionsverhalten wie die FastAPI-Tabellen in Backtest/Optimize: Ein Klick toggelt genau eine Zeile, ein Drag über mehrere Zeilen fügt einen zusammenhängenden Bereich hinzu oder entfernt ihn wieder, und `Select All` markiert nur die aktuell nach Filter sichtbaren Zeilen.

Zusätzlich sind die Spaltenköpfe der Inventory-Tabelle jetzt sortierbar. Ein Klick auf einen Header schaltet für die aktuell sichtbaren Zeilen in dieser Dataset-Ansicht zwischen aufsteigender und absteigender Reihenfolge um.

## Copy Data

Mit **Copy Data** kopierst du lokale OHLCV-Dateien aus diesem PBGui-`data/ohlcv`-Baum per SSH/`rsync` auf einen anderen PBGui-Host.

- **SSH command without target** — der SSH-Befehl, den rsync als Remote-Shell verwendet. Das finale Ziel gehört nicht in dieses Feld. Unterstützt werden `ssh`, `ssh -p 2222`, `ssh -J user@jump-host` und `ssh -J user@jump-host -p 2222`; Shell-fähige Optionen wie `-o ProxyCommand` werden abgewiesen.
- **Remote target** — das finale SSH-Ziel für rsync, z. B. `user@target-host`, `target-host`, `localhost` bei einem Reverse-Tunnel oder ein SSH-Config-Alias.
- **Destination data/ohlcv root** — absoluter `data/ohlcv`-Root auf dem Zielhost. Leer lassen, wenn der Ziel-PBGui denselben Pfad wie diese Maschine nutzt.

Copy-Jobs aktualisieren neue und geänderte Dateien. Sie verwenden niemals `--delete`; Dateien, die nur auf dem Optimizer-System liegen, bleiben daher unverändert.

Nutze zuerst **Test connection** für einen read-only SSH- und Zielpfad-Check. Dabei werden keine Verzeichnisse angelegt und keine Dateien kopiert.

Nutze **Dry run** vor dem echten Kopieren, wenn du den exakten Zielpfad und die geschätzte rsync-Übertragung prüfen willst. Der Dry Run reiht einen Background-Job mit `--dry-run --stats --itemize-changes` ein, überspringt remote `mkdir`, schreibt keine Dateien und protokolliert die rsync-Statistik pro Exchange im eingebetteten Copy Job Monitor.

### Copy Schedules

Mit **Copy Schedules** hältst du ein oder mehrere Optimizer-Systeme automatisch aktuell. Der Zeitplan speichert den aktuellen SSH-Befehl, das Remote-Ziel, den Zielpfad und die Exchange-Auswahl.

- Einen Namen und ein Intervall von 1 bis 168 vollen Stunden eingeben.
- Den Zeitplan aktivieren und **Save schedule** klicken. Der erste automatische Copy-Lauf startet nach einem vollständigen Intervall.
- **Run now** startet sofort einen Copy-Job mit den gespeicherten Einstellungen.
- **Edit** lädt einen Zeitplan zurück in das Copy-Data-Formular. Dort können Ziel, Exchanges, Intervall oder Aktivstatus geändert und erneut gespeichert werden.
- **Delete** zeigt vor dem endgültigen Entfernen eine Bestätigung mit Name, Ziel und Intervall. **Cancel**, die Schließen-Schaltfläche oder Escape lassen den Zeitplan unverändert. Ist er nicht mehr in der angezeigten Liste vorhanden, zeigt PBGui eine Meldung und gleicht die Liste automatisch ab, ohne eine Löschanfrage zu senden.
- Zeitpläne bleiben über API-Neustarts erhalten. Ein Zeitplan startet keinen zweiten Copy-Lauf, solange sein vorheriger Job noch pending oder running ist.

Jeder automatische oder manuelle Zeitplan-Lauf erscheint wie ein normaler Copy-Job im eingebetteten Copy Job Monitor. Solange sein eigener Copy-Job aktiv ist, kann der Zeitplan nicht gelöscht werden; der detached Copy-Worker selbst läuft auch über einen API-Neustart sicher weiter.

## Settings (Latest 1m Auto-Refresh) — Hyperliquid

Steuert den automatischen 1m-Candle-Refresh-Loop für Hyperliquid-Symbole.

Die lokale Settings-Coinliste enthält aktive HIP-3-Märkte aller gemappten DEXe, einschließlich PARA und MKTS, ohne Live-Metadaten abzufragen. Doppelpunkt- und Bindestrich-Aliase verwenden denselben Settings-Schlüssel und dasselbe Datenverzeichnis; der vollständige Ticker bleibt erhalten (beispielsweise `para:FOOUSD` und `PARA-FOOUSD`). Candle-Abfragen lösen nur den angeforderten DEX auf; die XYZ-TradFi-Zuordnung bleibt getrennt. Bestehende XYZ-Datenverzeichnisse bleiben unverändert; Verzeichnisse werden nicht verschoben.

Fehlt in einer älteren Mapping-Zeile der Coinname, kann Hyperliquid das CCXT-Symbol mit HIP-3-Kontext verwenden. Andere Exchanges behalten ihren nativen Marktsymbol-Fallback; ein zusätzliches CCXT-Anzeigesymbol macht aus `BTC` dadurch keinen fehlerhaften Paarnamen.

- **Enabled coins** — Multiselect aus allen bekannten Hyperliquid-Symbolen
- **Filter leeren + Select visible / Clear all** — alle Coins schnell aktivieren oder deaktivieren
- **Cycle interval (s)** — wie oft alle aktivierten Coins aktualisiert werden (Standard: 1800s)
- **Pause between coins (s)** — Pause zwischen Coins um Rate-Limits zu vermeiden (Standard: 0,5s)
- **API timeout per coin (s)** — Timeout pro Coin (Standard: 30s)
- **Min / Max lookback days** — Fenster für den letzten Fetch (Standard: 2 / 4 Tage)
- Änderungen werden in `pbgui.ini` gespeichert und im nächsten Zyklus wirksam — kein Neustart nötig.

Hyperliquid-Latest-1m-Catch-up-Requests können jetzt korrekt das volle konfigurierte 4-Tage-`candle_snapshot`-Budget reservieren. Zuvor konnte ein Burst-Cap-Mismatch im lokalen Rate-Limiter wiederholte `budget_timeout`-Resultate erzwingen, obwohl der API-Request selbst gültig war.

## Settings (Binance USDM Latest 1m Auto-Refresh)

Steuert den automatischen 1m-Candle-Refresh-Loop für Binance USDM Perpetuals.

- **Enabled coins** — Multiselect aus allen bekannten Binance USDM Coins
- **Filter leeren + Select visible / Clear all** — alle Coins schnell aktivieren oder deaktivieren
- **Cycle interval (s)** — wie oft alle aktivierten Coins aktualisiert werden (Standard: 3600s)
- **Pause between coins (s)** — Pause zwischen Coins (Standard: 0,5s)
- **API timeout per coin (s)** — Timeout pro Coin (Standard: 30s)
- **Min / Max lookback days** — Fenster für den letzten Fetch (Standard: 2 / 7 Tage)
- Änderungen werden in `pbgui.ini` gespeichert und im nächsten Zyklus wirksam — kein Neustart nötig.

Multiplier-präfixierte Kontrakte behalten ihren kurzen Coin-Namen, wenn sie der einzige Markt für diesen Basiswert sind; `1000SHIB` bleibt beispielsweise `SHIB`. Listet dieselbe Exchange für dieselbe Quote beide Kontrakte, trennt PBGui sie: `1000CAT` steht auf Binance und Bitget für Simon's Cat, `CAT` für den unpräfixierten Caterpillar-Markt. Vorhandene Market-Data-Auswahlen werden vom alten mehrdeutigen Namen `CAT` auf `1000CAT` migriert. `CAT` muss separat gewählt werden, wenn auch der unpräfixierte Markt automatisch aktualisiert oder per Best 1m gebaut werden soll.

## Settings (Bybit / OKX / Bitget Latest 1m Auto-Refresh)

Diese Exchanges verwenden dieselben Controls für aktivierte Coins, Zyklusintervall, Pause, API-Timeout und Min-/Max-Lookback. Standard sind ein 3.600-Sekunden-Zyklus und 2–7 Tage Lookback. Änderungen gelten ohne Neustart im nächsten PBData-Zyklus.

Bei Bybit wird jeder abgeschlossene 24x7-Markttag in diesem Fenster vor dem Schreiben aktualisierter Dateien auf alle 1.440 lückenlosen Minuten geprüft. Eine abgebrochene Pagination oder ein unvollständiger abgeschlossener Tag wird verworfen, ohne vorhandene Daten zu ersetzen; der nächste stündliche Zyklus versucht es erneut. Bei einem Overwrite wird außerdem die Source-Abdeckung dieses Tages ersetzt, damit die Heatmap keine veraltete Minutenabdeckung behält.

Der automatische Bybit-Zyklus aktualisiert nur den laufenden UTC-Tag. Beim ersten Zyklus ab `00:15 UTC` finalisiert PBData den Vortag für jeden aktivierten Coin. Ein erfolgreiches Ergebnis wird in `data/ohlcv/checksums.sqlite` gespeichert und bleibt über Neustarts hinweg erhalten; nur fehlgeschlagene Coins werden in späteren Stundenzyklen erneut versucht.

Bitget listet nur aktive lineare USDT-Swaps. Latest Refresh und historischer Best-1m-Backfill verwenden die öffentlichen `USDT-FUTURES`-REST-Candle-Endpunkte. Worker-Threads innerhalb eines lokalen Downloads teilen einen 18-req/s-Limiter und bremsen bei Rate-Limits gemeinsam; starte nicht mehrere Bitget-Downloads parallel, weil das Exchange-Limit für die öffentliche IP gilt. Bitget besitzt keinen Archiv-Fallback. Ein lokaler, nicht verteilter Backfill fragt unvollständige historische Tage erneut per REST an und meldet Minuten, die Bitget nicht liefern kann.

## Market Data Status

Dieser Bereich dient zur Überwachung von Fetch-Loops, Inventar und Background-Jobs.

Der Status-Expander aktualisiert sich automatisch alle 5 Sekunden.

Kurze Toast-Meldungen aus dem Market-Data-Status-Panel und der Gap-Heatmap werden jetzt zusätzlich in PBGuis globales Notification-Log geschrieben. Dadurch lassen sie sich später auch über die Glocke oben rechts erneut öffnen, statt nur kurz im Panel sichtbar zu sein.

### Steuer-Buttons

- **⏩ Run now** — überspringt die verbleibende Wartezeit und startet den nächsten Refresh-Zyklus sofort
- **⏹ Cancel queued refresh** — erscheint statt Run now, wenn bereits ein Refresh eingereiht ist; bricht ihn vor dem Start ab
- **⏹ Stop current run** — erscheint während eines laufenden Zyklus; sendet ein Stop-Signal, sodass PBData nach dem aktuellen Coin abbricht

### Fortschrittsbalken

Während ein Zyklus läuft, zeigt ein Fortschrittsbalken `erledigte / gesamt Coins` und den aktuellen Coin.

### Status-Tabelle

Zeigt das Ergebnis des letzten abgeschlossenen Zyklus pro Coin:
- Angezeigt werden nur Coins aus der aktuell wirksamen Enabled-Coins-Menge; der FastAPI-Monitor filtert veraltete Zeilen sofort heraus, und der nächste PBData-Zyklus entfernt sie zusätzlich aus dem gespeicherten Status.
- `last_fetch` — Zeitstempel des letzten Versuchs
- `result` — `ok`, `error` oder `skipped`
- `lookback_days` — abgerufene Tage
- `minutes_written` — geschriebene Candles in diesem Lauf
- `note` — `no_local_data` bedeutet: noch keine lokalen Daten vorhanden; maximales Lookback-Fenster wurde automatisch verwendet
- `next_run_in_s` — geschätzte Sekunden bis zum nächsten Zyklus

Bei Bybit trennt der Status den Current-Day-Refresh außerdem mit `current_result` und `current_minutes_written` von der täglichen Finalisierung mit `finalization_day`, `finalization_result` und `last_finalized_day`.

### Verhalten nach Neustart

Nach einem Neustart beginnt PBData nach seinem normalen Start-Offset einen neuen Zyklus. Erfolgreiche Bybit-Finalisierungen werden anhand des persistenten Checksum-Katalogs übersprungen; fehlgeschlagene oder unterbrochene Coins bleiben für den nächsten Stundenversuch verfügbar.

## OHLCV Integrity

Unter **OHLCV Integrity** wird der tägliche Checksum-Katalog für die oben in Market Data gewählte Exchange angezeigt. Read-only Scan, Summary, gruppierte Findings, Checksummen und öffentlicher Referenzvergleich unterstützen Binance USDM (Storage `binanceusdm`), Bybit, OKX, Bitget und Hyperliquid Crypto. Hyperliquid-XYZ-/TradFi-Verzeichnisse bleiben ausgeschlossen, bis eine session-aware Validierung umgesetzt ist.

Der erste Bybit-Scan wird nach einem Update automatisch eingereiht. Scans für Binance USDM, OKX, Bitget und Hyperliquid Crypto bleiben in diesem ersten Rollout bewusst manuell, weil das gemeinsame Archive ungefähr 1,8 Millionen Tagesdateien enthält. Exchange wählen und **Run full scan** verwenden; Integrity-Scans laufen serialisiert. Bis zum Abschluss zeigt die Exchange `Pending`. Nicht-Bybit-Kataloge sind Point-in-Time-Snapshots und müssen nach Änderungen ihrer Dateien erneut gescannt werden.

Wiederholte Full Scans übernehmen Katalogergebnisse für Dateien, deren nanosekundengenauer Änderungszeitpunkt und Größe unverändert sind. Die Dateien werden weiterhin entdeckt, damit gelöschte oder neu hinzugekommene Tage sichtbar bleiben, aber ihr NPZ-Inhalt wird nicht erneut geöffnet oder gehasht. Geänderte Dateien sowie Tage mit möglicherweise veränderter Inception-/Current-Day-Klassifizierung werden immer neu validiert.

Eine zusammenhängende Suffix-Datei am jeweils frühesten lokalen Coin-Tag wird als `inception_partial` klassifiziert; vor der ersten lokalen Datei erzeugt der Scanner keine fehlenden Tage. Spätere partielle Tage und interne Lücken bleiben ungültig. Ein neuester partieller abgeschlossener Tag wird nicht allein aufgrund seiner lokalen Position akzeptiert.

Findings werden pro Coin mit Anzahl und Zeitraum der beschädigten Tage, fehlenden Minuten und Prüfgründen gruppiert. Alle fünf Exchanges bieten **Repair coin** und **Repair all**. Bybit verwendet seinen Exact-Day-Finalizer; Binance USDM, OKX und Bitget fetchen über ihre normalen Builder ausschließlich den angeforderten beschädigten Tag neu. Die Hyperliquid-Reparatur verbessert genau diesen Tag mit verfügbaren Hyperliquid-API-/L2Book-Daten und füllt verbleibende Minuten danach zuerst mit Binance und anschließend Bybit. Jeder Pfad berechnet die Checksumme neu und lässt ein Finding bestehen, wenn das Ergebnis weiterhin unvollständig ist.

Integrity validiert die von Passivbot verwendeten Werte High, Low, Close und Volume. Exchange-Open-Werte außerhalb von High/Low werden akzeptiert, weil Open nicht in Passivbots Backtest-Repräsentation gespeichert wird. Für Hyperliquid bietet **Normalize fallback candles** einen bestätigten Maintenance-Job für historische `other_exchange`-Minuten aus dem Cross-Exchange Fallback. Der Job erweitert ausschließlich High/Low um die vorhandenen Open-/Close-Werte; Timestamps, Open, Close, Volume, Gaps und Source-Zuordnungen bleiben unverändert. Neu erzeugte Fallback-Candles werden automatisch normalisiert.

Die Tabelle lädt immer alle aktuell beschädigten Tage. **Repair all** verarbeitet sie nacheinander in einem abbrechbaren Hintergrundjob. Ein Fehler bei einem Tag bleibt im Ergebnis sichtbar und stoppt die übrigen Reparaturen nicht. Summary und Zeilen aktualisieren sich automatisch, sobald ein Integrity-Job abgeschlossen ist.

Die Repair Queue verwendet eine Zeile pro Coin, statt denselben Coin für jeden beschädigten Tag zu wiederholen. Jede Zeile fasst Anzahl und Zeitraum der beschädigten Tage, insgesamt fehlende Minuten und die Reason-Anzahlen zusammen. **Repair coin** startet einen sequenziellen Batch für alle beschädigten Tage genau dieses Coins.

Mit **Details** kann jeder beschädigte Tag vor der Reparatur geprüft werden. Die Minute-Coverage zeigt 24 Stundenzeilen mit einer Zelle pro Minute: vorhandene Candles sind grün, ein führender Bereich am frühesten lokalen Tag wird gelb als mögliche Exchange-Inception markiert, interne Gaps sind rot und nachlaufende Gaps orange. Bei mehreren Findings des gruppierten Coins steht eine Tagesauswahl bereit; die Range-Tabelle nennt exakten UTC-Start, UTC-Ende und Minutenanzahl.

Oberhalb des Minutencharts zeigt **Surrounding Days** sieben Tage vor und sieben Tage nach dem gewählten Datum als kompakte 24-Stunden-Coverage. Vollständige Stunden sind grün, partielle Stunden orange und fehlende Stunden rot. Jeder katalogisierte Nachbartag kann angeklickt und mit vollständiger Minutenansicht geprüft werden, auch wenn er gültig ist und nicht in der Repair Queue steht.

Die **Missing**-Anzahl der Repair Queue schließt einen führenden Bereich am frühesten lokalen Coin-Tag aus, weil der Handel lediglich später als `00:00 UTC` begonnen haben kann. Die Detailansicht zeigt diese nicht vorhandenen Minuten weiterhin gelb. Als beschädigt zählen nur fehlende Minuten von der ersten verfügbaren Candle bis `23:59 UTC`.

Repair All wiederholt vorübergehende Netzwerk-/Timeout-Fehler einmal. Bybit prüft die Exchange-Inception unabhängig anhand der `launchTime` des exakten aktuellen Instruments, wenn beschädigte lokale Dateien die Erkennung verdecken würden. Binance führt die entsprechende Prüfung anhand der `onboardDate` des exakten aktuellen Markts durch, weil Binance ein Symbol wiederverwenden und trotzdem die vorherige Instrumentgeneration weiterhin über Archiv und API ausliefern kann. Bestätigt eine der beiden Exchanges eine neuere Inception, entfernen **Repair coin** und **Repair all** automatisch die komplette veraltete lokale Generation vor diesem Datum einschließlich ihrer Source-Index-Abdeckung und Checksum-Zeilen; alle Tage ab der bestätigten Inception bleiben erhalten. Künftige Binance Full Builds starten ebenfalls erst ab dieser aktuellen `onboardDate`, damit die alte Generation nicht erneut geladen wird. Das Job-Ergebnis weist entfernte Tage separat aus. Am Starttag der Binance-BTC-USDT-Futures um `2019-09-08 19:00 UTC` und bei Bybit XTZ um `2021-01-11 05:50 UTC` gibt es jeweils eine unabhängig bestätigte native Quellenlücke; PBGui erfasst nur diese exakten Minuten als `source_gap`, statt Candles zu erfinden oder wiederholt unmögliche Reparaturen zu versuchen. Bleiben Fehler übrig, bleiben erfolgreiche Reparaturen gespeichert, aber der Batch erscheint mit seinem Teilergebnis unter **Failed** statt fälschlich vollständig erfolgreich unter Done.

Die Hyperliquid-Exact-Day-Reparatur prüft zuerst lokale sowie konfigurierte archivierte/NAS-L2Book-Stunden und führt danach den normalen Binance- und anschließend Bybit-Fallback aus. Vor der abschließenden Validierung erweitert sie bei vorhandenen historischen `other_exchange`-Candles dieses exakten Tags außerdem High/Low um Open/Close. Bleibt der historische Tag unvollständig, vergleicht PBGui jede exakt fehlende Minute mit den lokalen `onboardDate`-/`launchTime`-Metadaten der aktuellen Donor-Instrumente. Minuten, die nachweislich vor beiden Donors liegen, einschließlich nativer PURR-Historie ohne passenden Donor, werden als `source_gap` katalogisiert. Laut Metadaten möglicherweise durch einen Donor abdeckbare Minuten werden erst akzeptiert, nachdem die exakten Tagesabfragen bei beiden Donors erfolgreich abgeschlossen wurden und die Candles trotzdem nicht liefern; ein Netzwerk- oder Exchange-Fehler hält den Tag beschädigt und reparierbar. Source-Gap-Zeilen verlassen die Repair Queue, bleiben aber im separaten Summary-Zähler **Source gaps** sichtbar. Der Status ist an den unveränderten NPZ-Fingerprint beziehungsweise das fortgesetzte Fehlen eines vollständigen Tags gebunden; neue oder geänderte Daten werden automatisch wieder streng validiert. PBGui erzeugt für diese Klassifizierung keine Carry-forward-Candles.

Die Tabelle **Unavailable Coin Data** folgt der gewählten Exchange und listet jeden lokalen Coin auf, der in ihrer aktuellen `mapping.json` fehlt oder inaktiv ist, auch wenn seine vorhandenen Dateien noch gültig sind. **From** und **To** zeigen die älteste und neueste lokale OHLCV-Tagesdatei des jeweiligen Markts. Zeilen können angeklickt oder per Click-Drag als Bereich markiert und danach mit **Remove selected** oder der `Delete`-Taste entfernt werden. **Remove all** erfasst alle aktuell sicher entfernbaren unavailable Markets. Eine serverseitige Vorschau validiert die gesamte Auswahl erneut und zeigt Marktanzahl, Dateien, Größe und Zeitraum vor der verpflichtenden Bestätigung. Ein einzelner persistenter Batchjob prüft danach jeden Markt unmittelbar vor der Löschung seiner vollständigen PBGui-OHLCV-Rohdaten und seines Source-Index erneut; ein einzelner Fehler überspringt keine späteren Märkte und bleibt im Job-Ergebnis sichtbar. Unsichere Zeilen werden von Remove all ausgeschlossen. Removed-Markets werden aus der Repair Queue ausgeblendet. PB7- und PB8-Runtime-Caches werden nicht entfernt. **Repair all** überspringt diese Märkte und weist ihre Anzahl separat aus.

Die Checksum-Freigabe verwendet die konfigurierten Config-/Optimize-Archive:

- **Publish checksum snapshot** aktiviert eine tägliche Veröffentlichung nach erfolgreicher Bybit-Finalisierung und abgeschlossenen Scans aller fünf Exchanges.
- **Publish archive** akzeptiert nur das konfigurierte beschreibbare eigene GitHub-Archive mit serverseitigem Zugriffstoken.
- **Reference archive** kann unabhängig ein beliebiges konfiguriertes öffentliches GitHub-Archive auswählen. Systeme, die nur vergleichen, benötigen weder Token noch Cluster-Mitgliedschaft.
- **Publish now** verlangt abgeschlossene Scans aller fünf Exchanges, erzeugt ein konsistentes SQLite-Backup, komprimiert es als `checksums.sqlite.gz` und ersetzt das Asset im festen GitHub-Release `checksums-latest`.
- **Refresh reference** lädt dieses Release-Asset anonym, validiert es, behält bei Fehlern die letzte gültige Kopie und vergleicht es read-only mit dem lokalen Katalog.

Der Checksum-Snapshot enthält nur OHLCV-Identifikatoren, Tageszähler, Prüfzustände, Zeitstempel und Inhalts-Hashes. Archive-Zugangsdaten bleiben serverseitig und werden weder in Market-Data-Task-Payloads, Release-URLs noch Logs aufgenommen. Das gewählte Referenz-Repository muss für anonyme Downloads öffentlich sein.

---
- Read-only Inventar für PB7-, PB8- und PB9-Cache-Daten
- Source-Code-basierte Coverage-Ansichten
- Job-Fortschritt mit Tages-/Monatskontext bei Stock-Perp-Builds
- In der Stock-Perp-Minute-Ansicht können die Overlays `market holiday` und `expected out-of-session gap` ausgeschaltet werden, um rohe Missing-Gaps direkt zu sehen
- Die Minute-Ansicht enthält optional einen `OHLCV chart`-Expander mit interaktiven Plotly-Candles und Volume-Balken zur schnellen visuellen Prüfung
- Die Overview- und Minute-Heatmaps auf der FastAPI-Seite haben Plotly-Wheel-Zoom jetzt deaktiviert, und ihre Plotly-Modebar erscheint nur noch bei Hover. Normales Scrollen über diese Heatmaps zoomt sie dadurch nicht mehr versehentlich, aber die Plot-Tools bleiben bei Bedarf erreichbar
- Der Chart nutzt Lazy-Zoom: vollständig herausgezoomt werden grobe Kerzen (typisch `1d`) angezeigt, beim Reinzoomen wird automatisch auf feinere Timeframes umgerechnet — keine manuelle Timeframe-Auswahl nötig
- Auf der FastAPI-Seite werden diese feineren Kerzen im Iframe bedarfsgesteuert nachgeladen; dadurch bleiben auch sehr lange Historien reaktionsfähig, statt die komplette Feinauflösung direkt vorab zu laden
- Diese FastAPI-Lazy-Loads nutzen jetzt deutlich kleinere timeframe-spezifische Fenster und laden nur noch genau den aktuell benötigten feinen Layer nach, wodurch sich Zooms spürbar direkter anfühlen
- Das FastAPI-Chart startet außerdem im Pan-Modus und hält seine Y-Achsen beweglich, sodass du die sichtbaren Kerzen nach dem Zoomen auch vertikal nach oben oder unten ziehen kannst, statt an der Auto-Position festzuhängen
- Das FastAPI-Chart behält jetzt außerdem den von dir gewählten Plotly-Interaktionsmodus über Rerenders hinweg bei und begrenzt Pan/Zoom wieder auf den echten Candle-Bereich, sodass es nicht mehr unerwartet das Tool wechselt oder in ein leeres Chartfenster abrutscht
- Veraltete FastAPI-Zoom-Requests werden jetzt sofort abgebrochen, sobald du den sichtbaren Bereich erneut veränderst, und Pans innerhalb desselben Timeframes vermeiden unnötige Re-Layouts, solange sich der sichtbare Span nicht wirklich geändert hat. Dadurch reagiert das Chart bei schneller Inspektion ruhiger und direkter
- An den Datenrändern behält FastAPI jetzt deinen aktuellen Zoom-Span bei und schiebt ihn nur an die nächstgültige Grenze, statt auf den Vollbereich zurückzuspringen. Dadurch fühlt sich das Ziehen am Rand deutlich natürlicher an
- FastAPI merged jetzt außerdem neu geladene feine Fenster in den bereits vorhandenen Client-Layer, statt ihn zu ersetzen. Dadurch verschwinden gerade betrachtete Candles nicht sofort wieder, sobald du ein Stück weiter schiebst
- FastAPI behandelt jetzt außerdem Zoom- und Pan-Clamps unterschiedlich: Zooms werden auf die tatsächlich ausgewählte Datenüberlappung zugeschnitten, während Pans am Rand ihren Span behalten. Dadurch verhält sich ein Rechteck-Zoom deutlich näher an dem Bereich, den du wirklich markiert hast
- Wenn du wieder herauszoomst, aber noch im selben feinen Timeframe bleibst, lädt FastAPI jetzt denselben Timeframe erneut nach, sobald das gecachte Client-Fenster den sichtbaren Bereich nicht mehr weitgehend abdeckt. Damit verschwinden keine großen Lücken mehr, obwohl der Chart weiterhin z.B. `1m` anzeigt
- FastAPI verfolgt jetzt außerdem bereits geladene feine Fenster als getrennte Client-seitige Coverage-Intervalle, statt sie zu einem einzigen `erste Candle .. letzte Candle`-Block zusammenzufassen. Dadurch erkennt der Zoom-Out-Check echte Lücken zwischen zuvor geladenen Fenstern und lädt sie nach, statt leere Bereiche im sichtbaren Chart stehen zu lassen
- Wenn FastAPI denselben feinen Timeframe nachlädt, zeichnet es jetzt auch die Plotly-Traces neu statt nur das Layout zu verschieben. Dadurch werden neu geholte Candles sofort sichtbar, statt dass der Chart weiterhin z.B. `1m` anzeigt, aber der fehlende Abschnitt optisch leer bleibt
- FastAPI prüft jetzt außerdem die tatsächliche Anzahl geladener Candles im aktuell sichtbaren Fenster desselben Timeframes. Wenn ein `1m`-/`5m`-/`15m`-Ausschnitt trotz passendem Badge effektiv leer ist, wird derselbe Timeframe erneut geladen, statt sich nur auf die Coverage-Heuristik zu verlassen
- FastAPI normalisiert jetzt außerdem Plotly-Relayout-Ranges ohne explizite Zeitzone, bevor der Chart geklemmt oder neu gerendert wird. Tiefe `1m`-Zoom-Outs bleiben dadurch im beabsichtigten Zeitfenster und springen nicht mehr um den lokalen Browser-Zeitzonen-Offset zurueck
- FastAPI normalisiert jetzt außerdem Plotly-Wheel-/Relayout-Zeitstempel mit hoeherer Nachkommastellen-Praezision, bevor sie erneut verwendet werden. Dadurch kollabieren seltene tiefe `1m`-Wheel-Zoom-Outs nicht mehr in ein leeres Mini-Fenster, obwohl im beabsichtigten Bereich Candles vorhanden sind
- Der Coin-Name wird oben links im Chart als Label angezeigt
- Für Equity-Stock-Perps werden historische Aktiensplit-Daten als vertikale gestrichelte orangefarbene Linien mit Annotationen (z.B. "Split 20:1") angezeigt; OHLCV-Daten werden automatisch für Splits angepasst
- Split-Faktor-Daten werden pro Exchange in `data/coindata/hyperliquid/split_factors.json` gespeichert (via Tiingo Daily API abgerufen)

## TradFi Symbol Mappings

Dieser Bereich ist die zentrale Steuerung für XYZ-Stock-Perp-Symbolrouting.

### Tabelle

Die Mapping-Tabelle wird aus folgenden Quellen zusammengeführt:
- Hyperliquid Mapping (`mapping.json`)
- Manuelle/angereicherte Einträge (`tradfi_symbol_map.json`)

Angezeigte Spalten u. a.:
- Symbol (Hyperliquid-Link)
- HL Price / Tiingo Price
- Description / Type / Status
- Start Date / Fetch Start
- Pyth-Link
- Verification und Notes

Tabellen-Filter:
- Filter by status
- Filter by symbol (matcht XYZ-Symbol und Tiingo-Symbol/Ticker)
- Filter by type (canonical type, z. B. `equity_us`, `fx`)

Startdate-Semantik:
- Start Date: Provider-Metadatum (`tiingo_start_date`)
- Fetch Start: effektives frühestes Fetch-Datum
  - IEX Equity nutzt `max(Start Date, 2016-12-12)`
  - Leer, wenn Start Date unbekannt ist

### Action Buttons

Die Buttons sind in zwei ausgerichteten Reihen angeordnet.

Der Inline-Mapping-Editor ist standardmäßig ausgeblendet und öffnet sich erst, wenn du bewusst `Edit` klickst.

Reihe 1 (Workflow pro ausgewähltem Symbol):
- Search ticker
- Edit
- Test Resolve
- Fetch start date
- Refresh spec

Reihe 2 (globale Aktionen):
- Auto-Map
- Fetch all start dates
- Refresh metadata
- Refresh prices
- View specs

Die Ergebnisbox unter den Buttons ist wieder schließbar, und Auto-Map-Ergebnisse bieten aufklappbare Kategorien wie `Not found` und `Skipped`, damit du die betroffenen Symbole direkt prüfen kannst.

Das Tiingo-Widget oberhalb dieses Bereichs ist ein lokaler PBGui-Tracker und nicht die autoritative Usage-Anzeige aus dem Tiingo-Dashboard. PBGui kennzeichnet diese Karten jetzt explizit als lokale Zaehler und zeigt zusaetzlich einen Warnhinweis, wenn Tiingo gerade einen live `server_429`-Backoff zurueckgibt. Dadurch siehst du die aktuelle Retry-Wartezeit direkt im UI, auch wenn die lokalen Zaehler fuer `Hour`, `Day` und `Month Bandwidth` noch nicht auf null stehen.

Das lokale Starter-Kontingent berücksichtigt 50 Anfragen/Stunde, 1.000 Anfragen/Tag und 1 GB/Monat entsprechend der [Tiingo-Preisseite](https://www.tiingo.com/about/pricing). Aktien-Minutenhistorie wird monatsweise abgefragt: zehn volle Jahre benötigen ungefähr 120 Kursanfragen zuzüglich Metadaten, Suche und Wiederholungen. Bei unverbrauchtem Kontingent zum Stundenbeginn passen die letzten 20 Anfragen ins dritte Stundenkontingent, etwa zwei Stunden später zuzüglich Verarbeitung. Voraussetzung sind verfügbare Minutenhistorie und genügend verbleibendes Datenvolumen. Tages- und Minutenhistorie reichen unterschiedlich weit zurück.

Die Auto-Map-Summen folgen jetzt denselben nicht-delisteten Mapping-Zeilen, die auch in der Tabelle sichtbar sind, sodass alte delistete Altlasten aus der rohen JSON-Datei nicht mehr in die Resultate hineinlaufen.

Auto-Map gleicht diese sichtbaren Zeilen jetzt außerdem vor dem Skippen mit der aktuellen Hyperliquid-XYZ-Aktivliste ab. Dadurch werden aktive Zeilen mit einem veralteten rohen `delisted`-Flag in `tradfi_symbol_map.json` wieder als aktiv verarbeitet, und beschreibende Equity-Texte wie `LLY tracks ... Eli Lilly and Company` bestehen die Tiingo-Namenspruefung jetzt ebenfalls statt unter `Skipped` zu landen.

Pending-Zeilen behalten nur noch einen einzelnen Marker `auto-map: not found`, sodass wiederholte Auto-Map-Läufe die Note-Spalte nicht mehr mit Duplikaten vollschreiben.

Die TradFi-Typableitung folgt jetzt enger dem live geladenen XYZ-Spec-Cache: Der Parser liest die getrennten Spalten für Description und Underlying korrekt, und Auto-Map entscheidet zwischen direktem Lookup, FX-Mapping und `no_provider` aus dem abgeleiteten Instrumenttyp statt nur aus einer statischen Symbolliste.

`Search ticker` öffnet sich jetzt direkt im schwebenden PBGui-Hilfsfenster: Dort kannst du den Tiingo-Suchbegriff editieren, die sichtbare Trefferliste inklusive aktuellem Tiingo-Preis prüfen, wenn Tiingo einen Quote liefert, ihn direkt mit dem aktuellen Hyperliquid-Preis des ausgewählten XYZ-Symbols vergleichen und ein Ergebnis mit `Apply` direkt aus demselben Fenster übernehmen. Falls Tiingo für einen Treffer keinen Quote liefert, wird der Preis als nicht verfügbar angezeigt statt irreführend als `0.0000`. Treffer mit Tiingo-Exchange-Suffixen wie `BNO:BAT` werden außerdem automatisch auf den zugrunde liegenden Quote-Ticker wie `BNO` aufgelöst, damit der korrekte Preis trotzdem angezeigt wird.

### Specs Popup

`View specs` öffnet ein Popup mit:
- Source/Fetched-Timestamp/Row-Count
- Link zur originalen XYZ-Spec-Seite
- einem verschiebbaren, resizablen und schließbaren Fenster wie bei den anderen PBGui-Hilfsfenstern
- großer Tabellenansicht (nutzt die Fensterhöhe)
- klickbaren Links:
  - Pyth Link
  - HL Link

Pyth-Links behalten jetzt die für `pythdata.app` nötige encodierte Symbol-Trennung bei, sodass Symbole wie `AMZN/USD` über `%2F` geöffnet werden und nicht mehr auf einer 404-Seite landen.

### Hinweise

- `Fetch start date` gilt nur für Equity (Daily-Metadaten-Endpoint).
- Für FX gibt es keinen dedizierten Startdate-Metadata-Fetch-Button.
- Auto-Map sowie Metadata/Price-Refresh benötigen ein aktives Tiingo-Vault-Profil. Der Token kann direkt unter **Settings -> TradFi / Tiingo** angezeigt, konfiguriert oder ersetzt werden; erweiterte Profil-Metadaten werden weiterhin unter **Setup -> API Keys -> TradFi** verwaltet. Bulk-Status- und Settings-Antworten bleiben frei von Secrets.

## Download l2Book from AWS

Unter **AWS / l2Book** siehst du, ob für das gespeicherte Profil ein Schlüsselpaar hinterlegt ist. Lass beide Schlüsselfelder leer, um es zu behalten. Zum Ersetzen gib die Access Key ID und den Secret Access Key zusammen ein und speichere. Die Augensymbole zeigen nur deine aktuelle Eingabe. Nach erfolgreichem Speichern sind beide Felder wieder leer.

**Test saved AWS profile** prüft das gespeicherte Schlüsselpaar über AWS STS. Bei einer regulären Access Key ID siehst du nur die ersten und letzten vier Zeichen. Speichere Änderungen, bevor du sie testest. Der Test lädt keine Daten herunter und prüft keine S3-Berechtigungen.

Lädt Hyperliquid l2Book-Archivdateien (Requester Pays).

Auf der FastAPI-Seite nutzt das Hyperliquid-Download-Panel jetzt denselben Enabled-Coins-Grid-Selector wie `Best 1m`: `Filter enabled coin list` grenzt die sichtbaren Coins ein, `Select visible` übernimmt den aktuell gefilterten Ausschnitt gesammelt, `Clear all` setzt die explizite Auswahl zurück, und sichtbare Zeilen lassen sich direkt anklicken oder per Maus-Drag in größeren Bereichen markieren. `XYZ-*`- bzw. TradFi-Symbole werden hier ausgefiltert, weil es für sie keinen Hyperliquid-l2Book-Archivdownload gibt. Wenn die Auswahl leer bleibt, reiht PBGui weiterhin alle verbleibenden downloadbaren Hyperliquid-Coins ein.

Workflow:
1. AWS-Profil und Region konfigurieren
2. Coins und Datumsbereich auswählen
3. Auto-Download-Job starten

UI-Verhalten:
- Die Download-Job-Queue wird direkt unter den Download-Controls angezeigt
- `Last download job` ist als einklappbare Zusammenfassung verfügbar
- Die Zusammenfassung zeigt Status, Coins, Range, Counts (downloaded/skipped/failed), Größen-Statistik, Fortschritt % und Laufzeit

Kostenverhalten:
- Lokale Dateien werden zuerst geprüft und übersprungen
- Übersprungene Dateien verursachen keinen zusätzlichen Transfer-/Download-Aufwand

Speicherpfad:
- `data/ohlcv/hyperliquid/l2Book/<COIN>/<YYYYMMDD>-<H>.lz4`

## Build best 1m OHLCV

Startet Background-Build-Jobs für berechtigte Symbole.

Auf der FastAPI-Seite verwenden Binance USDM, Bybit, OKX und Bitget direkt ein Settings-ähnliches Available-Coins-Grid im `Best 1m`-Build-Panel. Du kannst die Liste über `Filter available coin list` eingrenzen, einzelne sichtbare Zeilen anklicken, mit der Maus über sichtbare Zeilen ziehen, um größere Bereiche schnell zu markieren oder zu entfernen, oder mit `Select visible` den aktuell gefilterten Ausschnitt gesammelt übernehmen. Wenn keine explizite Auswahl gesetzt ist, reiht PBGui alle verfügbaren Coins der aktuellen Exchange ein.

Auf Hyperliquid verwendet das fokussierte `Best 1m`-Build-Panel jetzt ebenfalls das Muster `Filter enabled coin list` + mehrspaltiges Coin-Grid sowie den gemeinsamen Popup-Kalenderstil für `Start date` / `End date` anstelle des früheren Ein-Zeilen-Dropdowns und der nativen Browser-Datumsfelder. Die sichtbaren Coin-Zeilen lassen sich direkt anklicken oder per Maus-Drag in größeren Bereichen markieren.

### Job-Typen

**`hl_best_1m`** — Hyperliquid XYZ Stock-Perps:
- Berechtigung: Mapping-Status `ok` + Tiingo-Ticker vorhanden
- Controls: Build best 1m, Start date, End date, Refetch TradFi from scratch

**`binance_best_1m`** — Binance USDM vollständiger historischer Backfill:
- Lädt komplette 1m OHLCV-Daten von Inception bis heute aus offiziellen Binance-Archiven (data.binance.vision) — monatliche + tägliche ZIPs — mit CCXT-Lückenfüllung
- Coin-Auswahl aus allen verfügbaren Binance Coins
- Controls: Start date, End date, Refetch
- Speicherpfad: `data/ohlcv/binanceusdm/1m/<COIN>/YYYY-MM-DD.npz` (komprimiertes NumPy-Archiv; PB7-Cache nutzt unkomprimiertes `.npy` — ~35% mehr Speicher für dieselben Daten)

**`bybit_best_1m`** — historischer Bybit-REST-/CCXT-Backfill für verfügbare Coins.

**`okx_best_1m`** — OKX-Archiv-Backfill mit REST-Reparatur für fehlende Candles und Volumes.

**`bitget_best_1m`** — Bitget USDT-FUTURES REST-only historischer Backfill:
- Verwendet Bitget-Symbole aus `data/coindata/bitget/mapping.json` und schreibt `data/ohlcv/bitget/1m/<COIN_DIR>/YYYY-MM-DD.npz`.
- Ein lokaler, nicht verteilter Backfill validiert vollständige historische Tage gegen 1.440 Minuten; Listing-Tag und aktueller UTC-Tag dürfen partiell bleiben.
- Optional verteilt **Distributed download** fehlende Datumsbereiche auf gewählte VPS-Downloader und/oder den Master. Remote-Downloader streamen rohe Candles zurück; nur der Master schreibt NPZ- und Source-Index-Dateien. Spätere Läufe planen unvollständige mittlere historische Tage auch bei ausgeschaltetem `Refetch` erneut; Listing-/Range-Start-Tag und aktueller UTC-Grenztag bleiben Teil-Tag-Ausnahmen.

### Job-Verwaltung

Unter **System → PBGUI Services → Workers → Market Data Queue** zeigt der Job-Monitor für verteilte Bitget-Jobs **Downloader Traffic**; **View** öffnet **Downloader Traffic Details**. Strukturierte Downloader-Statistiken haben Vorrang. Fehlen diese, liest der Monitor automatisch höchstens die letzten 5.000 Logzeilen und kennzeichnet die daraus berechneten Statistiken als **Recent log excerpt**: Ältere Beiträge können fehlen, daher sind dies keine vollständigen Job-Gesamtsummen. Die separate Aktion **Log** behält ihren Ausschnitt von 500 Zeilen.

Das Job-Panel zeigt drei Bereiche:
- **Pending** — eingereihte Jobs
- **Running** — aktuell laufender Job mit Live-Fortschritt
- **Failed / Done** — abgeschlossene Jobs

Die fokussierten Best-1m-History-Tabs wenden den ausgewählten Job-Typ vor dem History-Limit an, damit andere hochfrequente Jobs abgeschlossene oder fehlgeschlagene Jobs der aktuellen Exchange-Aktion nicht verdecken.

Ein API-Neustart kann den separaten Market-Data-Queue-Controller über die Service-Cgroup stoppen. Jeder laufende, nicht abgebrochene Job wird mit unverändert gespeichertem Fortschritt nach **Pending** zurückgesetzt; der rekonstruierte Worker setzt ihn anhand der bereits geschriebenen Daten fort, statt ihn als fehlgeschlagen zu markieren. Explizite Abbrüche und echte Verarbeitungsfehler wechseln weiterhin nach **Failed**.

Aktionen:
- **Run** — markiert einen Pending-Job für manuelle Priorität und erlaubt einen zusätzlichen parallelen Slot für denselben Job-Typ neben dem bereits laufenden Job
- **View** — öffnet die vollständigen Job-Details (Summary, Payload, Progress, Last Result)
- **Cancel** — fordert für einen laufenden Job im eingebetteten Monitor einen kooperativen Abbruch an; der Worker stoppt am nächsten sicheren Checkpoint
- **Retry** — stellt einen fehlgeschlagenen Job wieder in Pending ein
- **Delete** — löscht einen einzelnen Job
- **Delete selected / Delete all** — Bulk-Löschen aus Failed- oder Done-Liste

### Fortschrittsanzeige

Während ein Job läuft, zeigt das Panel:
- Stage: `starting`, `running`, `done`
- Aktueller Coin
- Chunk erledigt / gesamt
- Geschriebene Minuten
- Laufzeit
- Für Binance: abgerufene Pages, abgedeckte Tage
- Für HL TradFi: Monat YYYY-MM Tag X/Y, Tiingo-Quota-Auslastung, 429-Wartezustände

### Datenstrategie (hl_best_1m)

Build best 1m läuft im gewählten Datumsfenster immer von neu → alt.

Für Crypto-Symbole (non-XYZ):
- Nutzt zuerst lokales `1m_api` und lokale `l2Book`-Konvertierung
- Füllt verbleibende Lücken über Perp-Exchange-Fallback
- `l2Book` wird nur in diesem Crypto-Pfad genutzt (nicht für XYZ-Stock-Perps)

Für FX-gemappte Stock-Perps (`tiingo_fx_ticker`):
- Nutzt Tiingo FX 1m in Wochen-Chunks (weniger Requests)
- Nutzt bestehende `other_exchange`-Historie als Anker, wenn kein Refetch aktiv ist
  - Start-Cursor = ältester vorhandener `other_exchange`-Tag minus 1 Tag
- `Refetch` startet am gewählten/End-Tag und baut rückwärts im erlaubten Bereich neu auf
- Weekend-Sessiongrenze folgt dem beobachteten Feed-Verhalten:
  - Freitag-Close = 17:00 New York Lokalzeit (DST-aware in UTC)
  - Sonntag-Reopen ≈ 22:00 UTC (fix)
- Bekannte reduzierte FX-Feiertagssessions:
  - `12-24` und `12-31`: frühes Close um ca. 22:00 UTC
  - `12-25` und `01-01`: spätes Reopen um ca. 23:00 UTC

Für Equity-gemappte Stock-Perps (`tiingo_ticker`):
- Nutzt Tiingo IEX 1m
- Nutzt bestehende `other_exchange`-Historie als Anker, wenn kein Refetch aktiv ist
  - Start-Cursor = ältester vorhandener `other_exchange`-Tag minus 1 Tag
- Untere Grenze bleibt `max(tiingo_start_date, 2016-12-12)`
- Raw-first-Write-Verhalten: alle von Tiingo gelieferten Minuten werden geschrieben (kein zusätzliches Market-Hours-Clipping im Write-Pfad)

Write-Sicherheitsregeln:
- TradFi-Write (`other_exchange`) füllt nur fehlende Minuten oder Minuten, die bereits als `other_exchange` markiert sind
- Bereits vorhandene `api` / `l2Book_mid` Minuten werden durch TradFi nicht überschrieben

Datums-Controls:
- `Start date` begrenzt den ältesten zu verarbeitenden Tag
- `End date` begrenzt den neuesten zu verarbeitenden Tag (Standard = heute)

### Fortschritt und Wartezustände (hl_best_1m)

Im Job-Panel können u. a. angezeigt werden:
- `month YYYY-MM day X/Y`
- Tiingo month request usage
- Quota/429-Wartezustände mit Sekunden und Grund

## Tiingo-Credentials

Der Tiingo-Token wird direkt unter **Settings -> TradFi / Tiingo** angezeigt, angelegt oder ersetzt; erweiterte Profil-Metadaten werden unter **Setup -> API Keys -> TradFi** verwaltet. **Get API token** oeffnet Tiingos offizielle Token-Seite, **Official usage** die autoritative API-Usage-Anzeige von Tiingo statt der lokalen PBGui-Zaehler. Beide Credential-Wege verwenden denselben PBGui-Vault. Das Eingabefeld wird nie vorbefüllt; der gespeicherte Key wird erst nach einem ausdrücklichen Klick auf das Auge angefordert und beim Verbergen oder Verlassen der Seite wieder gelöscht. Tiingo nicht in `pbgui.ini` eintragen und PB7-TradFi-Einträge nicht manuell bearbeiten.

Diese Seite bietet eine ausdrückliche Anzeige sowie eine sichere Eingabe zum Erstellen oder Ersetzen des aktiven Tiingo-Vault-Tokens, Runtime-Quota-Werte (Stunde/Tag/Monatsbandbreite), Provider-Links und Mapping-Werkzeuge. Profil- und Settings-Antworten bleiben frei von Secrets.

## Troubleshooting

Wenn ein Build-Job kurz erscheint und wieder verschwindet:
1. Neuesten Failed-Job in `data/ohlcv/_tasks/failed` prüfen
2. Sicherstellen, dass der Worker mit aktuellem Code läuft (ggf. Worker neu starten)
3. Tiingo-Vault-Profil und Symbol-Mapping-Status prüfen
4. `Test Resolve` für das ausgewählte Symbol verwenden

Wenn die Build-Coin-Liste leer ist:
- Prüfen, ob Symbole gemappt sind und Status `ok` haben
- Prüfen, ob Tiingo Ticker oder FX Ticker im Mapping gesetzt ist

Inventar-Löschaktionen und Job-Aktionen verhindern doppelte Anfragen. Gelöscht wird der bestätigte Datensatz; nach einem Hyperliquid-Jobabbruch aktualisiert sich die laufende Liste automatisch. Fehler beim Einreihen eines Downloads zeigen die Ursache des Backends.

Save Settings sendet jeweils nur eine Anfrage. Änderungen während eines laufenden Speichervorgangs bleiben im Formular erhalten und können danach gespeichert werden.

Nach dem Speichern einer TradFi-Symbolzuordnung schließt sich der Editor und die aktualisierte Zeile bleibt ausgewählt. Während der Anfrage ist die Schaltfläche Speichern deaktiviert.

## Anforderungen aus PB9 Readiness

**Use Market Data** in PB9 Backtest/Optimize Readiness öffnet **Build Best 1m** in einem separaten Tab. Eine Anforderungskarte zeigt Börsen, benötigte Coins (einschließlich BTC-Cloud-Referenz), Quelle und Zeitraum mit Warmup. Die Börsenknöpfe wählen den vorhandenen Kontext; Bybit und die anderen allgemeinen Builder sowie der eingebettete Hyperliquid-Builder übernehmen Coin-Auswahl und Daten. Prüfe und starte die Historie mit den normalen Bedienelementen. Beim Öffnen startet kein Download. Nicht verfügbare Coins werden gemeldet; eine leere übernommene Auswahl kann nicht versehentlich alle Coins einreihen. Eigene Editor-Quellen werden nicht automatisch geändert oder befüllt.

Browser-Neuladen erhält Anforderung, Börse und Bereich. Bei der Rückkehr zum ursprünglichen Readiness-Fenster aktualisiert sich die Prüfung automatisch. Coin Datas Markt-Erkennung lädt keine OHLCV-Historie.
