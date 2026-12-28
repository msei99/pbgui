# Strategy Explorer - Hilfe

## Einstellungen ändern

Beim Wechsel von Börse oder Coin löscht der Explorer manuelle Marktvorgaben. Änderungen an der Konfiguration entfernen bisherige Fills, Vergleiche und Filmvorschauen. Korrigiere ungültiges JSON in **Raw Config**, bevor du einen neuen Lauf startest. Beim Neuladen im selben Tab bleiben der gewählte Bereich und seine Einstellungen erhalten. PB7 lädt die Strategie aus der aktuellen Serversitzung.

Bei PB8 und PB9 gelten manuelle Börsenwerte nur für die Ordervorschau. Das Replay nutzt die historischen Marktdaten. Referenzpreis und Volatilität stammen aus den nativen Kerzen. Öffne für **Compare** ein gespeichertes Ergebnis oder fixiere eine andere Vergleichskonfiguration im Pareto Explorer. Bei einem gespeicherten Ergebnis kannst du **Use the stored fill range** abwählen, um das gewählte Startdatum zu verwenden.

Bei mehr als 500 Fills oder Frames blätterst du mit **Previous** und **Next**. Ein eigener Hinweis zeigt an, wenn das Replay selbst die Anzahl der Fills begrenzt hat.

## Natives PB9-Replay

[Inside Passivbot 9 auf YouTube](https://youtu.be/2sTH_vQIc_g) vergleicht EMA Anchor und Trailing Martingale (16:18 Min., deutsche und englische Tonspur). Sieh dir an, [warum EMA Anchor unter dem Einstiegspreis verkaufen kann](https://youtu.be/2sTH_vQIc_g?t=391) oder [wie der Trailing-Einstieg einem fallenden Kurs folgt](https://youtu.be/2sTH_vQIc_g?t=522). Halte dein eigenes Replay vor einem Fill an und vergleiche den Orderpreis mit der Auslöseschwelle im Video.

Fehlende Angaben zu Startguthaben, Zeitraum und Börsen ergänzt der Explorer aus den Vorgaben der installierten PB9-Version. Änderungen an Strategieparametern lassen geerbte Werte unverändert. Wenn du unter **Analysis → Risk** Long oder Short ein- oder ausschaltest, passt sich die Marktauswahl automatisch an. Sind beide Seiten aus, kannst du hier auch nach einem Neuladen eine Seite wieder aktivieren.

Fehlt `ignored_coins` auf einer Seite, gilt dort die globale Ausschlussliste. Mit `null` hebst du sie für diese Seite auf. **Compare** prüft die wirksamen Einstellungen. Einen geerbten Wert auf einer Seite einzutragen, erzeugt daher keine zweite Strategie.

**PBv9 → Strategy Explorer** öffnet ein Offline-Beispiel mit BTC und ETH, aktivierter Long-Seite und einem Startdatum vor sieben Tagen. Die installierte PB9-Version benötigt passende Marktdaten, Kerzen und genügend Vorlauf für das Aufwärmen der Indikatoren. Fehlt der Snapshot, prüfe Markt, Datum und **Backtest → OHLCV Readiness**. **Raw Config** bleibt bearbeitbar.

- Aus **Run** und **Backtest** übernimmst du die aktuellen Editorwerte. **Analysis** zeigt geerbte Werte. Eine Änderung gilt nur für die bearbeitete Seite im Explorer. **Raw Config** behält Portfolio, globale Vorgaben und Inline-Coin-Overrides im nativen Format.
- **Exchange / State** legt die Marktannahmen fest. Einstiegsorders werden ohne offene Position berechnet, Ausstiegsorders mit einer hypothetischen Position. **Simulation → PB9 Native Replay** startet ohne Position und verarbeitet für einen Markt bis zu 20.000 Minutenkerzen mit bis zu 2.000 angezeigten Fills.
- Wähle unter **Backtest → Results** ein Ergebnis und öffne **Strategy Explorer → Compare**. Das Replay eines einzelnen Marktes kann vom Portfolio-Backtest abweichen, weil die Märkte dort Guthaben und Exposure-Limits teilen.
- Klicke im **Pareto Explorer** auf **Pin Explorer Baseline**, wähle einen zweiten Kandidaten desselben Ergebnisses und öffne **Strategy Explorer → Compare**. Beide Kandidaten müssen den gewählten Markt zulassen.
- **Movie Builder** verwendet Replay-Kerzen und Fills und unterstützt den MP4-Export. Historische offene Orders sind nicht verfügbar. Die Anzahl der Frames mal Schrittweite in Minuten muss unter 20.000 bleiben. Maximal sind 2.000 Frames möglich.

Die Übergabe gehört zu deiner Sitzung und verfällt nach zehn Minuten Inaktivität oder einem API-Neustart. Beim Neuladen werden die nicht vertraulichen Einstellungen des Tabs wiederhergestellt. Öffne das ursprüngliche Ergebnis oder den Pareto-Vergleich erneut, falls die Übergabe abgelaufen ist.

Die PB8-Snapshot-Aufbereitung unterstützt flache und unter entry verschachtelte EMA-Parameter einschließlich der exakten geometrischen Close-EMA-Spanne, welche die native Strategie benötigt. Bestehende Konfigurationen müssen weder abgeflacht noch manuell um EMA-Werte ergänzt werden. Diese Adapterkorrektur macht nicht jede native Runtime oder jedes Datenfenster kompatibel; native Fehler bleiben sichtbar und müssen getrennt untersucht werden.

Eine bereite PB8-Runtime bestätigt statische Artefakte, nicht den Erfolg nativer Snapshot-Berechnungen. Ein nativer Berechnungsfehler wie `MissingEma` wird vom Snapshot-Endpunkt als HTTP 422 zurückgegeben; beim Session-Start bleibt die Konfiguration in einem nicht verfügbaren Snapshot bearbeitbar. Der Engine-Status zeigt einen Fehler, die Candle-Verfügbarkeit ist unbekannt: Der Fehler allein belegt weder fehlende Candles noch eine Überlastung der Helper-Plätze. Scheitert auch die Wiederherstellung eines gespeicherten Tabs, bleiben die gespeicherte nicht geheime Konfiguration und die Bedieneinstellungen erhalten. Der native Fehler muss anhand des passenden PB8-Builds untersucht werden, bevor der Snapshot als verwendbar gilt.

PB8-Standardmetadaten werden bei unveränderter Runtime bis zu 30 Sekunden wiederverwendet. Gleichzeitige Seitenaufrufe teilen dieselbe Metadatenberechnung; Snapshots und Marktselektoren laden weiterhin aktuelle Daten. Session-, Snapshot- und Marktanfragen können kurz auf einen der zwei Helper-Plätze warten. Anhaltende Überlast liefert HTTP 503 und erlaubt einen späteren Versuch; Replay, Compare und Movie Builder lehnen Überlast weiterhin sofort ab. Der erste Kaltstart kann weiterhin dauern. Die gemeinsame Anfragegrenze umfasst auch Fingerprint-Scans; warme Metadatenabfragen reservieren kurz Kapazität und geben sie vor der Rückgabe wieder frei.

Scheitert die Wiederherstellung dieses Tabs nach einem Browser-Reload vorübergehend, bleiben die gespeicherte nicht geheime Konfiguration, der gewählte Bereich, die Marktselektion und die Bedieneinstellungen erhalten. PBGui zeigt **Session unavailable**, ersetzt den Kontext nicht durch Standardwerte und täuscht keinen aktuellen Snapshot vor. Nach Ende der Störung versucht ein Browser-Reload die Wiederherstellung erneut. Während der Wiederherstellung oder des Ladens der Marktauswahl geänderte Eingaben bleiben nach erfolgreichen wie fehlgeschlagenen Antworten erhalten. Bei fehlgeschlagener Wiederherstellung bleibt der bisher gespeicherte Browserkontext unverändert; aktuelle Eingaben werden nach erfolgreicher Wiederherstellung oder einer erfolgreichen gültigen Änderung in Raw Config wieder gespeichert. Die gültige Änderung berechnet automatisch neu. Zur Konfigurationsprüfung dient **PBv8 → Strategy Explorer → Raw Config**; eine Bot-Aktion ist nicht nötig. Ein bei der Wiederherstellung eingeplanter automatischer Movie-Neuaufbau wird verworfen, wenn du vor seiner Ausführung Movie-Einstellungen änderst oder **Generate Movie** startest. Dadurch ersetzt er keine neuere Anfrage.

Abgelehnte PB7-Konfigurationen werden mit HTTP 422, einer sicheren Diagnosekategorie, bekannten PB7-Feldnamen und einem von der Runtime gelieferten Migrationshinweis gemeldet. Eingabewerte und freie Exception-Texte erscheinen nicht in Browser-, Fortschritts- oder Logdiagnosen; dies umfasst zitierte Passwoerter/Passphrasen und von Zahlenparsern uebernommene Werte. Fehlt die PB7-Konfigurationsruntime, wird HTTP 503 mit einem Hinweis zur Pruefung des konfigurierten PB7-Pfads und der Umgebung gemeldet. Dies gilt fuer das Laden der Sitzung, die Marktauswahl, Snapshots, Simulation, Compare und Movie Builder. Ein inkompatibler PB8-Checkout wird nicht automatisch in eine PB7-Runtime umgewandelt; verwende die zur ausgewaehlten Explorer-Version passende Runtime.

Scheitert das Laden der Sitzung, zeigt der Quellstatus **Session unavailable** statt dauerhaft **Loading**. **Raw Config** bleibt verfuegbar: Gueltige Aenderungen berechnen den Snapshot automatisch neu. Ein erfolgreicher Snapshot entfernt die Fehlermeldung, ohne den ausgewaehlten Bereich zu wechseln. Abgelehnte Aenderungen bleiben zur Korrektur im Editor erhalten. Unerwartete interne Fehler zeigen eine allgemeine Meldung statt interner Exception-Details.

Fuer eine sichere manuelle Editorpruefung verwende eine isolierte Testinstanz ohne Zugangsdaten, Bot-Jobs oder Produktionsdaten. Oeffne mit kompatibler PB7-Runtime **PBv7 → Strategy Explorer → Raw Config**, behalte eine Kopie der erfolgreich geladenen Testkonfiguration und aendere nur `pbgui.note` auf `GUI402`. Erwartet wird **JSON valid. Snapshot updated.**, ohne Raw Config zu verlassen. Ersetze den Editorinhalt voruebergehend durch das einzelne Zeichen `{`: Erwartet werden **Invalid JSON/config** und der erhaltene Text. Stelle die gueltige Testkonfiguration wieder her, um die automatische Erholung zu pruefen. Dies prueft die JSON-Validierung im Browser, keine HTTP-422-Antwort des Backends. Die automatisierten Browsertests erzeugen Backend-Fehler durch abgefangene API-Antworten; sie liefern keine allgemein abgelehnte Konfiguration fuer manuelle Tests. Manuelle Bootstrap-Fehlerpruefungen benoetigen eine separat vorbereitete reproduzierende Testinstanz; dafuer darf keine Produktionsruntime umgestellt werden.

Eine nicht verfügbare konfigurierte PB8-Laufzeit wird als HTTP 503 mit Details zum fehlenden Interpreter, zur CLI oder zur Rust-Erweiterung gemeldet. Ungültige Anfragedaten bleiben HTTP 422; repariere die in der Fehlermeldung genannte Laufzeit vor einem erneuten Versuch.

Abgeschlossene Simulationsplots und Ausführungen bleiben beim Zurückkehren zur Simulation sichtbar. Simulation und Compare können nicht gleichzeitig laufen.

Strategy Explorer ist die gemeinsame visuelle Debugging- und Analyse-GUI für PB7-, PB8- und PB9-Strategien. Die gemeinsame Seite passt Engine, Beschriftung und Bedienelemente an die jeweilige Version an.

- Ein **Snapshot** zu einer gewaehlten **Analysis Time**.
- Eine begrenzte **Simulation** oder native Replay mit Fills.
- Ein **Compare**-Workflow fuer gespeicherte Resultate und frische Berechnungen.
- Ein **Movie Builder** fuer eine schrittweise Replay.

PB7 behaelt sein bestehendes lokales/PB7-Engine-Verhalten. PB8 verwendet native PB8-Berechnungen und Candle-Aufbereitung.

---

## KI im offenen Explorer nutzen

Öffne **AI**, aktiviere **Include page context** und lass diesen Tab offen. Die KI kann Orders und Chartkerzen auslesen, den Markt oder einen Zahlenwert bzw. Schalter für Long oder Short ändern, simulieren und **Compare** mit den aktuellen Einstellungen starten. Sie kann bis zu vier Werte eines Parameters an temporären Kopien testen. Gespeicherte Strategien und laufende Bots bleiben unverändert.

Probiere „Simuliere 5.000 Kerzen und erstelle einen Film zum ersten Ausstieg.“ Du kannst auch den ersten Einstieg, den größten Drawdown oder eine UTC-Startzeit wählen. Eine Szene startet ein neues Replay rund um das ursprüngliche Ereignis. Frühere Positionen können deshalb abweichen. Sind nur Kontostände bei Ausführungen verfügbar, erfasst der Drawdown lediglich realisierte Änderungen zwischen diesen Zeitpunkten. Achte auf unvollständige Zeiträume und gekürzte Ausführungslisten.

Bitte die KI, die Vorschau abzuspielen oder zu pausieren. Für eine Datei bitte sie um den MP4-Export und klicke danach im **Movie Builder** auf **Download MP4**. Der Export verwendet die dort sichtbaren Einstellungen.

## Grundbegriffe

### Exchange / Coin
Strategy Explorer arbeitet immer auf einem Markt:

- **Exchange**: zum Beispiel `bybit`
- **Coin**: ein Markt, der fuer die gewaehlte Config und die lokalen Engine-Daten verfuegbar ist

PB7 verwendet seine konfigurierten lokalen OHLCV-Quellen. PB8 verwendet **PB8 native candles** und lehnt ein explizites OHLCV-Verzeichnis ausserhalb der freigegebenen PB8/PBGui-Roots ab. Ohne passende Candles rendert Strategy Explorer eine ausdrueckliche Unavailable-Snapshot-Shell mit uebergebener Config und Tuning-Feldern, kann aber keine nativen Ideal Orders berechnen oder das gewaehlte Fenster abspielen.

Exchange und Coin sind Analyse-Selektoren. Eine Aenderung schreibt weder die Exchanges der Config noch ihre moeglicherweise unterschiedlichen Long- und Short-Approved-Coin-Listen um.

### Analysis Time (wichtigster Regler)
**Start Date** und **Start Time** waehlen die erste Candle des Snapshot-Kontextfensters. **Analysis Time** ist die rechte Candle, an der der Snapshot berechnet wird.

- **Chart Context** laeuft vom gewaehlten Start vorwaerts.
- Die Candle am rechten Rand dieses begrenzten Fensters liefert Preis, Indikatoren und Order-State fuer den Snapshot.
- PB7 behaelt sein bestehendes lokales/PB7-Engine-State-Verhalten.
- PB8 berechnet native ideale Entry-Orders aus einer bereitgestellten **flachen Position**.
- PB8 berechnet Close-Orders separat aus einer **repraesentativen hypothetischen Position** zum gewaehlten Preis.

Der PB8-Snapshot erklaert das Strategieverhalten fuer diese bereitgestellten States. Er ist keine Prognose eines Live-Accounts, seiner Positionen oder seiner zukuenftigen Orders.

### Context window
Das Chart zeigt das begrenzte Fenster ab Start Date/Start Time:

- **Chart Context** bestimmt, wie viel vorwaerts laufende Candle-Historie angezeigt und wo der Snapshot-State berechnet wird.

---

## Varianten / Modi

### 1) Snapshot (einzelne Ansicht)
Der gemeinsame Snapshot rendert die Entry- und Close-Orders, Referenzlinien und Strategieparameter, welche die gewaehlte Version liefert.

PB8 leitet Tuning-Gruppen, Feldtypen, Auswahlwerte und Bereiche aus der installierten PB8-Runtime ab. Aenderungen werden in kanonische verschachtelte PB8-Pfade geschrieben, waehrend die vollstaendige uebergebene Config erhalten bleibt.

Bei PB7 ist dies die bestehende PB7/Rust-Berechnungsansicht. Bei PB8 stammen Entry- und Close-Ausgabe aus den beiden oben beschriebenen Supplied-State-Berechnungen. PB8-Close-Orders veranschaulichen daher eine repraesentative Position, nicht den historischen oder aktuellen Live-Account-State.

Dieser Modus hilft zum Beispiel bei folgenden Fragen:

- "Wie formen diese Parameter Entries und Closes?"
- "Warum ist ein Order-Level eng oder weit?"
- "Wie wirkt sich die Aenderung eines Strategieparameters auf den Snapshot aus?"

### 2) Simulation / native Replay
Die Stage **Simulation** durchlaeuft ein gewaehltes Candle-Fenster und zeichnet Fills auf.

- **PBGui Simulation** ist der bestehende lokale PB7-Candle-Walk.
- **PB7 Backtest Engine** verwendet den bestehenden PB7-Engine-Pfad.
- **PB8 Native Replay** fuehrt einen nativen PB8-Backtest im Speicher aus, ohne einen Result-Ordner zu schreiben.

PB8-Replay ist durch das gewaehlte Fenster und Server-Limits bewusst begrenzt: maximal 20.000 Replay-Candles und 2.000 angezeigte Fills. Sie startet mit PB8s nativem Flat-State; manuelle Startpositionen sind nicht verfuegbar, weil die native Replay-API sie nicht annimmt. Sie ist eine historische Replay, keine Live-Account-Prognose.

### 3) Compare
PB7 behaelt beide bestehenden Compare-Optionen:

- **PB7 Backtest Result vs PBGui Simulation vs PB7 Backtest Engine**
- **PBGui Simulation vs PB7 Backtest Engine**

PB8 bietet **Stored PB8 Result vs Fresh PB8 Replay**. Ein PB8-Result-Handoff behaelt den validierten Result-Pfad serverseitig hinter einer owner-gebundenen opaken Draft-ID; der Browser erhaelt oder bearbeitet diesen Pfad nicht. Compare liest die gespeicherten Fills und startet eine frische begrenzte native Replay fuer die uebergebene Config und das Zeitfenster. Compare meldet nur mit einem validierten Stored Result oder einer zur Laufzeit unterschiedlichen fixierten Config Erfolg und warnt, wenn das Candle-Limit nur einen Teil des gespeicherten Fill-Bereichs abdeckt.

### 4) Movie Builder
PB7 behaelt seine drei bestehenden Engines:

- **PBGui Simulation**: lokale Replay mit sich entwickelnden Grids und Fills.
- **PB7 Backtest Engine**: PB7-Engine-Fills und Upcoming-Fill-Ansicht.
- **PB7 fills.csv (from backtest)**: Visualisierung aufgezeichneter Result-Fills ohne Neuberechnung.

PB8 bietet **PB8 Native Replay**. Der Movie verwendet echte, nach Step aggregierte Candles und Fills aus der nativen PB8-Replay. PB8 upstream stellt keinen historischen Ideal-Order-Trace fuer jeden Frame bereit; PBGui kann deshalb keine exakten historischen resting Entry-/Close-Ladders pro Candle zeigen. Leere Order-Ladders pro Frame sind beabsichtigt. Aus Fills abgeleitete Positionsangaben sind nur im angezeigten Fill-Bereich verfuegbar und enden beim Fill-Anzeigelimit.

---

## Direkte PB8-Handoffs
Du kannst den gemeinsamen PB8 Strategy Explorer direkt oeffnen aus:

- **PB8 Run**
- **PB8 Backtest**
- PB8 **Backtest Results**
- Resultaten im PB8 **Pareto Explorer**

Diese Handoffs uebergeben die kanonische Config und passende Overrides ueber einen authentifizierten opaken Draft. Koennen referenzierte Sparse Overrides nicht geladen werden, blockiert PBGui den Handoff, statt eine unvollstaendige Config zu oeffnen. Der PB8-Backtest-Results-Handoff behaelt zusaetzlich die validierte Stored-Result-Provenance fuer **Compare**, ohne einen Dateisystempfad in Seite oder URL offenzulegen. Initial werden die validierte Source-Exchange des Result-Datasets, der erste Approved Coin mit gespeicherten Fills und dessen UTC-Zeit gewaehlt; validierte Dataset-Metadaten dienen als Fallback.

PB8-Parameter innerhalb von 5% ihrer aktiven unteren oder oberen Optimize-Bound werden direkt in den Tuning-Panels markiert. Fehlt fuer ein Feld eine Optimize-Bound, wird der Parameterbereich der installierten Runtime verwendet. Fuer den Vergleich zweier Pareto-Kandidaten waehle den ersten Kandidaten, klicke **Pin Explorer Baseline**, waehle einen anderen Kandidaten desselben Results und oeffne **Strategy Explorer**. Die seitenlokale Baseline wird bei Result-Wechsel oder Reload geloescht. Der owner-gebundene Draft enthaelt beide Configs; **Compare** fuehrt beide ueber denselben nativen PB8-Replay-Vertrag aus.

PB8-Strategy-Explorer-Drafts gehoeren zur aktuellen authentifizierten Session und verfallen nach 10 Minuten ohne Nutzung; ein API-Neustart loescht sie sofort. Browser-Requests verwenden das Same-Origin-HttpOnly-Session-Cookie, niemals ein gerendertes oder gespeichertes Bearer-Token. Maximal zwei native PB8-Helper-Operationen laufen gleichzeitig. Runtime-Update-Konflikte oder belegte Helper-Slots liefern einen wiederholbaren Busy-Fehler. Aenderungen an Config oder Operations-Controls ersetzen aeltere Browser-Requests, damit spaete Antworten die aktuelle Auswahl nicht ueberschreiben.

---

## Long/Short Grid Anzeige (wie lesen?)
Strategy Explorer kann je nach Config Long und/oder Short anzeigen.

### Long
- **Long entry grid**: Buy-Orders, die eine Long-Position oeffnen oder erhoehen.
- **Long close grid**: Sell-Orders, die eine Long-Position reduzieren oder schliessen.

### Short
- **Short entry grid**: Sell-Orders, die eine Short-Position oeffnen oder erhoehen.
- **Short close grid**: Buy-Orders, die eine Short-Position reduzieren oder schliessen.

### Beide Seiten aktiv
Wenn Long und Short aktiv sind:

- Snapshot kann die Ausgabe beider Seiten zeigen.
- Movie Builder bietet fuer **Side** die Werte `Auto`, `Long` und `Short`.

Beachte, dass PB8-Snapshot-Closes fuer jede Seite eine separate repraesentative hypothetische Position verwenden.

---

## Haeufige Probleme

### "Ich sehe keine Orders/Marker"
Pruefe zuerst den gewaehlten Markt, die Side und das Zeitfenster:

- Analysis Time oder Movie-Fenster ueberlappt moeglicherweise keine Fills.
- Eine PB8-Side kann durch ihre Risk-/Position-Einstellungen deaktiviert sein.
- PB8 Movie Builder enthaelt keine historischen Ideal-Order-Ladders pro Frame; nutze Snapshot, um native ideale Orders fuer einen bereitgestellten State zu untersuchen.
- Ein PB8-Backtest-Results-Handoff liefert die Stored-Result-Provenance fuer Compare; pruefe, dass das gewaehlte Fresh-Replay-Fenster die gespeicherten Fills abdeckt.

---

## Naechste Schritte
- Nutze die Tutorials im Docs-Selector direkt im Strategy Explorer.
