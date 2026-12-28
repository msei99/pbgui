# PBv9 Optimize

Öffne in **Queue** über den GPU-Karten **GPU Performance Comparison**. Mit dem Stern vergleichst du passende PB9-Läufe mit einer Referenz. Die Hilfe zur Vast.ai GPU-Queue erklärt Kosten, Blockverlauf, PB9-Ereignisse und Durchsatzschwankungen.

Die KI kann beim Lesen denselben offiziellen Converter automatisch für eine validierte Arbeitskopie verwenden. Das Original bleibt unverändert; Migrationsänderungen und Warnungen begleiten die gelesene Config und neue AI-Loop-Vorschläge. Nötige ausdrückliche Regelentscheidungen erfolgen weiterhin über **Migrate**; für die Ausführung gelten die bestehenden Freigaben.


## Release-Migration und GPU-Ergebnisse

Für feste Ordergrößen-Suchgrenzen im AI Loop die exakten numerischen Angaben in den Originalauftrag schreiben, z. B. `base_qty_fraction <= 0.10; entry_qty_exposure_coefficient <= 0.75`. Der Vorschlag zeigt `protected_search_constraints`. Native EMA-Anchor-Seeds, Bounds, Runtime-Pins und alle Coin-/Szenario-Overrides werden vor der Arbeit geprüft. Anfängliche Bounds können innerhalb der freigegebenen Grenzen wachsen; die Grenzdiagnose verlangt keine Überschreitung. Parameterbruchteile werden dadurch nicht zu Kontomargin-Grenzen; allgemeine Wünsche werden nicht automatisch festgeschrieben.

**Migrate** bei einer gespeicherten älteren PB9-Konfiguration oder **V9** bei
PB8-Konfigurationen/Pareto-Dateien zeigt den offiziellen Konverter, ohne das
Original zu ändern. Ein aktives altes Verlustlimit kann eine ausdrücklich
gewählte EMA-Gedächtnisspanne und Bestätigung erfordern. Den Bericht vor dem
Öffnen des ungespeicherten Entwurfs prüfen. Strategie erneut backtesten und
einen neuen Optimizer-Lauf starten; Checkpoints und Fitness können die additive
Distanzformeländerung nicht überspringen.

PB9 führt den nativen Optimizer aus. GPU-Ergebnisse bestimmen Bewertung und
Selektion; das native partielle Szenario-Screening bleibt verfügbar. Unabhängige
CPU-Prüfungen der Finalisten bleiben sinnvoll; AI Loops behalten die native
CPU-Validierung. Ein abweichender Image-/Quellstand blockiert Cloud-Aufträge
vor Zugangsdatenzugriff oder Mieterstellung. Bestehende Mieten behalten ihr
gespeichertes Image.

Neue GPU-/Vast-AI-Loops mit vollständig automatischer Population, Batchgröße,
Suchkohorte und Dispatch-Grenze verwenden PB9s nativen **Max**-Modus statt des
konservativen Template-Standards. Die Hardware-Abstimmung bestimmt die Werte;
explizite Zahlenwerte sowie Off/Refresh bleiben erhalten. Die KI darf diese
Ausführungseinstellungen zwischen Runden nicht ändern. Gespeicherte
Quellkonfigurationen werden nicht umgeschrieben.
Lokale Referenz-Backtests behalten ihren eingestellten Datenzugriff. Der PB9-Cloud-
Export fixiert nur das private Candle-Paket des Workers als offline; eine GPU-
Übergabe erfordert keine Änderung der lokalen Referenz auf offline.

Native Konfigurationsablehnungen bei AI-Loop-Vorschlägen verwenden den gemeinsamen
KI-Korrekturdialog. Die vorgeschlagenen Werte müssen weiterhin die PB9-Prüfung
bestehen; Laufzeit-, Übertragungs- und Quellidentitätsfehler bleiben Betriebsfehler.

Bei einseitigen AI-Loop-Suite-Läufen verwendet die private Ausführungskonfiguration
auf beiden Seiten dieselben freigegebenen und ignorierten Coins, wie PB9 verlangt.
Die inaktive Seite bleibt deaktiviert und hat keine Positionskapazität oder
Exposure. Die gespeicherte Konfiguration bleibt unverändert.


PB9 verwendet als Stagnationsvorgabe **32.768 vollständig ausgewertete Kandidaten mindestens**, **weitere 32.768 Kandidaten Geduld** und **0,2 % relative Hypervolumen-Verbesserung**. Dies gilt für neue lokale Starts und Vast-Starts einschließlich KI-Vorschlägen ohne ausdrückliche Job-Einstellungen. PB8 behält eigene Vorgaben. Mietbudget und Fristen gelten weiterhin. Bestehende Jobs und bestätigte Freigaben behalten ihre gespeicherten Einstellungen; gestoppte Läufe starten nicht automatisch neu.

Die Exchange-Auswahl zeigt alle von den installierten PB9-Konnektoren und CCXT unterstützten Börsen für historische Daten. Das Template legt nur die Vorauswahl fest. Suite Mode und Coin Sources verwenden denselben Katalog.

Coin-Auswahl und Apply Filters verwenden dieselbe Katalog- und Filterlogik wie
PB8, mit dem nativen PB9-Resolver. Normale Coins erscheinen einmal unter ihrem
Namen. Exakte Marktkennungen bleiben für mehrdeutige Märkte und bereits exakt
gespeicherte Auswahlen erhalten.

**Apply Filters** prüft `minimum_coin_age_days` zum Enddatum der Basiskonfiguration (UTC), höchstens bis heute. Null deaktiviert die Prüfung. Als Nachweis dienen das Listingdatum oder ausreichend alte Kerzendaten. Zu junge Märkte und Märkte ohne Altersnachweis kommen auf die Liste Ignored. Ein Coin muss auf mindestens einer ausgewählten Börse alle Filter erfüllen. Für Long und Short gilt jeweils das eigene Mindestalter.

Die gemeinsame Coin-Suche berücksichtigt Namen und native Kontrakte, jedoch
keine Börsenpräfixe oder Anzeigezusätze: `hype` findet HYPE/HYPER statt STX auf
Hyperliquid. Vollständige Kennungen wie `hyperliquid::19` bleiben suchbar und
werden bei der Auswahl unverändert erhalten.

Öffne **PBv9 → Optimize**. Configs, Queue, Results und Paretos verwenden dieselbe
Seite, Bedienung und Engine wie PBv8, mit eigener nativer PB9-Laufzeit und
getrennten Datenverzeichnissen.

Die Config-Liste lädt vor nativen Metadaten, Queue- und Ergebnisprüfungen. Bis zur
ersten Antwort erscheint eine Ladeanzeige statt „0 configs“. Backtest-Zähler
werden separat aktualisiert und verzögern die Config-Zeilen nicht.

## Editor und native Regeln

Beschriftungen und Checkboxen folgen dem PB8-Aufbau. Gepunktet unterstrichene
Beschriftungen zeigen bei Mauszeiger oder Tastaturfokus die Feldhilfe mit Quelle
aus der installierten PB9-Dokumentation und vollständigem Konfigurationspfad.
Seitenspezifische Overrides nennen ihren gemeinsamen Standard aus `bot.global`;
die Seitenaktivierung bleibt ausdrücklich gesetzt. Fehlt eine Beschreibung in
der installierten Dokumentation, sagt die Hilfe das, statt den Text eines anderen
Parameters zu verwenden.

Erstelle eine neue Konfiguration oder importiere eine native PB9-Optimizer-Config.
Der gemeinsame Editor enthält Market & Universe, Scoring, Limits, Bounds &
Overrides, Backend-Einstellungen und Raw JSON. PB9 besitzt zusätzlich gemeinsame
**Global**- und **Portfolio**-Bounds. Regeln verwenden native Feldnamen.
Geerbte Seitenwerte bleiben geerbt, bis sie geändert werden. Das reine Öffnen
schreibt angezeigte Standardwerte nicht als feste Overrides zurück.

Globale Bounds gelten für Seiten, die den jeweiligen Wert erben. Die Listen
für Long und Short zeigen ausdrücklich eingetragene Seitenbereiche und können
daher unterschiedlich sein. Unter **Policy settings** findest du die Regeln.
**Global bounds** und **Portfolio bounds** öffnen die jeweiligen Suchbereiche.
Mit **Search global bounds** findest du einen Regler anhand seines Parameternamens.
Die Suche ändert nur die Anzeige. PB9-Regler lassen Platz außerhalb des aktuellen
Bereichs und erweitern ihre Skala nach jedem Ziehen. Damit kannst du TWE und andere
Bereiche mit der Maus vergrößern. Während des Ziehens bleibt die Skala stabil;
native Feldgrenzen gelten weiterhin. Klicke alternativ auf einen Zahlenwert über dem Regler,
um auch Werte außerhalb des angezeigten Bereichs einzugeben. Der Regler erweitert
sich für gültige Eingaben; maßgeblich sind die nativen Feldgrenzen. Der feste
TWE-Vorlagenbereich `[1.5, 1.5]` ist insbesondere keine Obergrenze von 1,5.
Negative TWE-Werte sind ungültig.
**Portfolio policy (account-wide)** und
**Shared defaults (Long and Short)** stehen über den beiden Seitenkarten.
Wähle unter Global oder Portfolio **Add bound** oder unter Long oder Short
**Add override**. Die Auswahl enthält auch Parameter, für die die Vorlage
keinen Bereich vorgibt. Ein Seitenbereich beginnt mit dem globalen Bereich,
falls einer gesetzt ist. **Remove** entfernt den gewählten Bereich.
Der HSL-Modus **portfolio** schaltet die vier zugehörigen Portfolio-Bounds frei.
Entferne beim Wechsel vorhandene globale oder seitenspezifische HSL-Bounds.
Ein fest eingetragener Seitenwert ohne eigenen
Suchbereich bleibt fix. Beim Strategiewechsel können gemeinsame Bereiche für die
neue Strategie erscheinen, wenn bereits eine gemeinsame Strategiesuche
konfiguriert ist. Bestehende Seitenbereiche behalten ihre Seite und Strategie.

**Long overrides** und **Short overrides** oben in den Seitenkarten listen die
Werte, die eine Seite selbst setzt. **Reset** entfernt diesen Seitenwert; die
Seite erbt dann wieder den gemeinsamen Standard (bei reinen Seitenwerten wie
`enabled` den nativen Standard). Seiten-JSON und Regelfelder bleiben synchron;
die jeweils letzte Änderung eines Werts gilt.

Ein **fixed** markierter Bound behält seinen aktuellen Config-Wert, nicht einen
Wert aus dem Regler-Bereich. Der verwendete Wert steht unter der Checkbox als
`uses: …`. Für einen anderen festen Wert änderst du den Config-Wert oder setzt
Minimum und Maximum des Bounds auf diesen Wert. Numerische Regelwerte, die nicht
optimiert werden können, etwa `forager.score_hysteresis_margin` sowie die
Portfolio-Einstellungen für Warmup und Market Orders, sind normale Felder in
den Regelkarten.

PB9-Metriken behalten ihre nativen Namen und Einheiten. CAGR ist nicht PB8-ADG.
Prüfe Ziele und Grenzwerte vor Versionsvergleichen. Szenario-Vorlagen verwenden
native PB9-Ziele und Limits. Wie bei PB8 listet **Additional Parameters**
Einträge aus dem Abschnitt `optimize` auf, für die es noch kein eigenes
Bedienelement gibt. Dazu gehören neue Felder aus der installierten
Passivbot-Vorlage. Bearbeite die Werte direkt in der Liste und speichere mit
**Save**.

Scoring- und Limit-Einträge mit `scenario: null` aus dem nativen Template sind
auch ohne Suite Mode gültig und bleiben beim Speichern unverändert. Benannte
Szenarien benötigen Suite Mode und ein passendes Szenario-Label.

In Suite-Szenarien können `coins` und `ignored_coins` eine Coin-Liste, ein
Textwert (zum Beispiel eine Coin-Listendatei) oder getrennte Long/Short-Auswahlen
sein. Der Editor behält die gespeicherte Form bei. Mit der Auswahl neben dem Feld
wechselst du die Form. **Inherit (base config)** entfernt die Übersteuerung. Eine
leere Liste, ein leerer Text oder eine leere Seite wird als ausdrücklich leere
Übersteuerung gespeichert und ist damit etwas anderes als Inherit. Bei Long/Short
lässt du eine Seite mit **Not set** weg.

### Scenario Generator

Suite Mode verwendet den gemeinsamen Fenstereditor mit dem Titel **PB9
Scenario Editor**. Bei ausgeschaltetem Suite Mode sind gespeicherte
Beispiel-Szenarien inaktiv und werden nicht als Trainingsfenster gezeichnet.
Ihre Definitionen bleiben auch beim Öffnen eines Archiv-Ergebnisses erhalten.
**Generate windows** erstellt nur eine Vorschau; **Check & Apply windows**
aktiviert Suite Mode und ersetzt dessen Szenarien durch diesen Plan.

Neue Vorschauen verwenden 90-Tage-Fenster mit einem Stride von 90 Tagen und
überlappen somit nicht. **Stride days** ist der Abstand zwischen zwei
Fensteranfängen. Überlappende **Rolling Windows** erfordern **Allow overlapping
training windows (Rolling Windows only)**; der Editor zeigt dann die gemeinsam
verwendeten Tage an. Bei **Windows + Holdouts** ist der Stride mindestens so
lang wie ein Fenster; **Sweep Cycles** berücksichtigt zusätzlich die
Cooldown-Tage. Alte 90/30-Einstellungen werden ohne aktivierte Überlappung auf
90/90 angehoben. Bestehende visuelle Fenster ändern sich erst beim Erzeugen
einer neuen Vorschau; Save und Queue bleiben separate Aktionen.

Mit **Distribution** verteilst du die Fenster über den gesamten Zeitraum:

- **End aligned (fixed stride)** behält die bisherige Platzierung mit Holdouts am Ende.
- **Evenly spaced (keep length)** behält Window days bei und verwendet gleiche
  Lücken mit höchstens einem Tag Rundungsunterschied. Ein einzelnes Fenster
  wird zentriert. Passen die getrennten Fenster nicht hinein, verringerst du Länge oder Anzahl.
- **Full range (equal windows)** deckt jeden Tag genau einmal ab. Trainings- und
  Holdout-Anzahl bestimmen die Fensterlängen, die höchstens einen Tag voneinander
  abweichen. Window days und Stride days werden automatisch berechnet.

**Holdout placement → At end (default)** setzt in jeder Variante alle Holdouts
hinter alle Trainingsfenster. Bei vier Trainingsfenstern und einem Holdout ist
der Holdout das fünfte Fenster, auch bei Full range. **Distributed** ist eine
ausdrücklich wählbare Alternative bei gleichmäßigen Abständen und Full range;
sie ist keine chronologische Walk-Forward-Validierung. Holdouts bleiben von der
Optimierung ausgeschlossen. Sweep Cycles bleibt sequenziell. Wähle die Verteilung, klicke **Generate windows** und prüfe die
Vorschau vor **Check & Apply windows**. Die Verteilung bleibt nach Apply und
erneutem Laden erhalten.

## Metrikreferenz

Diese Referenz erklärt die aktuellen **27 nativen Selektoren**: 26 Größen mit
getrennten Long-/Short-Selektoren für die Positionsauslastung. Die Auswahl liest
den Katalog der installierten PB9-Version dynamisch. Grundlage der Erklärungen
sind deren `docs/metrics.md` und Rust-Metrikkatalog. Ältere Ergebnisse können
eine andere Definitionsversion verwenden.

### Einheiten, Ziele und Limits

- **Strategy Equity** umfasst Startkapital, realisierte Handelsgewinne/-verluste,
  Gebühren/Rückvergütungen und unrealisierte Handelsgewinne/-verluste. Direkte
  Wertsteigerungen der Sicherheiten sind ausgeschlossen. Bei reinen
  USD-Sicherheiten entspricht sie der ausgewiesenen USD-Equity.
- **Anteil** verwendet die Skala eins: `0.05` bedeutet 5 %, `1` bedeutet 100 %.
  **Verhältnis** ist einheitenlos. Zeitangaben stehen je nach Name in Stunden
  oder Tagen. Die Hochrechnung auf ein Jahr verwendet 365,25 Kalendertage.
- **Maximieren/minimieren** empfiehlt eine Zielrichtung; **Ober-/Untergrenze**
  empfiehlt ein Limit. PB9 erlaubt ausdrückliche Zielrichtungen und beide
  Limitrichtungen für jede numerische Metrik. Ein zusätzliches Ziel verändert
  Optimierung und Pareto-Front. Reine Risikoziele können Inaktivität begünstigen:
  Kombiniere sie mit passenden Wachstums- oder Aktivitätsanforderungen.
- **Goal** und **Reducer** unterscheiden sich. Bei Ulcer minimiert `goal: min`
  mit `reducer: max` den schlechtesten Quellen-/Szenarienwert. Mean, min, max,
  std und median sind Aggregationen, keine zusätzlichen Metriknamen. Ein
  benanntes Szenario wählt dieses statt des Suite-Aggregats.

### Wachstum und risikobereinigte Performance

| Metrik | Bedeutung | Einheit | Typische Verwendung |
| --- | --- | --- | --- |
| `cagr_fraction_strategy_equity` | Annualisiertes, zusammengesetztes Equity-Wachstum im tatsächlich ausgewerteten Zeitraum: `(Ende / Start)^(365.25 / Tage) - 1`. | Anteil (annualisiert) | Wachstum maximieren. |
| `cagr_fraction_strategy_equity_ew` | Annualisiertes logarithmisches Wachstum mit exponentieller Zeitgewichtung; jüngere Intervalle zählen stärker. | Anteil (annualisiert) | Stärker auf jüngste Entwicklung gewichtetes Wachstum maximieren. |
| `drawdown_max_fraction_strategy_equity` | Größter Rückgang gegenüber dem bis dahin erreichten Equity-Höchststand. | Anteil | Obergrenze für den maximalen Drawdown. |
| `ulcer_index_fraction_strategy_equity` | Quadratischer Mittelwert (RMS) der Drawdowns; berücksichtigt Tiefe und Zeit unter dem Höchststand. | Anteil | Anhaltende/tiefe Drawdowns minimieren. |
| `pain_index_fraction_strategy_equity` | Mittlerer Drawdown aller Beobachtungen, einschließlich flacher Phasen und Drawdowns von null. | Anteil | Durchschnittliche Drawdown-Belastung minimieren. |
| `volatility_annual_fraction_strategy_equity` | Stichproben-Standardabweichung der täglichen Equity-Renditen, auf ein Jahr hochgerechnet. | Anteil (annualisiert) | Obergrenze für Renditeschwankungen. |
| `sharpe_ratio_strategy_equity` | Mittlere Tagesrendite geteilt durch ihre Stichproben-Standardabweichung, mit `sqrt(365.25)` skaliert. | Verhältnis | Rendite relativ zur gesamten Schwankung maximieren. |
| `sortino_ratio_strategy_equity` | Mittlere Tagesrendite relativ zur Abweichung negativer Renditen, mit `sqrt(365.25)` skaliert. | Verhältnis | Rendite relativ zu negativen Schwankungen maximieren. |
| `omega_ratio_strategy_equity` | Summe positiver Tagesrenditen geteilt durch den Betrag negativer Tagesrenditen; nicht annualisiert. | Verhältnis | Positive gegenüber negativen Tagesrenditen maximieren. |

Tagesrendite-Metriken verwenden vollständige UTC-Tages-Schlusskurse. PB9 zieht
keinen risikofreien Zins ab; Sortino und Omega verwenden null als Renditeschwelle.
Beim Sortino-Mittelwert zählen alle Tagesrenditen; nichtnegative tragen null bei.
CAGR ist nicht PB8-ADG. Ohne `backtest.ew_half_life_days` gelten für CAGR EW
360 Tage; ausdrückliches `null` nutzt den nativen Rückfallwert von 180 Tagen.
Es gibt keine EW-Versionen von Sharpe/Sortino/Omega und keine automatischen
USD-/BTC-Kopien dieser Metriken.

### Abdeckung, Aktivität und Haltedauer

| Metrik | Bedeutung | Einheit | Typische Verwendung |
| --- | --- | --- | --- |
| `backtest_completion_fraction` | Tatsächlich abgedeckte Auswertungsdauer / vorgesehene Dauer, auf `[0, 1]` begrenzt. | Anteil | Untergrenze, häufig `1`, für vollständige Abdeckung. Diese schließt eine Liquidation am Ende nicht aus. |
| `fills_gap_max_days` | Längste Ausführungslücke im gesamten Portfolio, einschließlich der Auswertungsgrenzen. | Tage | Obergrenze für lange inaktive Phasen. |
| `fills_gap_time_weighted_mean_hours` | Dauergewichtete Ausführungslücke: `sum(Lückenstunden²) / sum(Lückenstunden)`. Lange Lücken zählen stärker. | Stunden | Längere Inaktivität minimieren. |
| `peak_recovery_max_days_strategy_equity` | Längste Phase unter einem Equity-Höchststand bis zu dessen Wiedererreichen; eine offene Erholung endet am Auswertungsende. | Tage | Erholungsdauer nach oben begrenzen oder als Ziel minimieren. |
| `position_held_max_days` | Längste Episode vom Öffnen bis zum vollständigen Schließen je Coin und Positionsseite, einschließlich noch offener Positionen am Ende. | Tage | Obergrenze für die maximale Haltedauer. |
| `position_held_time_weighted_mean_hours` | Dauergewichtete Haltedauer: `sum(Haltestunden²) / sum(Haltestunden)`. Aufstockungen und Teilschließungen starten die Uhr nicht neu. | Stunden | Lange Halteepisoden minimieren. |
| `gross_turnover_ratio_per_day` | Ein- und Ausstiegsvolumen relativ zum Kontostand unmittelbar vor jeder Ausführung, geteilt durch verstrichene Tage. | Pro Tag | Nur bei gewünschter Aktivität maximieren oder einen Aktivitätsgrenzwert setzen. |

Ohne Ausführungen entsprechen beide Lückenmetriken der tatsächlichen
Auswertungsdauer in ihrer Einheit. Ohne Positionsepisode mit positiver Dauer
sind beide Haltemetriken null. Eine offene Erholung belegt kein späteres
Wiedererreichen des Höchststands. Umsatz zählt Ein- und Ausstiege sowie inaktive
Tage mit: `0.5` bedeutet bei unverändertem Kontostand ein halbes Kontoguthaben
an gehandeltem Bruttovolumen pro Tag. Mehr Umsatz ist nicht grundsätzlich besser.

### Exposure und Gewinnzusammensetzung

| Metrik | Bedeutung | Einheit | Typische Verwendung |
| --- | --- | --- | --- |
| `gross_exposure_rms_ratio_strategy_equity` | RMS des gesamten absoluten Positionswerts zu aktuellen Marktpreisen / Strategy Equity. Long und Short werden addiert. | Verhältnis | Anhaltendes Brutto-Exposure minimieren. |
| `gross_exposure_max_ratio_strategy_equity` | Maximum dieses Brutto-Exposure-zu-Equity-Verhältnisses. | Verhältnis | Obergrenze für Exposure-Spitzen. |
| `position_exposure_utilization_rms_ratio_long` | RMS der Long-Auslastung relativ zu nominalen Positions-/Seitenbudgets (WEL/TWEL), ohne Excess Allowance. | Verhältnis | Long-Budgetauslastung minimieren oder begrenzen. |
| `position_exposure_utilization_rms_ratio_short` | Dieselbe budgetbezogene Auslastung für Short-Positionen. | Verhältnis | Short-Budgetauslastung minimieren oder begrenzen. |
| `loss_profit_ratio` | Betrag negativer realisierter Netto-Ausführungszahlungen / positive realisierte Netto-Ausführungszahlungen, einschließlich Gebühren/Rückvergütungen; ohne unrealisierte Gewinne/Verluste. | Verhältnis | Realisierte Verluste relativ zum Gewinn minimieren. Über `1` bedeutet realisierten Nettoverlust. |
| `short_net_profit_contribution_fraction` | Netto-Short-Handelsgewinn / positiver gesamter Long-/Short-Handelsgewinn, einschließlich Änderungen unrealisierter Gewinne/Verluste und Handelskosten. | Anteil | Unter-/Obergrenzen für die gewünschte Gewinnverteilung auf beide Seiten. |

Positionsauslastung misst Budgetnutzung, kein absolutes Brutto-Exposure. Der
Short-Gewinnanteil benötigt positiven gesamten Nettogewinn. Er kann negativ oder
größer als `1` sein, wenn eine Seite verliert; er wird nicht auf 0–100 % begrenzt.
Grenzen von `0.1`–`0.9` verlangen, dass jede Seite mindestens 10 % des positiven
gesamten Nettogewinns beiträgt.

### HSL-Verhalten und Verluste

| Metrik | Bedeutung | Einheit | Typische Verwendung |
| --- | --- | --- | --- |
| `hsl_panic_episode_loss_max_fraction` | Größter Verlust einer ausgeführten HSL-Episode / Kontostand vor ihrer ersten HSL-Ausführung. | Anteil | Obergrenze für den Verlust einer einzelnen HSL-Episode. |
| `hsl_panic_episode_loss_mean_fraction` | Mittelwert dieser Episodenverlust-Anteile, einschließlich ausgeführter Episoden ohne Verlust. | Anteil | Obergrenze für den mittleren HSL-Episodenverlust. |
| `hsl_execution_episode_count` | HSL-Episoden mit mindestens einer Ausführung einer dieser Episode zugeordneten Order; mehrere Ausführungen derselben Episode zählen einmal. | Anzahl | Untergrenze wie `1`, wenn ein Zeitraum eine HSL-Ausführung enthalten muss. |
| `hsl_triggers_per_year` | Beobachtete HSL-Auslösungen, auf 365,25 Tage hochgerechnet. | Pro Jahr | Häufigkeit der HSL-Auslösungen begrenzen. |
| `hsl_red_time_fraction` | Vereinigte beobachtete RED-Zeit aktiver Controller / beobachtete HSL-Zeit; mit erzwungener Neustart-Abkühlzeit, ohne Warmup. | Anteil | Obergrenze für Zeit unter HSL-RED-Bedingungen. |

Eine Auslösung ohne ausgeführten HSL-Fill ist keine Ausführungsepisode.
Episodenverluste summieren negative Netto-Ausführungszahlungen; profitable
Ausführungen gleichen diese nicht aus. Offene ausgeführte Episoden zählen bis
zum Auswertungsende. Bei Coin-/Positionsseiten-HSL bedeutet RED-Zeit nicht,
dass der gesamte Bot inaktiv war. Core-Definitionsversion 2 zählt auch
Ausführungen zugeordneter HSL-Orders nach Rückkehr des Controllers zu GREEN;
ältere Ergebnisse können andere Regeln verwenden. Mehr Ausführungen oder
Auslösungen sind nicht grundsätzlich besser.

### Verfügbarkeit und gespeicherte Optimizer-Ergebnisse

Der Optimizer berechnet ausgewählte Ziele, aktivierte Limits und notwendige
Gültigkeitswerte. Sein Standardprofil speichert deshalb deutlich weniger als
27 Metriken. Ein eigenständiger Backtest erstellt den Core-Bericht. Zusätzliche
Ziele oder aktive Limits verändern die Optimierung; sie sind keine reine
Anzeigeoption.

Fehlende Datenbasis, ungültige Eingaben und undefinierte Verhältnisse sind nicht
null. PB9 speichert Verfügbarkeits-/Statusmetadaten. Ein ausgewähltes Ziel oder
aktiviertes Limit mit nicht verfügbarem Wert kann einen Kandidaten unzulässig
machen. Manche Metriken benötigen Minutenbeobachtungen oder ausreichend
vollständige Tagesrenditen; prüfe das beim Wechsel des Kerzenintervalls.
Historische Ergebnisse behalten ihre ursprüngliche Definition und ihren
ausgewerteten Zeitraum.

## Configuration prefilter

Unter **Configuration prefilter** bearbeitest du die nativen Einstellungen
von `optimize.prefilter`. Mit **Add check** wählst du eine Metrik, aktivierst
die Regel, wählst Long und/oder Short und setzt optionale Unter- und Obergrenzen.
Eine aktive Regel benötigt mindestens eine Grenze und die Strategie
trailing_martingale. **Remove check** entfernt eine Regel. Ohne aktive Regeln
ist der Prefilter ausgeschaltet.

Die Annahmen für die hypothetischen Prüfungen haben eigene Zahlenfelder.
Mit **Add exposure fraction** und **Remove fraction** bearbeitest du die
Exposure-Liste. Erlaubt sind 1–64 Werte von null bis ausschließlich 0,999.
Speichere mit dem normalen **Save**. Unveränderte geerbte Standardwerte bleiben
geerbt. Prozentwerte werden als Bruch eingegeben, beispielsweise `0.10` für 10 %.

Unter **Run Settings** findest du auch die Optimizer-Overrides der
installierten Version, einschließlich `mirror_short_from_long` und
`couple_unstuck_ema_spans`. `fine_tune_params` verwendet PB9-Selektoren wie
`global.risk`, `long.forager`, `*.strategy.close` oder einen Parameternamen wie
`we_excess_allowance_fraction`.

Das GPU-Backend verwendet dieselben Einstellungen für `population_size` und
Pymoo/NSGA wie das pymoo-Backend; beide Bereiche bleiben daher sichtbar.
**Screening scenarios** listet die Labels der Suite-Szenarien. Hake die Szenarien
für die Screening-Stufe der GPU an; ohne Auswahl ist das Screening aus. Ein
gespeichertes Label, das in der Suite nicht mehr existiert, erscheint als
`(not in Suite)` und muss vor dem Speichern abgewählt werden.

## Kursdaten und Ausführung

Vor dem Einreihen von CPU-/GPU-Optimierungen prüft PBGui die tatsächlich gewählte Quelle einschließlich lokaler Queue Settings gegen bekannte native Marktanfänge und Warmup-Zeiten. Ein nativer Download wird nur abgewiesen, wenn alle Trading-Paare eines benötigten Datensatzes bekanntermaßen zu spät beginnen. Teilweise verfügbare Auswahlen bleiben nutzbar; reine BTC-Referenzdaten zählen nicht als Trading-Kandidaten. Die Fehlermeldung empfiehlt ein sicheres Datum; mit **1st/All** prüfst du den aktuellen Entwurf. Dabei werden keine Kerzen heruntergeladen und keine Daten still verschoben. Unbekannte oder vorübergehend nicht verfügbare Metadaten belegen keinen Fehler. Explizite Kerzenquellen behalten PB9s separate native Prüfung der zulässigen Quelldaten.

Die Suite-Datenvorbereitung berücksichtigt Coin-Auswahl, Zeitraum und Börsen jedes Szenarios. PBGui erneuert nach diesen Overrides die native Optimierungsbindung; die gespeicherte Config und ihre Suchbereiche bleiben unverändert.

PBGui Market Data ist die voreingestellte Kursdatenquelle; neue Entwürfe zeigen den zugehörigen Pfad. Wird diese
Queue-Einstellung geändert, gilt die Quelle der Config. Kerzendateien werden
direkt referenziert. Backtest und Optimize verwenden wie PB8 gemeinsam den dauerhaften nativen
Cache unter `caches/` der konfigurierten PB9-Installation. Downloads,
Abdeckungsinformationen und vorbereitete Daten bleiben zwischen Läufen
wiederverwendbar. PBGui-Kerzen bleiben an ihrem bisherigen Ort. OHLCV Readiness
und 1st/All-Datumssuche verwenden die nativen PB9-Werkzeuge. Sie kopieren oder
laden keine Kerzen vor; fehlende Historie holst du über **Market Data**.
Offline-Modus benötigt vollständige lokale Kerzen und öffentliche Marktmetadaten.

Beide Datumsvorschläge folgen der BTC-Collateral-Regel der installierten nativen Version. Mit **btc_collateral_target_ratio = 0** blockiert fehlende optionale BTC-Referenzhistorie keine USD-only-Datumsvorschläge. Native Suite-Overrides bestimmen, welche Datensätze BTC weiterhin benötigen. Benötigte BTC-Referenzen berücksichtigen natives Warmup und müssen bis zum Enddatum reichen; gelesen werden Kataloggrenzen oder höchstens zwei Rand-Tagesdateien pro Börse, ohne Download oder vollständigen Historien-Scan. Ältere Runtimes ohne explizite Regel für optionale Referenzen behalten die strikte Prüfung. Trading-Historie und interne Lücken prüfen weiterhin OHLCV Readiness und die native Validierung. **1st** bleibt beim frühesten Trading-Markt; später gelistete Coins müssen zu diesem Datum noch nicht existieren. Die PB8-Suche und die Anforderungen der Cloud-Export-Readiness bleiben unverändert.

1st/All funktioniert direkt mit ungespeicherten Entwürfen und verwendet die
aktuellen gültigen Editorwerte. Coin-Auswahl und Seiten-JSON bleiben synchron.
Änderst du die Konfiguration während einer Suche, wird deren älteres Ergebnis
nicht übernommen.

Die Cloud-Prüfung im Editor läuft mit höchstens einer Anfrage gleichzeitig. Überholte Zwischenstände werden übersprungen; **Save & Queue** nutzt eine laufende Prüfung derselben erfassten Config mit oder wartet, um seinen aktuellen erfassten Stand zu prüfen. PB9-Cloud-Prüfungen warten bis zu 20 Sekunden auf einen freien nativen Prüfplatz, mit begrenzter Warteschlange und unveränderten Worker-Grenzen. Abbruch und ein angeforderter API-Neustart beenden die wartende Zulassung; bereits gestartete Speicher-/Queue-Aktionen werden nicht automatisch wiederholt.

Save & Queue prüft die native Config und speichert einen unveränderlichen
Queue-Snapshot. PB9 nutzt auch für die Cloud dieselbe kombinierte Anfrage: Identische native Prüfungen werden nur innerhalb dieser Anfrage wiederverwendet. Der gerade gespeicherte Snapshot geht direkt an die gemeinsame registrierte Cloud-Vorbereitung, ohne erneutes Laden der gleichnamigen Config oder getrennte Browser-Aufrufe für Prüfung, Speichern und Vorbereitung. Nach der Zulassung erscheint der Job als **preparing**; Candle-Prüfungen, Paket-Erstellung und abschließende Worker-Kompatibilität bleiben vor jeder Miete erforderlich. Beim Bearbeiten einer Vast.ai-Queue-Zeile werden die eingefrorene
Config, das Iterationslimit, die Startoptionen und die Stagnationseinstellungen
dieses Jobs mit **Run on: Vast.ai** und GPU-Backend geöffnet. Eine später
gespeicherte gleichnamige Config ersetzt sie nicht. Gespeicherte Trainings- und
Holdout-Fenster bleiben erhalten. Neue Jobs behalten ihre ursprünglichen
GUI-Metadaten zusätzlich lokal; dieser Editor-Datensatz wird nicht zum Worker
hochgeladen. Ältere Jobs nutzen ihre geprüften Worker-Eingaben und gespeicherten
Fenster-/Startmetadaten. Fehlende oder ungültige Snapshots führen zu einem Fehler
statt zu Defaults. Der gewählte Cloud-Job, ungespeicherte Änderungen und die
Rückkehr zur Queue bleiben beim Neuladen erhalten.
Bei Online-Jobs erfolgen Metadaten- und Kursdatenabrufe erst
beim nativen Start, nicht in einer zusätzlichen Exchange-Abfrage beim Einreihen.
Offline-Jobs behalten ihre lokalen Startdatum-Prüfungen. Identische
Optimizer-Prüfungen werden nur innerhalb derselben Anfrage wiederverwendet,
solange der saubere Quellstand und die Umgebung unverändert bleiben.

Save, Save & Queue, Autostart, CPU-Overrides, Pareto-Seeds und Checkpoint-Resume
verwenden denselben Ablauf. PB9 prüft Quell-Commit, Schema und unveränderliche
Eingaben vor dem Start. Einreihen, Starten und Fortsetzen erfordern einen
PB9-Checkout ohne lokale Änderungen; gespeicherte Ergebnisse bleiben auch mit
lokalen Änderungen lesbar. Unter **Services** erscheint die Steuerung
**PB9 Optimize Queue**, die du dort wie die PB8-Queue stoppen und starten kannst. Ein API-Neustart stellt die Steuerung wieder her, während
unabhängige Optimizer weiterlaufen. Stop betrifft nur einen verifizierten Prozess.

Die geschätzten Coin-Kerzen pro Kandidat verwenden den aufgelösten
PB9-Trainingsdatenplan und die gemeinsame Kerzenzählung. Trainingsfenster zählen
einmal; Holdouts, Warmup und Iterations-/Populationsfaktoren zählen nicht mit.
Dynamische Coin-Auswahl oder unaufgelöste Datumswerte erscheinen als **—**.

## Native Startoptionen

Diese Felder stehen in den gemeinsamen Ausführungseinstellungen zur Verfügung;
Raw JSON muss dafür nicht bearbeitet werden:

- **Run scenarios** wählt Suite-Szenarien aus (`--scenarios`). Ohne Auswahl
  werden alle konfigurierten Szenarien ausgeführt. Die Liste folgt Änderungen
  an der Suite; entfernte Labels müssen vor Speichern oder Einreihen korrigiert werden.
- **Filter starting configs** prüft gespeicherte Seed-Metriken gegen die am Ende
  aktiven Limits (`--filter-starting-configs`). Metriken werden nicht neu berechnet.
- **Maximum starting configs** begrenzt die Anzahl der Seeds
  (`--compress-starting-configs N`). Leer bedeutet keine Komprimierung.
  Beide Seed-Optionen benötigen **seed_mode self oder path**, keinen frischen
  Lauf und kein Checkpoint-Resume. Für den Metrikfilter eignen sich gespeicherte
  Pareto-Ergebnisse.
- **Preparation manifest** importiert den abgeschlossenen JSON-Bericht von
  `passivbot download --for-optimize` mit höchstens 4 MiB. Ein Plan ist noch
  kein abgeschlossener Bericht. PBGui speichert den Bericht als privaten Anhang unter
  `data/opt_v9_manifests`; Config und Browser-Entwurf enthalten nur die Referenz.
  Jeder eingereihte Job friert den Inhalt unabhängig ein und übergibt ihn über `--preparation-manifest`. PB9 vergleicht seine tatsächlich
  vorbereiteten Eingaben vor der Auswertung mit diesem Bericht. Der Bericht
  ist optional; er ersetzt keine Kursdatenquelle und kopiert keine Kerzen.
  **Remove manifest** entfernt diese zusätzliche Anforderung.

Akzeptiert werden nur Optionen, die der installierte PB9-CLI anbietet. Die Queue
speichert die Auswahl. Checkpoint Resume übernimmt Szenarien und Manifest aus
den Ergebnis-Metadaten; Seed-Filter und Komprimierung gelten dabei nicht.
Alte Jobs ohne diese Optionen behalten ihr bisheriges Verhalten.

## Ergebnisse und Archive

**Queue → Show results** filtert die Ergebnisse nach dem gespeicherten Config-Namen, auch bei nativen PB9-Ergebnisdateien. Der Filter bleibt bei Browserreload erhalten. Die Ergebnisordner behalten ihre Zeitstempel-Namen; eine Konvertierung der Ergebnisse ist nicht nötig.

Die Pareto-Auswahl **Statistic** bezieht sich auf die gespeicherten Trainingsfenster. PB9 speichert gegebenenfalls nur die für Ziele oder Limits benötigten Auswertungen. Sind alle Fensterwerte vollständig und endlich, ergänzt PBGui fehlende Mittelwerte, Minima, Maxima, Mediane und Populations-Standardabweichungen nur für die Anzeige. Gespeicherte Statistiken bleiben maßgeblich. Ausdrücklich nicht verfügbare oder unvollständige Werte bleiben unbekannt; ausgewählte Spalten zeigen dann einen Strich. Beim Drawdown ist **mean** der Durchschnitt über die Fenster; **max** zeigt das schlechteste Fenster. Optimierungsziele und Grenzen werden dadurch nicht verändert.

Results/Paretos verwenden die gemeinsamen Metrik-, Kandidaten-, Seed-, 3D-,
Pareto-Dash- und Pareto-Explorer-Ansichten sowie native PB9-Backtest-Entwürfe.
Die Spalte **Strategy** zeigt das native `bot.portfolio.strategy_kind`. Der
Pareto Explorer ist auch über **PBv9 → Pareto Explorer** erreichbar; seine
Optimize-Presets verwenden native PB9-Metriken und behalten die Limits des Laufs. Archivexport und -import
nutzen vorhandene Transaktionen und Kollisionsdialoge mit dem PB9-Slot.
Native Regeln und unbekannte gespeicherte Felder bleiben erhalten.

**Queue Backtest** und **Queue Validation** reihen PB9-Kandidaten in die
PB9-Backtest-Queue ein. **Open Queue** öffnet dieselbe PB9-Queue im aktuellen Browser-Tab, auch während der Vorbereitung; Status und
Autostart-Anzeige gehören zu PB9. Beim Einreihen bleiben die aktuelle
Optimize-Ansicht und die Auswahl erhalten.

Jeder Holdout verwendet die im Fenster gespeicherten Börsen. Fehlt diese Angabe, übernimmt er die Börsen des Kandidaten. Zwei Fenster mit gleichem Zeitraum und unterschiedlichen Börsen ergeben getrennte Tests. Der Test über den gesamten Zeitraum behält seine eigene Börsenauswahl.

Gespeicherte Pareto-Dateien enthalten neben der Config auch Auswertungsdaten.
PBGui verwendet den Ergebnisleser der installierten PB9-Version, um vor dem
Öffnen oder Einreihen eine gültige Config zu entnehmen. Laufzeitfelder wie
`backtest.coins` werden nicht als Config-Parameter weitergegeben. Das gespeicherte
Ergebnis, die ausgewählten Regeln und die Datumswerte bleiben unverändert.

### Sweep Cycles

PB9 hat keine Gain-Metrik. Sweep Cycles berechnet das Wachstum jedes Fensters
aus der fensterbezogenen `cagr_fraction_strategy_equity` und dem tatsächlich
ausgewerteten Zeitraum, den PB9 für dieses Fenster speichert
(`suite_metrics.sources`), nicht aus den geplanten Szenario-Daten. Ein vorzeitig
beendeter Lauf zählt daher mit seiner echten Dauer. Das Sweep-Preset setzt diese
Metrik als erstes Ziel. Änderst du die Ziele, behalte
`cagr_fraction_strategy_equity` als Ziel oder Limit, damit PB9 sie für jedes
Fenster aufzeichnet.

Sweep wird als nicht verfügbar angezeigt, wenn sich der Gewinn eines Fensters
nicht genau wiederherstellen lässt: Der ausgewertete Zeitraum fehlt, das Fenster
mittelt mehrere Börsen, die CAGR beträgt -100 % oder liegt so nah daran, dass das
Ergebnis ungenau wäre, oder die Werte überschreiten den Zahlenbereich.

### PB8-Migration

Auf der Seite **PBv8 → Optimize** öffnet **V9** neben einer gespeicherten Config
oder Pareto-Config den offiziellen PB8→PB9-Konverter. Prüfe die vorgeschlagenen
Änderungen und Warnungen und öffne das Ergebnis als ungespeicherten
PB9-Optimize-Entwurf. Die PB8-Quelle bleibt unverändert. PBGui-Laufeinstellungen
(Starting Configs, Fine-Tune, Polish und Ausführung) werden nicht übernommen.
Der Konverter unterstützt die PB8-Schemata v8.0.0, v8.1.0 und v8.6.0.

## Optimizer Settings

Queue Settings steuert Autostart, CPU-Zuteilung und die voreingestellten PBGui-Kursdaten. Run Settings enthält Iterationen, Backend, Seed, Fine-Tuning, Polishing und optionale Stagnationserkennung. Geerbte Werte bleiben ohne Änderung ungepinnt.

## Vast.ai

Die Vast-Statistik liest PB9s datierte Zähler `completed` und `screened`. **Completed / min** misst abgeschlossene native Kandidaten einschließlich abschließender Prefilter-Ablehnungen; **Screened / min** misst Kandidaten der Screening-Phase. Ausstehende Arbeit und GPU-Zeilen einzelner Szenarien zählen nicht als abgeschlossene Kandidaten. Die Raten verwenden echte Zählerdifferenzen und zeigen Messintervall und Alter der Stichprobe an. PB8 behält Proxy-/Exact-Einheiten. Completed / USD ist eine Schätzung anhand der Rechenrate ohne Start-, Transfer- und Leerlaufkosten.

Der OHLCV-Preflight verwendet PB9s Regel für externe Daten: Jeder Coin und jede Börse beginnt bei der ersten vorhandenen echten Kerze, wenn der angeforderte Warmup früher beginnt. Das bestimmt kein Listing-Datum und erfindet keine früheren Kurse. Leere Datensätze, zu große interne Lücken und fehlende Endkerzen verhindern die Vorbereitung weiterhin vor einer Miete.

Die Offline-OHLCV-Prüfung folgt PB9s Regel für externe Daten: Jeder Coin und jede
Börse beginnt bei der ersten vorhandenen echten Kerze. Ein früher angeforderter
Warmup benötigt keinen Listing-Nachweis. Leere Daten, zu große innere Lücken und
fehlende Kerzen am Ende blockieren die Vorbereitung weiterhin vor der Miete.

Konto, Marktplatz und Bedienung werden mit PB8 geteilt. PB9 benötigt ein eigenes,
fest gepinntes Worker-Image mit nativem GPU-Vertrag. Das veröffentlichte PB9-Image
wird unabhängig von PB8 über seinen unveränderlichen Digest ausgewählt. Vor der
Miete prüft PBGui, dass genau dieser Digest ohne GitHub-Zugangsdaten öffentlich
herunterladbar ist. Ein fehlendes oder ungeprüftes Image sperrt die Miete;
es gibt keinen Rückfall auf ein PB8-Image. Ein lokaler Image-Build veröffentlicht
nichts, mietet keine GPU und installiert nichts auf einem Host. Ein Test auf einer
echten GPU ist nötig, bevor der Cloud-Ablauf als verifiziert gilt.

GPU-Optimierung wurde bereits mit synthetischen Daten auf echter Hardware geprüft. Neue PB9-Performance-Tests verwenden **Pipeline-Protokoll 6** und benötigen ein passendes veröffentlichtes Worker-Image. Der veröffentlichte Worker `ce9c2e4-official-v9-v1` unterstützt dieses Protokoll und hat die Offline-Protokollprüfungen bestanden; für dieses Image wurde keine neue physische GPU-Prüfung durchgeführt. Alte Protokoll-5-Messungen bleiben lesbar; ihr 128/256-Plateau gilt nicht als Hardware-Optimum.

Die Standard-Batch-Reihe ist **128, 512, 1024, 2048, 4096, 6144, 8192**: natives Max, zunächst 128 behaltene Individuen und eine Suchkohorte entsprechend der angeforderten Batch-Größe. Die ganze Reihe wird trotz eines frühen Plateaus geprüft. Danach folgen Populationen 256, 512 und 1024 bei der besten Kohorte, soweit sie hineinpassen. Eigene Suchgrenzen ergeben eine begrenzte Reihe mit den CUDA-Übergangsgrößen in diesem Bereich. Gemessen wird Durchsatz, nicht die für Handelsqualität beste Population.

Das optionale **Pipeline-Protokoll 7** prüft zusätzlich behaltene Populationen von 2.048, 4.096 und 8.192 sowie Population 8.192 mit Ausführungsbatches von 1.024, 2.048 und 4.096. Kohortengröße und physische Batch-Größe werden getrennt erfasst. Vor jeder Miete verlangt es ein ausdrücklich verifiziertes neueres Worker-Image; bestehende Protokoll-6-Images behalten ihre bisherige Matrix. Die erweiterte Standardmatrix umfasst höchstens 16 Fälle (bis zu 21 bei eigenen Batch-Reihen), verlangt mindestens 1.200 Sekunden Zeitlimit pro Fall und zwei vollständige warme Kohorten im Messintervall. Die vollständige Kalibrierung kann deutlich länger als ein kurzer Funktionstest dauern. Erkannte GPU-Speicherfehler und Zeitüberschreitungen bleiben als fehlgeschlagene Fälle sichtbar und können nicht gewinnen; ungültige Messdaten und Abbruch beenden weiterhin die Prüfung. Gewählt wird nach vollständigem Kandidatendurchsatz, nicht nach Watt oder Auslastung. Mietbudget und Abschaltfrist bleiben verbindlich.

Jeder Fall läuft in einem neuen Optimizer-Prozess mit demselben eingefrorenen Input und Seed. Die erste abgeschlossene Gruppe mit tatsächlicher Arbeit wird verworfen. Benötigt werden mindestens eine vollständige Folgekohorte und fünf Minuten **monotone Laufzeit**, einschließlich Suchplanung, Vorbereitung und Ergebnisverarbeitung. Bereits gepufferte Anfangsergebnisse, Teilgenerationen, Fehler, Vorfilter und reine Cache-Treffer werden nicht als abgeschlossene Messarbeit anerkannt. Angeforderte Batch-Größe und beobachteter Dispatch-Bereich sind getrennt. Der Bericht zeigt vollständige Kandidaten/min, Szenario-GPU-Zeilen, Kohortenanzahl und mittlere/maximale Leistungsaufnahme; Watt dienen der Diagnose, nicht der Auswahl.

Nur eine vollständige gültige Matrix kann zum Profil werden. Timeout, Mietende, Abbruch und fehlerhafte Fälle erhalten ihre Teilbefunde ohne automatische Empfehlung. Budget, Deadline und Aufräumen gelten weiterhin; echte große Datensätze können deutlich länger als die Small-Referenz benötigen. Normale Optimizer-Jobs mieten keine GPU für einen Tuning-Vortest. PB8 behält seinen Ablauf.

Ein angenommenes PB9-Profil benötigt denselben Workload, Strategie/Datenumfang, Max-Modus, Dispatch-Budget, gemessene GPU samt Leistungsgrenze, CPU-Modell/effektive Kernzuteilung, CPU-Worker, Quellstand und Worker-Image. Batch und Kohorte auf Auto lassen sich unabhängig von der Population auflösen; eine feste Population muss der gemessenen entsprechen. Andere feste Werte sowie off/refresh/conservative bleiben maßgeblich. Alte oder unpassende Profile erzwingen weder Off noch PB8-Proxy-Größen. Ohne passende Messung bleiben Population, Batch und Kohorte natives Auto. PBGui erzwingt keine ungemessene Ausweichgröße. Natives Max verwendet hardwareabhängig breite Suchkohorten unabhängig von der behaltenen Population; Conservative behält seine engere native Suchstrategie.

Native Cloud-Pakete enthalten dieselben Startoptionen und verwalteten Seeds.
Bei der Übergabe eines Cloud-Ergebnisses an einen lokalen Backtest oder Config-Entwurf
ersetzt PBGui den internen Worker-Kerzenpfad durch den lokalen PBGui-Marktdatenordner.
Eigene Quellpfade und die gespeicherten Ergebnisdateien bleiben erhalten; Kerzen
werden dabei nicht kopiert.
Lokale Pfade werden durch geprüfte Paketpfade ersetzt. Exportiert werden die
Trainingseingaben der ausgewählten Szenarien. Lokale Checkpoints verwenden
lokales Resume; Cloud Requeue startet einen neuen Job. Der Worker ist auf den
öffentlichen Stand `ce9c2e4` gepinnt. Vor der Vorbereitung muss die lokale PB9-Quelle
dazu passen. Validate prüft dies vor der Konfigurationsvorbereitung; Queue lehnt Abweichungen vor dem Anlegen eines Jobs und vor dem Zugriff auf Vast-Zugangsdaten ab. Install PB9 / Update PB9 installiert standardmäßig denselben Release-Commit. Eine ausdrücklich gewählte andere Branch-Version bleibt lokal nutzbar, für Vast muss die Quelle übereinstimmen. Die bestehende Installation wird nicht automatisch aktualisiert.
Ein lokaler Vorbereitungsbericht kann Cloud-Eingaben mit abweichender
Datensatzidentität ablehnen. Die native Prüfung wird nicht umgangen.

Neue lokale GPU- und Vast-PB9-AI-Loops erforschen **Optimizer-Einstellungen für
eine spätere tiefe Suche**. Jedes Experiment verändert wirksame Bounds, Limits
oder Scoring bei gleichem freigegebenem Arbeitsbudget, neuer controllerseitiger
Zufälligkeit und festen Hardware-Einstellungen. Eine bessere Bot-Config ist ein
separates mögliches Ergebnis. Derselbe beste Bot beendet oder entwertet die
Optimizer-Forschung für sich genommen nicht.

Claudes strukturierter Entscheidungsvertrag enthält die separate Optimizer-Bewertung,
das Experiment mit festem Arbeitsbudget und die Antworten auf Rand-Signale. Eine
abgelehnte KI-Entscheidung erhält abgeschlossene Optimizer-Ergebnisse und
CPU-Prüfungen. Nach Beheben der Ursache setzt Resume die Entscheidung fort,
statt kostenpflichtige Optimizer-Arbeit zu wiederholen.

Rand-Experimente verwenden die gemeldete Mindestbewegung und den vorgeschlagenen
Endpunkt. Native PB9-Wertebereiche gehen einer pauschalen Erweiterung um 10 % vor:
Eine nichtnegative Cooldown-Gewichtung darf null, aber nicht negativ werden.
An festen Domänengrenzen ist Beibehalten mit einer anderen Optimizer-Hypothese
möglich. Abgelehnte Vorschläge nennen den Parameter und die erwartete Bewegung
für eine gezielte Korrektur.

Für **jeden Parameter und beide Endpunkte** ist eine Erweiterung freiwillig, auch
nach Stillstand oder beim Anpassen eines anderen Bounds. Jedes Signal benötigt
weiterhin ein ehrliches **adjust** oder begründetes **retain**. Nutzergrenzen im
Zieltext gelten ebenso wie strukturierte Vorgaben: Diese Endpunkte bleiben
bestehen; stattdessen werden andere wirksame Bounds, Limits oder Scorings getestet.
`batch_recommended` bezeichnet einen möglichen zusammenhängenden Versuch und
erzwingt keine Änderung. Unveränderte Wiederholungen, falsche Anpassungsbehauptungen
und Verstöße gegen harte Config-/Metrik-Prüfungen werden weiterhin abgelehnt.
Ausgangs-Bounds bleiben veränderbar, sofern der Nutzer sie nicht begrenzt hat.

Die harte maximale TWE begrenzt auch Rand-Experimente, wenn die Grenze nur im
geprüften Template gespeichert ist. Nahe der Grenze endet die vorgeschlagene
Erweiterung dort; an der Grenze darf der Endpunkt bei einer anderen
Optimizer-Hypothese beibehalten werden. Nach Installation dieser Korrektur und
API-Neustart erstellt **Resume** veraltete Rand-Anweisungen für eine pausierte
Entscheidung neu. Abgeschlossene Optimizer-Ergebnisse und CPU-Prüfungen bleiben
erhalten; dieser Regelkonflikt erfordert weder eine neue Loop noch Re-baseline.

Ein API-Start kann zusätzlich `max_total_rental_budget_usd` als Gesamtgrenze der
Vast-Mietfreigaben setzen. Normale Mieten reservieren ihr volles Budget gegen diese
Grenze, auch bei fehlgeschlagenen oder gelöschten Mieten. Ist sie ausgeschöpft,
pausieren weitere Mieten; unbekannte Abrechnungsnachweise sperren sie ebenfalls.
Bei einem ausdrücklich freigegebenen GPU-Ersatz im selben Loop müssen die Kosten
der bestätigt gelöschten Kette einschließlich konservativer Transferreserven und
Abrechnung plus Ersatzbudget unter der unveränderten Gesamtkappe bleiben. Derselbe
Nachfolger wird nur einmal gezählt; unbekannte Kosten und fremde Reservierungen
bleiben sperrend. Zusätzliches Gesamtbudget wird daraus nicht abgeleitet.
Dies ist eine vorsichtige Freigaberechnung, keine Anbieterrechnung. Ohne diese
Angabe bleibt die gemeinsame Regel pro Miete bestehen. Gemeinsame
Vast-Einstellungen werden nicht verändert.
Unabhängige lokale CPU-Prüfungen der Trainingsfenster vergleichen die Versuche
nach gemeinsamen erklärten Kriterien, gültigen Kandidaten und Messabdeckung.
GPU-Fitness und Nutzerberichte für Holdout/Full belegen keine Optimizer-Qualität.
Der PB8-Vertrag zur Übernahme exakter Worker-Nachweise gilt nicht automatisch
für PB9-Vast-Ergebnisse.

Im Bericht zeigt **Optimizer settings for deep search** die separaten Empfehlungen
und **Work budget**. **Download optimizer recommendations** exportiert die
gemessenen nativen PB9-Optimizer-Eingaben mit gelöschtem Seed statt des besten Bots.
Kurze Versuche beweisen keine Leistung einer späteren tiefen Suche. Bereits
gespeicherte, wartende, laufende oder abgeschlossene Loops behalten ihren bisherigen
Entscheidungsvertrag. Erstelle einen neuen Lauf aus der gespeicherten Definition,
um die Forschung zu nutzen. Recovery-Folgeläufe übernehmen den Vertrag ihres
Elternlaufs und benötigen neue Trainingsnachweise.

**Create AI Loop** öffnet einen Entwurf, sobald die Startkonfiguration und die Konfigurationsliste vorliegen. Ladefehler erscheinen direkt bei der Aktion. Bei **Local GPU** prüft PBGui die Kompatibilität im Hintergrund. Währenddessen kannst du den Entwurf bearbeiten und speichern. **Save & Queue** für die lokale GPU wird erst nach erfolgreicher Prüfung freigegeben. Dauert ein Lesevorgang im Editor mindestens zwei Sekunden, protokolliert PBGui den Schritt und die Dauer.

KI-Vorschläge und **AI Loop Template**, **AI Loops Config**, **AI Loops Queue**
sowie **AI Loops Results** verwenden denselben Ablauf wie PB8 mit eigener
PB9-Runtime. Die KI erhält die installierte PB9-Dokumentation und den nativen
Metrikkatalog. Global-/Portfolio-Regeln und sparsame Long-/Short-Overrides bleiben
im nativen Format. Vorschläge werden erst nach ausdrücklicher Prüfung gespeichert;
dabei startet kein Job und es wird keine GPU gemietet.

Vor jedem nativen Start bindet die Loop-Prüfung den PB9-Commit und die Kerzenwerte
in den nativen Basis-/Szenario-Datenfenstern einschließlich Warmup und Referenzdaten.
Neue Loops bleiben bei erneuter Komprimierung oder Änderungen außerhalb dieser
Fenster vergleichbar. Bei nicht verfügbarer Runtime oder nicht prüfbaren Eingaben
wartet die Loop und versucht es innerhalb ihrer bestehenden Zeitgrenze erneut.
Tatsächliche Daten-/Versionsänderungen stoppen den Vergleich. Die KI-Diagnose
enthält getrennte Fehlercodes, erwartete/tatsächliche Fingerprints und höchstens
100 abweichende relative Dateieinträge, auch ohne natives Prozesslog.
Alte Fingerprints werden nur bei weiterhin passendem ursprünglichem Byte-/Metadaten-
Nachweis aktualisiert. Bereits beendete Loops werden nicht automatisch neu basiert
oder gestartet.

Bei einem Fehler der Eingabeprüfung auf **Local GPU** öffnest du **AI Loops Results →
Open** für den Lauf oder die unvollständige Runde. Nach abgeschlossenem Aufräumen
kann **Re-baseline & Validate** die vorhandenen Ergebnisse erfolgreich abgeschlossener
Optimizer übernehmen. Wähle neue Runden-/Zeitgrenzen und prüfe Kandidatenzahl und
Limits in der Vorschau. Die Bestätigung erstellt einen verknüpften wartenden Eintrag
in **AI Loops Queue**; **Start Selected** startet ihn separat. Zuerst muss ein neuer,
vollständiger und vergleichbarer Basis-Backtest abgeschlossen sein. Danach werden
Kandidaten für neue CPU-Validierungen ausgewählt. Der abgeschlossene Optimizer muss
für diese wiederaufgenommene Runde nicht erneut rechnen. Frühere Messungen bleiben
historisch; der ursprüngliche Lauf und seine Nutzerberichte bleiben erhalten.
Voraussetzung ist derselbe PB9-Commit wie beim abgeschlossenen Optimizer. Fehlende
Dateien, eine geänderte Vorschau oder noch nicht abgeschlossene Bereinigung sperren
die Wiederaufnahme mit einer Erklärung. Doppelte Anfragen verwenden denselben
wartenden Folgelauf. **Continue** bleibt die getrennte Option für einen bereits
qualifizierten exakten Checkpoint.

Die Eingabeprüfung übernimmt bereits nativ angewendete PB9-Szenarien mit ihren
Overrides, Daten und Coins; diese werden nicht nochmals als PB8-Szenarien
interpretiert. Lokale PB9-Loops mit reinem USD-Kapital benötigen keine optionalen
BTC-Referenzdateien. Als Handelscoin oder für BTC-Sicherheiten bleibt BTC
erforderlich, ebenso die Trainings- und Warmup-Historie aller Handelsmärkte.
Vorhandene Referenzdateien bleiben im Fingerprint enthalten. Fehlgeschlagene
Prüfungen nennen die Planungsstufe und einen begrenzten Fehlergrund, etwa fehlende
Mappings oder Historie. Sie legen keinen Queue-Eintrag an und starten alte Läufe
nicht automatisch neu.

Hyperliquid-HIP-3-Kennungen wie `xyz:BABA` werden demselben zugeordneten Markt
wie `XYZ-BABA` zugewiesen. Der DEX-Namensraum bleibt erhalten: Einfaches `BABA`
und BABA auf einem anderen DEX sind getrennte Märkte. Fehlende, widersprüchliche
oder mehrdeutige Mappings sperren den Start weiterhin. Fehlermeldung und
gespeichertes PBGui-Log nennen Börse, angefragte/normalisierte Kennung und eine
begrenzte Kandidatenliste (oder `none`). Vorhandene Kerzendateien allein ersetzen
kein fehlendes Mapping.

Bei einer allgemeinen Claude-Ablehnung des Evidence-/Decision-Vertrags kann die
interne KI genau diese PB9-Loop-ID lesen. Detaillierte Run-Abfragen enthalten
`ai_pause.details.rejections`, die letzten vier Claude-Ablehnungen,
`last_ai_request`, den Evidence-Status und das im Loop konfigurierte Modell.
Fehlende Pflichtseiten-Offsets, ungültiges JSON und Validator-Ablehnungen bleiben
unterscheidbar; aus der allgemeinen Meldung allein folgt keine Ursache.
Der Loop-bezogene Debug-Export enthält dieselben bereinigten Entscheidungsdaten,
auch bei archivierten Läufen. Diese Lesezugriffe starten das Training nicht neu.

Bei HIP-3-Loop-Baselines, Validierungen und reinen Nutzerberichten ohne explizites
`ohlcv_source_dir` oder `hlcvs_data_dir` ergänzt PBGui seinen Market-Data-Datenpfad
im privaten Backtest-Queue-Snapshot. PB9s impliziter lokaler Cache-Leser lehnt
`xyz:`-Märkte ab; die explizite Quelle wählt den unterstützten Candle-Leser.
Gespeicherte Configs und gesetzte Datenpfade bleiben erhalten, ebenso Offline-/
Archiv-Einstellungen, Gap-Toleranz und die Coin-Kennungen mit DEX-Namensraum.

Nach einem abgeschlossenen Optimizer liest PBGui die gespeicherten Kandidaten und
prüft ihre nativen Configs in begrenzten Gruppen, bevor die KI auswählt. Dabei werden
keine weiteren Backtests gestartet; CPU-Validierungen folgen erst nach der Auswahl.

**Queue Selected** zeigt sofort den Schritt zur KI-Auswahl/Vorbereitung und die
verstrichenen Sekunden während der nativen Prüfung. Bei Erfolg öffnet sich
**AI Loops Queue** mit den neuen Einträgen ausgewählt; **Start Selected** startet
sie. Fehler bleiben sichtbar und geben die Queue-Aktion ohne automatischen
Wiederholungsversuch wieder frei.

Die Loop-Startvorbereitung setzt bei Seiten ohne Positionskapazität auch die TWE
in der privaten Startkonfiguration auf null. Exposure-Bereiche aktiver Seiten
bleiben erhalten. HSL On/Off wird nur für die zum gespeicherten HSL-Scope passenden
Controller gesetzt: Portfolio beim Portfolio-Scope, Global/Long/Short bei Coin-
oder Positionsseiten-Scope. Die gespeicherte Quellkonfiguration bleibt erhalten.

Eine fehlgeschlagene Einreihungs-/Startfreigabe, bei der kein Loop angelegt wurde,
kann mit derselben gespeicherten Definitionsrevision erneut geprüft werden.
PBGui prüft die alte fehlgeschlagene Freigabe und gespeicherte Läufe, bevor die
einmalige Startsperre übernommen wird. Vorhandene Läufe, ein unklarer
Freigabestatus oder unlesbare Laufdaten verhindern einen zweiten Start.
Eine neue Nutzerfreigabe bleibt erforderlich; es gibt keinen automatischen Startversuch.

Die Daten-Fingerprints der Loops verwenden native PB9-Datenpläne ohne reine
PBGui-Metadaten. Der native Warmup jedes Plans wird im erwarteten Listenformat
an den gemeinsamen Tagesdatei-Leser übergeben; mehrfach verwendete
Szenario-Dateien werden nur einmal im Fingerprint berücksichtigt.

Die automatische Datumssuche übergibt ausgewählte Coins als native Inline-Listen
unter `bot.long/short.universe` und aktiviert die in Direction gewählten Seiten.
Ein Richtungswechsel verwirft den bisherigen automatischen Datumsnachweis.
Die PB8-Struktur `live.approved_coins` wird nicht an den PB9-Helper gesendet.
Bei nativen PB9-Daten verwendet der Adapter den installierten Katalogplaner
ohne das alte PB8-Quellordnerargument. Katalogzugriffe bleiben lesend;
bestätigte Lücken behalten ihren nativen Sperrstatus.

**AI Loop Template** verwendet **Completed GPU candidates / round** und
übergibt `run_limit_mode="iters"`, `run_iters` und natives `optimize.iters`.
Neue/zurückgesetzte Vorlagen starten mit **16.384 Kandidaten pro Runde**;
ältere Browserentwürfe mit dem bisherigen Standard 100.000 übernehmen einmalig
16.384, ohne andere Einstellungen zurückzusetzen. Andere Budgets und anschließend
ausdrücklich eingegebene 100.000 bleiben erhalten. Das ist ein Startwert, kein
gemessenes Optimum.
Ein Kandidat wird über die gewählten Trainingsszenarien ausgewertet; einzelne
Szenario-Replays zählen nicht als weitere Kandidaten. Die PB8-Proxy-/CPU-
Validierungspipeline wird nicht verwendet. **Independent training backtests
(total)** ist ein separates Vergleichsbudget einschließlich Baseline; Holdout-
und Full-Time-Range-Berichte verbrauchen es nicht. Die Vorlage nutzt den
installierten nativen GPU-Metrikkatalog statt PB8-Exact-only-Regeln.

Loops verlangen feste Modell-, Runden-, Versuchs-, Zeit-, Validierungs- und bei
Vast Mietbudgets. Definitionen, Verlauf und Freigaben bleiben nach Version getrennt;
CPU-/GPU-Kapazität und Mietgrenzen werden gemeinsam geprüft. Native PB9-Backtests
liefern unabhängige Vergleichswerte. Fehlende Metriken sind nicht verfügbar, niemals
Null oder erfundene PB8-ADG-/Gain-Ersatzwerte. Pause, Stop und API-Neustart erhalten
eigene Jobs und stellen deren Überwachung aus dem gespeicherten Zustand wieder her.
PB9-GPU-Zähler messen native Auswertungen, keine PB8-Proxy-Auswertungen.
Öffne das Ergebnis im **Pareto Explorer**, wähle einen Kandidaten und klicke auf **Pin Explorer Baseline**. Wähle einen zweiten Kandidaten aus demselben Ergebnis und öffne **Strategy Explorer → Compare**. Beide Replays verwenden PB9.

Geprüft wird offline mit temporären Daten und
Browser-Fixtures; ein kostenpflichtiger KI-/GPU-Loop gehört nicht zu dieser Prüfung.

Die native Performance History aktualisiert sich automatisch und bleibt nach dem Aufräumen der Cloud-Jobs lesbar. Konto, Marktplatz, Kalibrierung und Mietautomatik verwenden die gemeinsamen Vast-Komponenten.

Der PB9-Cloud-Worker startet über die offizielle native CLI und verwendet bereits
vorbereitete Konfigurationen wieder. Der Suchmodus wird nicht automatisch geändert:
Max kann die CPU-Vorbereitung beschleunigen, verändert aber den Suchablauf.
PBGui behält Max bei und ersetzt den Modus nicht durch eine feste konservative
Kalibrierung. Bei automatischer CPU-Zuteilung werden für Max mindestens zwölf
angebotene CPU-Kerne verlangt, damit acht native Vorbereitungs-Worker neben
den reservierten CPU-Kernen laufen können; PB9 prüft die tatsächlich nutzbare Quote. Preis-, Budget- und Zeitgrenzen
gelten weiterhin. Ausdrücklich gewählte CPU-Zahlen bleiben unverändert.
PB8-GPU-Vorbewertungen sind nicht direkt mit vollständigen PB9-GPU-Auswertungen
vergleichbar.

Der aktuelle Worker verwendet den offiziellen v9-Stand `ce9c2e4` einschließlich des gemergten PR #2363, ohne zusätzlichen Passivbot-Vorbereitungspatch. Sauberer Quellstand, neu gebautes Rust-Modul, beide synthetischen Strategien und native CLI-/Kalibrierungsprotokolle sind offline geprüft. Für diesen Stand wurde kein neuer physischer GPU-Benchmark durchgeführt.

Der frühere Worker `9004fcd7` enthielt die Altersauflösung numerischer Hyperliquid-Markt-IDs. Seine Offline-Alterstests und nativen CLI-/Cohort-Prüfungen waren bestanden. Ein synthetischer RTX-3060-Test mit vier
Szenarien erreichte etwa 6,3 vollständige Kandidaten/s in einer aufgewärmten
nativen Max-Gruppe (Population 128, ausdrücklich gesetzte Suchgruppe 512, acht
native Vorbereitungsprozesse). Der konservative Vergleich mit wenig CPU lag bei
etwa 1,44/s. Die Ausführungseinstellungen unterscheiden sich; dies ist weder ein
isolierter GPU-Vergleich noch eine Geschwindigkeitsgarantie für deine Strategie.
Die Suchgruppe 512 ist eine ausdrückliche Testeinstellung. PBGui ersetzt deine
native Suchgruppengröße nicht stillschweigend. CPU-Vorbereitung und Image-Download
bleiben vom Durchsatz der GPU-Auswertung getrennt.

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

Der Link **Update PB9** in der Laufzeitwarnung öffnet **VPS Manager → Master (lokal)** mit der bestehenden Update-PB9-Aktion. Er öffnet weder Run noch führt er automatisch ein Update aus.

Auch ein normaler KI-Vorschlag für Vast verwendet die PB9-Config, den nativen Worker und die PB9-Cloud-Queue. Die Freigabe nennt PB9 ausdrücklich. Nach der Freigabe dient die zurückgegebene Cloud-Job-ID zum Anzeigen von Status und Log; die lokale Optimizer-Queue ist davon getrennt. KI-Aktionen in PB9 Optimize dürfen keine PB8-Optimizer-Config erstellen oder zu PB8 wechseln.

PB9-KI-Vorschläge unterstützen dieselben Training-/Holdout-Fenster wie PB8. Die Freigabe zeigt die native Validierung und die Fensteranzahl. Holdout-Zeiten bleiben vom Training ausgeschlossen und werden für spätere Kandidatenprüfungen gespeichert. Speichern und Freigabe eines kostenpflichtigen Vast-Laufs sind getrennte Schritte.

Der Vast-Fortschritt zählt abgeschlossene PB9-Kandidaten. Diese Zähler steuern auch Zwischenresultate und Stagnationsprüfungen. Eine nachgelagerte CPU-Validierung ist für diese GPU-Ergebnisse nicht erforderlich; die entsprechende PB8-Warteschlangenkarte wird ausgeblendet. Die Stagnation wird anhand geprüfter zulässiger Pareto-Snapshots ausgewertet und fordert nach der eingestellten Geduld ohne ausreichende Verbesserung einen geordneten Stop mit Ergebnissammlung an. Fehlende oder ungültige Snapshots setzen das automatische Stoppen aus. Abgeschlossene verworfene oder liquidierte native Ergebnisse zählen auch dann als abgeschlossene Kandidaten, wenn PB9 ihre Zielfunktionswerte weglässt. Nur zulässige, nicht liquidierte Ergebnisse bestimmen die Pareto-Qualität. Fehlende Zielfunktionswerte bei einem zulässigen Ergebnis bleiben ein Fehler; ein fehlender Snapshot belegt keine Stagnation.

Für einen einzeln freigegebenen, noch nicht gestarteten Optimizer hält **Replace GPU** Eingabe und Stop-Einstellungen fest, prüft die Löschung der alten Miete und startet genau einen Ersatz automatisch. Jede Ersatzmiete hat dieselben geprüften Budget- und Zeitgrenzen je Miete; Kosten der vorherigen Miete bleiben bestehen. Pause, End oder geänderte Anforderungen verhindern den neuen Start. Bereits gestartete Arbeit bleibt erhalten und muss ausdrücklich neu eingereiht werden.

Während der ersten Max-Startgruppe zeigt das Log-Dashboard **Preparing initial candidates** und die Zahl ausstehender Kandidaten. Abgeschlossene Kandidaten erhöhen weiterhin den Fortschrittszähler. Die Stagnationsprüfung wartet jedoch auf den Abschluss der gesamten Startgruppe. Danach setzt sie einen neuen Ausgangswert und verwendet deine eingestellten Mindest- und Geduldswerte; die Initialisierung verbraucht keine Geduld. Worker ohne native Phasen-Telemetrie behalten ihr bisheriges Stop-Verhalten. Mietdauer und Budgetgrenzen bleiben immer aktiv.

Die gemeinsame exakte Hypervolumen-Prüfung unterstützt derzeit ein bis drei
Optimierungsziele. Bei mehr Zielen liefert sie keine automatische
Stagnationsentscheidung.

### Fehlende Historie nach einer Neuinstallation vorbereiten

Readiness prüft zusätzlich **BTC reference** auf jeder ausgewählten Börse für den Cloud-Export, einschließlich Warmup. BTC wird nicht in die Trading-Auswahl aufgenommen. **Use Market Data** öffnet den vorhandenen Builder in einem separaten Tab mit den benötigten Coins, Börsen und Daten; der Optimizer-Entwurf bleibt offen. Wähle die Börsen in der Anforderungskarte und prüfe/starte ihre Historienaufträge. Das Öffnen startet weder Download noch GPU-Miete. Market Data schreibt in seinen konfigurierten PBGui-Datenspeicher; eigene externe Editor-Quellen müssen separat versorgt werden. Offline auszuschalten lädt beim Vast-Export keine fehlenden Kerzen nach.

Warte, bis PB9 installiert ist und Coin Data die Märkte geladen hat. Marktmetadaten und Kerzenhistorie sind getrennte Voraussetzungen. Resolverfehler unterscheiden fehlende Metadaten, eine nicht verfügbare Runtime und native Resolverfehler; Stufen-/Kategorieangaben im Log geben keine Config-Inhalte preis.

## Loop-Berichte und Backtest-Vergleich

Lokale Vergleichsbacktests im AI Loop verwenden das CPU-Limit der jeweiligen Backtest-Queue. Bei einem Limit von 8 und 3 bereits belegten gemeinsamen Plätzen können bis zu 5 weitere Backtests starten. Die Parallelität des Optimierers begrenzt diese Backtests nicht. Der Autostart der Queue gilt für reguläre Aufträge. Ein aktiver Loop startet seine Vergleiche selbst. **Wait** umfasst Vorbereitung und Wartezeit auf einen freien Platz. **Run** misst die Zeit ab Prozessstart einschliesslich Initialisierung und Laden der Daten.

Im **Open**-Fenster eines Loops ist **Changes** auch für den gesamten Loop
verfügbar. Runde auswählen und die Optimizer-Variante mit der vorherigen Runde
oder der Ausgangskonfiguration vergleichen. Die Tabelle umfasst Bounds, Limits
und Scoring; die Auswahl bleibt beim Neuladen erhalten.

**Backtests** zeigt die unabhängigen Trainingsvergleiche. **User evaluation**
enthält die automatisch gestarteten Holdout- und Full-Time-Range-Berichte,
ihre Resultate und den Vergleich ausgewählter Berichte. **Compare selected Holdouts**
und **Compare selected Full Time Ranges** vergleichen nur markierte abgeschlossene
Berichte des jeweiligen Typs in der aktuellen Lauf- oder Rundenansicht. Die Knöpfe
zeigen die Anzahl und benötigen mindestens zwei Berichte. **Compare selected**
erlaubt auch gemischte Berichtstypen. In der Sidebar bleiben **Compare all Holdouts**
und **Compare all Full Time Ranges** für den gesamten Lauf erhalten. Die Auswahl
bleibt bei automatischen Updates, Neuladen und Rückkehr aus Backtest Compare erhalten.
Der Vergleich lädt nur die angeforderten Auswertungen und öffnet deren Kurven direkt;
andere Backtest-Ergebnisse werden nicht geladen. Beim Überfahren erscheint nur
der vollständige Name und Wert der nächstgelegenen Kurve. Einzelne
Jobs erscheinen auch beim Aufklappen einer Runde in der Haupttabelle.
**Open as backtest** öffnet den gewählten Kandidaten mit seinem exakten Zeitraum
als ungespeicherten Backtest-Entwurf. Dort prüfen und starten; die Aktion selbst
startet keinen Backtest und mietet keine GPU.

Für einen normalen Optimizer genau eine abgeschlossene Zeile unter **User evaluation**
markieren und **Optimize until stagnation** wählen. Der normale Optimize-Editor öffnet
sich direkt mit diesem Kandidaten als **Starting Seeds = self** sowie Bounds, Scoring,
Limits und GPU-Einstellungen seines ursprünglichen Optimizers. Die Trainings-Suite
und der geschützte Holdout-Plan bleiben erhalten; der gewählte Berichtszeitraum
ersetzt niemals das Training. Stagnation ist mit den PB9-Standardwerten aktiv
(32768 Minimum und Geduld, 0,2 % Verbesserung). Statt des kurzen Loop-Rundenlimits
gilt eine Sicherheitsobergrenze von 20000000 Kandidaten. Entwurf prüfen und
**Save & Queue** wählen. Es folgen keine weiteren KI-Runden. Zeit- und Mietbudgetlimits
gelten weiterhin.

PB9 zeigt natives CAGR als Prozentwert und den höchsten Drawdown.
Auch das Ausführungsziel bleibt erhalten: Ein Vast-Loop öffnet einen Vast.ai-Optimizer
mit aktivierter Stagnationserkennung. Der benutzergebundene Entwurf behält GUI-Metadaten
und Coin-Overrides bis zur nativen Optimize-Prüfung; er durchläuft keine Backtest-Prüfung.
Beim Einreihen einer gespeicherten Vast-Config erscheint der bestätigte Auftrag
sofort, auch während der Datenvorbereitung; die Anzeige wartet nicht auf die nächste Cloud-Abfrage.
**Backtests** und **User evaluation** zeigen außerdem den sortierbaren **Gain** als Faktor:
End-Equity in USD geteilt durch das konfigurierte Startkapital
(1,3 × bedeutet 30 % Zuwachs). Die Berechnung nutzt dieselbe native
Equity-Datei wie Backtest Results, keine Rückrechnung aus CAGR.
Ohne Equity-Daten oder positives Startkapital bleibt Gain leer.
Bei mehreren Berichten wird der arithmetische Mittelwert der Faktoren angezeigt.
Der Trainings-Gain wird automatisch in kleinen Paketen aus vorhandenen nativen
Backtest-Ergebnissen geladen. Er dient ausschließlich der Anzeige und verändert
weder KI-Trainingsmetriken noch Kandidatenauswahl oder Optimierungsziele.
Beim Öffnen der Tabelle wird kein Backtest erneut ausgeführt.
Nicht verfügbare Metriken bleiben leer; CAGR wird nicht als ADG oder Gain
interpretiert. Auch bereits abgeschlossene Loops ohne zuvor offene Berichte
werden erkannt. Ältere fertige PB9-Zusammenfassungen werden aus vorhandenen
Ergebnissen erneut eingelesen, ohne Backtests zu wiederholen. Bei abgeschlossenen
PB9-Berichten erfolgt dies in begrenzten Sammelschritten mit jeweils einem
Speichervorgang. Nach drei
fehlgeschlagenen Leseversuchen endet die Wiederholung. Holdout und Full Time
Range bleiben von KI-Trainingsentscheidungen ausgeschlossen.

Unter **Backtests** sortieren die Spalten nach ursprünglichen Messwerten und
Zeitstempeln, unabhängig von Rundung, Dezimaltrennzeichen und Datumsformat.
Fehlende Werte bleiben in beiden Richtungen am Ende; Neuladen erhält die Sortierung.
Zahlen in dieser Tabelle verwenden die Browsereinstellung für Tausender- und Dezimaltrennzeichen.


### Zuordnung lokaler Prozesse

Neue Linux-Jobs bleiben nach Änderungen der Systemzeit korrekt zugeordnet. Verhindern ältere Records mit ausschließlich Zeitstempel oder nicht lesbare Prozessdaten eine sichere Prüfung, zeigt PBGui den Job weiterhin an und reserviert seine Kapazität. Stoppen, Neustarten und Löschen können dann wegen ungeklärter Prozesszuordnung mit HTTP 409 gesperrt sein. Ownership-Dateien nicht zur Umgehung löschen; den genauen Queue-Dateinamen behalten und die Prozessdiagnose prüfen. Bereits laufende alte Jobs erhalten keinen nachträglich erfundenen Kernel-Nachweis.

## Automatischer Ersatz bei hängendem Image-Download

Unter **AI Loops Config → Edit Selected → Run limits** kannst du **Automatically replace stalled image downloads** aktivieren und **Maximum automatic startup replacements** wählen (1–5, Vorgabe 5). Bestehende Loops behalten die Option aus, bis sie ausdrücklich aktiviert wird. Die Richtlinie steht in der gespeicherten Definition und ihrer Freigabevorschau.

Nach fünf Minuten nachgewiesenem Stillstand verwendet PBGui den bestehenden Ablauf **Replace GPU and continue loop**: verfügbare Ergebnisse einsammeln, die eigene Miete beenden, das Löschen beim Anbieter bestätigen, die Maschine für diese Ersatzkette ausschließen und einen passenden Nachfolger vorbereiten/mieten. Bytes und abgeschlossene Docker-Layer zählen als Fortschritt; wechselnde Retry-Countdowns nicht. Fehlende/veraltete Nachweise und lange Beobachtungslücken erlauben keinen Ersatz. Überwacht wird nur der Image-Download, nicht die Geschwindigkeit oder GPU-Auslastung eines laufenden Optimizers.

Der Mietbereich und die interne KI zeigen den beobachteten Status und verbrauchte/maximale automatische Wechsel. Der Zähler überlebt API-Neustarts und Pause/Resume. Mietbudgets, Gesamtkostenobergrenze, Deadline und Optimizer-Versuchslimit bleiben unverändert; deshalb sind eventuell weniger als fünf Wechsel möglich. Maschinen werden nicht automatisch global gesperrt. Nach Verbrauch der Freigabe beendet PBGui die hängende Miete und pausiert nach bestätigtem Löschen. **Resume Selected** erlaubt einen ausdrücklichen manuellen Versuch innerhalb der verbleibenden Grenzen und setzt den automatischen Zähler nicht zurück.

## Scoring-Vergleichsstudien (PB9)

Für einen neuen PB9-Loop wählst du nach Local GPU oder Vast.ai **AI Loops Config → New Config / Edit Selected → Run limits → Research mode → Scoring comparison (PB9)**. Bestehende Läufe behalten Adaptive search; das Ändern einer Definition stellt keinen aktiven Lauf um. Die Option erscheint nach dem API-Neustart mit dem neuen Code. Einen aktuellen Lauf kannst du vorher beenden lassen.

Der Versuchsplan aktualisiert sich automatisch anhand der gewählten Ausgangs-Config und des installierten nativen Metrikkatalogs. Jede geeignete Metrik wird berücksichtigt; Ausschlüsse werden begründet, etwa ausdrücklich ausgeschaltetes HSL, inaktive Richtungen und Completion als Gültigkeitsbedingung. Das ursprüngliche Scoring ist die Basis. Die breiten Tests verwenden einen gemeinsamen CAGR-/Ulcer-Anker für das schlechteste Trainingsfenster und je eine zusätzliche Metrik; die Richtungen kommen aus dem nativen Katalog. Danach schlägt die KI die freigegebene Zahl neuer Zweier-/Dreierkombinationen vor. Schließlich fixiert der Controller die gemessenen Finalisten und wiederholt deren Einstellungen mit unabhängig erzeugten Zufallsstarts. **Total runs per finalist** enthält bereits den ersten Versuch. Geplante Bestätigungen sind keine GPU-Ersatzversuche oder allgemeine Wiederholungserlaubnis.

Bounds, Filter, Strategie, Fenster, Overrides und Arbeit pro Optimizer-Lauf bleiben während der Studie fest. Kürzere Vorläufe, Seed-Auswahl und Wiederverwendung von Populationen sind nicht erlaubt. Die gemeinsamen CPU-Prioritäten bleiben fest: CAGR im schlechtesten Fenster, maximaler Drawdown, zeitgewichtete Fill-Lücke, Ulcer und Erholungszeit. Pro Versuch werden bis zu vier unterschiedliche nominierte Kandidaten unabhängig auf der CPU geprüft; die tatsächliche Abdeckung bleibt sichtbar. Vor Speichern/Einreihen müssen Runden-/Versuchslimit und CPU-Prüfbudget den vollständigen Plan einschließlich Basisprüfung abdecken. Mietgeld, Laufzeit und Versuchslimit steigen niemals stillschweigend. Technische Wiederherstellung kann diese Grenzen dennoch verbrauchen; der Plan bleibt dann ausdrücklich unvollständig. Fehlende/ungeeignete Ergebnisse zählen nicht als Null oder erfolgreiche Bestätigung. Weniger geeignete Finalisten werden offen ausgewiesen.

Unter **AI Loops Queue / Results → Open → Experiments** siehst du geplante, aktive, ausgewertete und zu wiederholende technische Versuche, ihre Scoring-Kombinationen, Ausschlüsse und gemeinsame CPU-Messwerte/Verteilungen. Statusänderungen erscheinen automatisch; Browser-Neuladen stellt Tab und gewählten Lauf wieder her. Holdout und Full Time Range bleiben reine Nutzerberichte und beeinflussen Auswahl und Bewertung der Studie nicht. Wenige wiederholte Versuche mit festem Budget beweisen keine spätere Leistung bei langer Optimierung.

Nach der Studie erstellst du aus empfohlenen Optimizer-Einstellungen eine neu geprüfte Definition mit **Adaptive search**, um Bounds/Limits zu untersuchen. Allgemeines Continue/Re-baseline wechselt eine fertige Studie nicht in ein anderes Versuchsprogramm. Die Studie nutzt vorhandene Queue, Runner, Pause/Resume, GPU-Ersatz und Mietschutzmechanismen; es gibt keinen zusätzlichen Supervisor.


### Weitere Bestätigungsläufe

Öffne bei einer abgeschlossenen Studie **PB9 → Optimize → AI Loops Results → Open → Experiments**. Unter **Further confirmation runs** wählst du Scoring-Zeilen per Klick oder Ziehen aus und trägst **Total runs per setting**, **New loop hours** sowie für Vast ein **New total rental budget USD** ein. Bereits verifizierte abgeschlossene Versuche zählen zum Gesamtziel, auch vollständige Versuche ohne zulässigen Kandidaten. Sortino mit einem vorhandenen Versuch braucht beispielsweise zwei weitere für insgesamt drei; eine ausgewählte Recovery-Kontrolle mit drei vorhandenen Versuchen braucht keinen neuen GPU-Lauf. Optionale Grenzen für Versuche und CPU-Prüfungen erlauben eine ausdrücklich geprüfte Fehlerreserve.

**Review & queue confirmations** prüft die ursprüngliche Runtime und Trainingsdaten. Die Vorschau zeigt angerechnete Versuche, zusätzliche Runden, eine neue Ausgangsprüfung plus bis zu vier CPU-Kandidaten pro neuem Versuch und das eigene zusätzliche Mietbudget. Die Freigabe erzeugt einen verknüpften wartenden Lauf. Erst **AI Loops Queue → Start Selected** erlaubt die Ausführung. Quell-Config, Bounds/Limits, Overrides, Fenster, Arbeitsbudget, Zielregeln, gemeinsame CPU-Kriterien und Anweisungen bleiben gleich. Die Katalogabdeckung wird nicht wiederholt, die alte Studie nicht verändert. Geänderte Runtime oder Daten erfordern eine neue Studie statt der Vermischung unvergleichbarer Messungen. Historische Jobs bleiben Vergleichsreferenzen und werden weder gestartet noch vom neuen Lauf beendet.

Die interne KI liest `get_pb9_ai_loop_runs` → `scoring_study.confirmation_options`, prüft mit `get_pb9_ai_loop_confirmation_preview` und erstellt den Vorschlag mit `propose_pb9_ai_loop_confirmation`. Verwendet werden Operation-IDs der Optimizer-Einstellungen, keine IDs von CPU-Prüfungen oder Full-Range-Ergebnissen. Der Vorschlag reiht nur ein; der Start braucht eine eigene Freigabe über das bestehende Laufwerkzeug. Die ursprünglichen Handelsziele müssen dafür nicht erneut formuliert oder ersetzt werden. Für Vast ist ein neues Gesamtmietbudget nötig; alte Freigaben werden nicht übernommen.

Die gemeinsame Trainingsauswertung zeigt erfolgreiche und abgeschlossene Versuche getrennt. Mittelwerte und Spannen beziehen sich nur auf zulässige Versuchssieger. Zwei Wiederholungen ohne zulässigen Kandidaten sind keine Nullmessungen und bestätigen keinen einzelnen starken Treffer. Holdout/Full Range bleiben Nutzerberichte; eine manuelle Auswahl zur weiteren Prüfung macht ihre Werte nicht zur autonomen Rangfolge. Auswahl, Eingaben und Experiments-Tab bleiben bei automatischen Aktualisierungen und Browser-Neuladen erhalten.
