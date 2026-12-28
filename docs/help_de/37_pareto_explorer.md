# Pareto Explorer (PBv7 / PBv8 / PBv9)

Chartansicht, Achsen, Gewichte und die ausgewählte Config bleiben beim Browser-Reload erhalten.

Benutzerdefinierte Z-Achsen-Metriken bleiben in 2D-Ansichten erhalten und werden beim Wechsel zurück zu 3D wieder verwendet.

Der Pareto Explorer hilft dir, PBv7-, PBv8- und PBv9-Optimierungsergebnisse zu analysieren, Trade-offs zu vergleichen, Configs zu selektieren und Folge-Optimize-Presets zu erstellen. Er ist fuer Multi-Objective-Ergebnisse gedacht, bei denen keine einzelne Metrik die ganze Antwort liefert.

## Wo du ihn öffnest

- PBGui: **PBv7/PBv8/PBv9 -> Optimize -> Results** oder ueber den passenden Navigationseintrag **Pareto Explorer**.

Bei PBv9-Ergebnissen verwenden Backtest-, Validierungs- und Preset-Uebergaben den Ergebnisleser der installierten PB9-Version; reine Ergebnisfelder werden nicht als Config-Parameter weitergegeben. Gemeinsame `global`- und `portfolio`-Parameter erscheinen als punktierte Pfade wie `global.risk.max_positions`. PB9-Presets verwenden native PB9-Metriken (zum Beispiel CAGR, Sortino und maximale Drawdown-Anteile) und lassen die Limits des Laufs unveraendert. Derselbe native Kandidat steht im **Strategy Explorer** zur Verfügung.
- Öffne ein Ergebnis mit **Pareto Explorer** aus der Optimize-Ergebnisliste oder der Ergebnis-Sidebar.
- Die Seite kann im schnellen Pareto-only-Modus starten und spaeter ueber die Sidebar den kompletten `all_results.bin`-Stream scannen.

## Grundidee

PB9-Charts verwenden die nativen Metriknamen und Einheiten samt gespeichertem
Mittel-, Minimum- oder Maximumwert. Komprimierte Gesamtergebnisse nutzen den
gemeinsamen PB8-Leser für inkrementelle Daten. Quick Views werden
angeboten, wenn ihre Metriken im geladenen Ergebnis vorhanden sind.
**Use CAGR EW** schaltet zwischen den beiden CAGR-Varianten um, wenn beide
vorliegen. Risikometriken bleiben zusammen mit gewichteter CAGR verfügbar.
Der BTC-Schalter gilt für PB7/PB8.

**Risk Metrics** zeigt bei PB9 die berichteten Metrikwerte. Fehlende Risiko- und
Aktivitätsdaten bleiben als nicht verfügbar erkennbar. Die Aktivitätsanzeige
nutzt vorhandenen Bruttoumsatz pro Tag und zeitgewichtete Haltedauer in Stunden.
Robustheit zwischen Szenarien fließt erst bei mehreren Szenarien ins Ranking ein.

Bedeutung, Einheiten und Empfehlungen für Ziele/Limits aller 27 nativen Metriken
stehen im Guide-Thema **PBv9 Optimize** unter **Metrikreferenz**.

Jeder Score, jedes Chart und jeder Pareto-Stern ist relativ zur aktuell geladenen und sichtbaren Config-Menge.

- Fast Mode vergleicht hauptsächlich die Passivbot-Pareto-JSON-Kandidaten.
- Full Mode scannt alle `all_results.bin`-Records und vergleicht danach das Kandidaten-Subset, das durch **Max Configs** und **Candidate Selection** behalten wird.
- Display Range ändert den sichtbaren Slice, deshalb können sich Rankings und sichtbare Pareto-Sterne ändern.
- Nutze Rang und Score als Shortlisting-Signale, nicht als endgültige Live-Trading-Entscheidung.

## Overview

Overview ist das Entscheidungs-Dashboard. Nutze es zuerst nach dem Laden eines Ergebnisses.

- **Top Champions** zeigt bis zu fünf unterschiedliche Kandidaten der sichtbaren Pareto-Front. Bei PB9 ist **Perf** die erste konfigurierte Scoring-Metrik. Für **Score** wird sie entsprechend der Zielrichtung normalisiert und bei mehreren Szenarien mit **Rob** multipliziert. **Rob** mittelt die Konsistenz der Metriken anhand der Streuung ihrer gespeicherten Szenariowerte. Ähnliche Kandidaten teilen sich eine Karte. Deshalb kann es deutlich weniger Karten als Pareto-Ergebnisse geben.
- **Insights** hebt offensichtliche Signale hervor, z. B. Parameter an Bounds oder Stil-Diversität.
- **Pareto Front Preview** zeigt die Form der aktuellen Trade-off-Frontier.
- **Robustness vs Performance** zeigt, ob Return durch Konsistenz gestützt wird.
- Bei nur einem Szenario kann Robustness auf `1.00` saettigen; PBGui kennzeichnet das als fehlende Multi-Szenario-Evidenz statt als bewiesene Konsistenz.
- Die Details der ausgewählten Config erscheinen unter den Charts, sobald eine Config selektiert ist.

Empfohlener Ablauf:

1. Top Champions scannen.
2. Einen Champion oder Chart-Punkt anklicken.
3. Metrics, Trading Style, Robustness, Scenario Metrics und Full Configuration prüfen.
4. **Run Backtest** nutzen, bevor du einem Kandidaten vertraust.
5. **Create Optimize Preset from this Config** erst nutzen, wenn die Config wirklich nach Refinement aussieht. PBGui erhaelt dabei die PB7-/PB8-Generation des Ergebnisses.

Im PB8-Full-Mode rekonstruiert PBGui inkrementell komprimierte `all_results.bin`-Eintraege vor der Analyse. Der erste Scan baut neben der Ergebnisdatei einen quellvalidierten Checkpoint-Cache. Spaetere Loads verwenden diesen Cache auch nach einem API-Restart weiter, solange Dateigroesse und Aenderungszeit der Quelle unveraendert sind. Verschachtelte PB8-Bot-Parameter und Bounds erscheinen als punktierte Pfade und werden fuer Presets und Backtest-Handoffs wieder in kanonische verschachtelte Config-Objekte umgewandelt.

## Explorer

Explorer ist für interaktive Trade-off-Analyse gedacht.

- **Visualization** wechselt zwischen 2D Scatter, 3D Scatter, 3D Projections und Radar Charts.
- **Quick Views** wählen sinnvolle Metrik-Kombinationen für typische Entscheidungen.
- **Custom** erlaubt eigene X-, Y- und optional Z-Metriken.
- **Color by** ergänzt eine weitere Metrik-Dimension über Punktfarbe.
- **Show all configs** vergleicht den Kandidaten gegen die komplette sichtbare Punktwolke statt nur gegen Pareto-Punkte.
- **Performance Priority**, **Risk Aversion** und **Robustness Importance** steuern den Best-Match-Helfer.

Nutze Explorer für Fragen wie:

- Liegt diese Config wirklich auf einer guten Frontier oder ist sie nur in einer Metrik stark?
- Welche nahe Alternative verliert kaum Profit, reduziert aber deutlich Risiko?
- Ist ein Radar-Kandidat ausgewogen oder kaschiert eine extreme Stärke mehrere Schwächen?

## Deep Intelligence Parameters

Parameters Intelligence erklärt, wie sich die Optimize-Suche um Parameterwerte verhalten hat.

- **Parameter Influence Heatmap** zeigt Korrelationen zwischen variablen Parametern und Performance-Metriken.
- **Parameters Near Bounds** zeigt Parameter nahe an ihren Optimize-Bounds.
- **Top N Parameters** steuert, wie viele Parameter angezeigt werden.

Nutze diesen Tab vor einem Folge-Preset. Parameter nahe an Bounds sind gute Refinement-Kandidaten, weil der Optimizer eventuell weiter in diese Richtung suchen wollte.

## Deep Intelligence Scenarios

Scenario Analysis vergleicht die sichtbare Config-Menge über geladene Backtest-Szenarien.

- Der Metric-Selector bestimmt den Wert für Boxplots und Statistik-Karten.
- Chart und Statistik-Karten sind aggregierte Ansichten über die sichtbare Config-Menge.
- Dieser Tab beschreibt keine einzelne selektierte Config, sondern das Verhalten der sichtbaren Population über Szenarien.

Nutze ihn, um keine Config zu wählen, die nur in einem engen Szenario gut aussieht.

## Deep Intelligence Evolution

Optimization Evolution zeigt, ob der Optimize-Lauf im Zeitverlauf noch sinnvoll bessere Configs gefunden hat. Dafür ist Full Mode nötig, weil die schnellen Pareto-JSON-Dateien den ursprünglichen `all_results.bin`-Config-Index nicht erhalten.

- **Metric** wählt den Timeline-Wert.
- **Show all configs** wechselt zwischen Pareto-only-Punkten und allen sichtbaren Configs.
- **Hide liquidation outliers** verhindert, dass Extremwerte die Chart-Skala zerstören.
- **Meaningful Improvement (%)** ignoriert winzige Best-so-far-Änderungen, damit Rauschen nicht wie Fortschritt wirkt.
- Die blaue **Best So Far**-Linie zeigt den besten Wert, der bis zum jeweiligen Punkt gefunden wurde.
- Ein Klick auf einen Punkt selektiert diese Config im Full Mode zur Prüfung unter dem Chart.

Im Fast Mode zeigt dieser Tab nur einen Hinweis statt eines Charts. Nutze den Sidebar-Button **Scan all_results**, wenn du die ausgewaehlte Full-Stream-Timeline brauchst.

Nutze die Zusammenfassung, um einzuschätzen, ob ein weiterer Lauf wahrscheinlich hilft:

- **Last meaningful improvement** nahe am Ende spricht dafür, dass die Suche noch produktiv sein kann.
- **Final 20% improvement** nahe null spricht dafür, dass der Lauf bereits abgeflacht ist.
- **Suggested minimum iterations** liefert ein praktisches Ziel für den nächsten Lauf, basierend darauf, wo die letzte sinnvolle Verbesserung lag.

## Deep Intelligence Correlations

Multi-Metric Correlation vergleicht mehrere Configs über normalisierte Risiko-/Profil-Dimensionen.

- **Selection Strategy** bestimmt die Auswahl: Top Performers, Diverse Styles oder Risk Spectrum.
- **Configs** steuert, wie viele Radar-Traces angezeigt werden.
- Weighted- und BTC-Toggles wählen bevorzugte Metrik-Varianten, wenn sie verfügbar sind.

Nutze es, um Kandidatenprofile schnell zu vergleichen. Ein ausgewogenes Radar ist meist leichter zu validieren als eine Config, die eine Achse gewinnt und mehrere andere verliert.

## Settings and Loading

Settings steuert, welche Daten geladen werden.

- **Result Path** ist das Optimize-Ergebnisverzeichnis oder Pareto-Verzeichnis.
- **Max Configs** limitiert die fuer interaktive Analyse behaltenen Kandidaten; es limitiert nicht die Anzahl gescannter Source-Records.
- **Candidate Selection** bestimmt den behaltenen Mix. Metrik-Kriterien behalten Top-Configs, waehrend **coverage (optimize timeline)** den Run gleichmaessig sampelt und damit einen breiteren Search-History-Bereich sichtbar macht.
- **Persist defaults** speichert die aktuellen Lade-Voreinstellungen.
- Nutze den Sidebar-Button **Scan all_results** fuer Full Mode. Die Candidate-Set-Karte zeigt sichtbare, ausgewaehlte und gescannte Counts getrennt.
- Nutze **Show Passivbot Paretos**, um zurück in den schnellen Pareto-only-Modus zu wechseln.

Der erste Scan eines grossen Results kann dauern. Ein erfolgreicher Scan erzeugt einen persistenten Cache, sodass der naechste Load auch nach einem API-Restart deutlich schneller ist. Wenn sich `all_results.bin` aendert, wird der Cache automatisch neu gebaut. Wenn die interaktive UI danach traege wirkt, reduziere Max Configs oder arbeite im Pareto-only-Modus, bis klar ist, welcher Bereich des Ergebnisses eine tiefere Analyse lohnt.

Ein Wechsel des Result Path leert sofort vorherige Details, Auswahl und fixierte Baseline. Spaete Background-Load-, Chart-, Detail-, Playground-, Preset-, Command-Center- oder Deep-Intelligence-Antworten des vorherigen Results werden ignoriert.

## Optimize Preset Refinement

Das Preset-Panel erstellt eine Optimize-Config fuer die PBv7- oder PBv8-Generation des ausgewaehlten Results und verwendet deren Save- und Queue-APIs.

- Wähle zuerst **Optimization goal**. Die Standardoption Balanced behält das Run-Scoring bei.
- Den generierten **Preset name** kannst du meistens unverändert lassen.
- Lasse **Only adjust parameters near optimize bounds** für normale Refinement-Runs aktiviert.
- Nutze **Bounds window (%)**, um Search-Bounds um selektierte Werte zu verengen.
- PB8-Refinement-Presets verwenden den ausgewaehlten Kandidaten automatisch als `Starting Seeds = self`. Der bekannte Kandidat wird damit innerhalb der verengten Bounds per `--start` an PB8 uebergeben und muss nicht von einer frischen stochastischen Population erneut gefunden werden.
- Nutze **Risk adjustment**, um risikorelevante Bounds und Limits enger oder lockerer zu setzen.
- **Create Optimize Preset** speichert die Config und öffnet Optimize.
- **Create & Queue** speichert und queued sie ohne Optimize zu öffnen.

Starte mit einem kleinen Bounds Window. Ein enges Window ist gut für Refinement, aber zu starkes Einengen kann bessere nahe Bereiche ausblenden.

## Best Practices

1. Starte in Overview, nicht in Deep Intelligence. Finde zuerst Kandidaten, die Analyse wert sind.
2. Scanne `all_results.bin`, bevor du finale Entscheidungen triffst, falls die Datei verfuegbar ist, und nutze **coverage**, wenn du Alternativen ausserhalb der Metrik-Leader sehen willst.
3. Nutze Display Range bewusst. Eine Config, die in den Top 500 stark ist, kann in den Top 5000 gewöhnlich wirken.
4. Bevorzuge ausgewogene Kandidaten mit akzeptablem Risiko gegenüber dem absoluten Profit-Maximum.
5. Validiere selektierte Configs immer im Backtest, bevor du sie als Live-Kandidaten betrachtest.
6. Nutze Deep Intelligence Parameters, bevor du ein Folge-Optimize-Preset erzeugst.
7. Bei Refinement-Presets zuerst near-bound Parameter anpassen und Bounds-Änderungen moderat halten.
8. Vergleiche mindestens zwei nahe Alternativen. Der beste Live-Kandidat ist oft nicht der höchste Ranking-Punkt.

## Verwandt

- PBv7/PBv8 Optimize: Folge-Optimize-Runs erstellen und queuen.
- PBv7/PBv8 Backtest: eine selektierte Config validieren, bevor du ihr vertraust.
- Strategy Explorer: eine einzelne Config nach dem Eingrenzen der Shortlist visuell pruefen. Bei PB8 und PB9 wird ein Kandidat mit **Pin Explorer Baseline** fixiert, ein anderer Kandidat desselben Results ausgewaehlt und beide anschliessend im Strategy Explorer ueber begrenzte native Replays verglichen. Die Baseline ist temporaer und seitenlokal; Result-Wechsel oder Reload loeschen sie. Referenzierte Sparse Overrides muessen verfuegbar sein, sonst blockiert PBGui den Handoff. Explorer-Felder innerhalb von 5% der aktiven Optimize-Bounds werden markiert; fehlen konfigurierte Bounds, dienen Runtime-Parameterbereiche als Fallback.



Wenn PB8 die GUI-Metadaten nicht ausgibt, werden erkannte Validierungszeiträume anhand von Kandidatenname und Config-Fingerabdruck gruppiert; zeitraumspezifische Felder sind ausgenommen. Unterschiedliche Konfigurationen bleiben getrennt. Auch bisherige Explorer-Validierungen werden erkannt und müssen nicht erneut laufen.

In Correlations wählt ein Klick auf einen Marker im Radardiagramm dessen Konfiguration aus. Die Config-Details erscheinen unter dem Diagramm, sowohl im Pareto-Modus als auch mit vollständiger Historie.

Queue Backtest und Queue Validation fügen die Kandidaten direkt hinzu; Diagramm, Filter und Auswahl bleiben erhalten. Erst Open Queue wechselt die Seite. Der Zähler umfasst wartende und laufende Jobs. Daneben steht, ob Autostart aktiv ist und Jobs automatisch starten kann. Hinzufügen sendet keinen Startbefehl. Zeiträume, Börsen, Startkapital und Overrides werden aus der Konfiguration übernommen; Änderungen sind bei Backtests möglich. Während frühere Aufträge im Hintergrund übertragen werden, kannst du weitere Kandidaten auswählen und hinzufügen. Jeder Klick übernimmt seine Konfiguration und Validierungsart; die Übertragung erfolgt nacheinander und der Status zeigt wartende Aufträge. Bereits bestätigte Jobs werden bei Wiederholungen in dieser Seitensitzung übersprungen. Lass die Seite bis zum Ende des Hinzufügens geöffnet. Solange noch Aufträge ausstehen, öffnet Open Queue einen weiteren Tab, damit das Hinzufügen weiterlaufen kann. Bei einem teilweise fehlgeschlagenen PB8-Aufruf setzt ein erneuter Klick mit denselben Vorgangs-IDs fort.

Jeder Holdout verwendet die im Fenster gespeicherten Börsen. Fehlt diese Angabe, übernimmt er die Börsen des Kandidaten. Zwei Fenster mit gleichem Zeitraum und unterschiedlichen Börsen ergeben getrennte Tests. Der Test über den gesamten Zeitraum behält seine eigene Börsenauswahl.

**Scan all_results** ist deaktiviert, solange `all_results.bin` fehlt. Bei Vast.ai-Laeufen steht die gesamte Historie nach Abschluss der Optimierung und Download der finalen Ergebnisse zur Verfuegung. Der Hinweis erscheint beim Ueberfahren des deaktivierten Buttons; die Pareto-Front bleibt waehrend des Laufs nutzbar.
