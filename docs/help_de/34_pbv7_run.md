# PBv7 Run

## AI Migration

Bei PB7 Run zeigt die Freigabe je Börse, für welche Coins die Zuordnung oder lokale Kerzen fehlen. Der Vergleich lässt diese Coins beim Original und bei allen Varianten auf sämtlichen gewählten Börsen weg. Würde eine aktive Seite dadurch ihre gesamte Coin-Auswahl verlieren, stoppt der Vergleich. Der ursprüngliche Run bleibt unverändert.

**Backtest exchanges** erlaubt mehrere Börsen. Ohne Auswahl verwendet Run die Kontobörse und Results das gewählte Ergebnis. Pro ausgewählter Börse laufen das Original und alle Varianten über die dort lokal verfügbare Historie. Zwei Börsen und zehn Varianten ergeben bis zu 22 Backtests mit einer Freigabe. Erst nach allen Vergleichen zählt die Variante. Der kleinste mittlere Abweichungswert gewinnt, jede Börse zählt gleich. Der Chat zeigt denselben Gewinner je Börse neben dem Original. Gespeicherte Configs übernehmen die Backtest-Einstellungen der zuerst gewählten Börse. Das Live-Konto bleibt unverändert.

Wähle in **Run** bei einem Bot **✨ AI**. Aus PB7 kannst du nach PB8 oder PB9 wechseln, aus PB8 nach PB9. PB7 verwendet zuerst den offiziellen PB8-Konverter. Prüfe die HSL-Änderungen im Vorschlag. PB7 Run löst unterstützte lokale Coin-Overrides auf. Bei dynamischen Filtern nutzt der Vergleich eine feste Auswahl mit lokalen Kursdaten auf allen gewählten Börsen. Bei Run werden Original und Varianten über denselben Zeitraum getestet, vom ersten bis zum letzten lokal verfügbaren Tag der aktiven Coins (1m). Bei Results dient standardmäßig der ausgewählte Backtest als Referenz. Der Chat zeigt End-Equity, Renditen, maximalen Drawdown und HSL-Auslösungen nebeneinander. Ein Strich bedeutet, dass der Wert fehlt. **Backtest + Create Run** legt die ähnlichste gespeicherte Variante für dasselbe Konto deaktiviert an. Bestehende Instanzen bleiben unverändert.

Wähle das Modell vorab in PBGui AI. Du kannst die Migrationseinstellungen sofort bearbeiten, während PBGui das Modell im Hintergrund prüft. Nach erfolgreicher Prüfung wird **Review in AI chat** aktiv. Ein Klick darauf öffnet einen neuen Chat. Eine Freigabe deckt einen PB8-Vergleichstest oder bis zu 20 PB9-Varianten je Börse und bis zu drei neue Configs ab. Claude Agent kann PB9-Varianten anhand der Zwischenergebnisse verfeinern. Andere Anbieter starten mit einer Variante. Bei Trailing-Grid-Quellen ist auch ohne Claude eine automatische Interpolation möglich. Unbrauchbare Equity oder zu wenige gemeinsame Tage auf einer Börse schließen die Variante aus. Andere gültige Varianten bleiben im Vergleich. Nach sieben Tagen ohne Fortschritt läuft die Studie ab. Neue Backtests verwenden die konfigurierten Gebühren oder die Börsenstandards. Nur beim Vergleich mit einem gespeicherten PB7-Ergebnis werden Gebühren aus dessen Trades abgeleitet. Für den automatischen Ablauf muss Autostart in allen beteiligten lokalen Queues aktiv sein. Der Chat zeigt die Equity ab 100 und den Namen der ähnlichsten Variante. Suche in Results der Zielversion nach `_AI_`.

Speichern antwortet nach dem lokalen Sichern und Veröffentlichen der Cluster-Operation. Die SSH-Aktivierung folgt nach der Antwort; Activation pending bestätigt noch keine Aktivierung auf dem Zielhost.

Antworten zu Backup-Aufbewahrungswerten erhalten während des Ladens eingegebene Werte. Wiederholte Konvertierungsklicks werden während einer Konvertierung ignoriert; laufende Delete- und Forced-Mode-Aktionen können keinen späteren Dialog schließen. Dynamic-Ignore-Vorschauen aktualisieren sich bei Tag-Änderungen.

Kann die Konfiguration einer bestehenden Instanz nicht geladen werden, zeigt der Editor einen Fehler und sperrt Save. Nach Behebung des Ladefehlers muss der Editor neu geladen werden.

Die **PBv7 Run** Seite verwaltet deine live handelnden Passivbot v7 Instanzen.
Jede Instanz verbindet einen API-Key-Benutzer, eine Bot-Konfiguration und einen Ziel-VPS.

---

## Instanzliste

Die Bestätigungen für Delete sowie **P**, **G**, **T** und **N** lassen sich mit **Escape**, **Cancel** oder **Close** abbrechen, ohne eine Lösch- oder Forced-Mode-Anfrage zu senden. Ein Klick auf den Hintergrund schließt sie nicht. Beim Öffnen erhält der Bestätigungsbutton den Fokus; beim Schließen kehrt der Fokus zur auslösenden Aktion zurück. Nach einem Klick auf den Hintergrund oder Nachrichtentext führt **Tab** zum ersten und **Shift+Tab** zum letzten Dialogelement; die Tastaturnavigation erreicht die Seite hinter der Bestätigung nicht. Wiederholte Auslösungen werden während einer offenen Bestätigung oder laufenden Anfrage ignoriert; eine verspätete Antwort kann keinen neueren Dialog schließen.

Zeigt alle konfigurierten V7 Instanzen in einer Tabelle.

Sidebar-Aktionen:

| Schaltfläche | Aktion |
|--------|--------|
| **Search / Status** | Gemeinsame Run-Tabelle filtern, ohne Instanzzustände zu ändern |
| **Add Instance** | Neue leere Instanz erstellen |
| **Backups** | V7-Config-Backups durchsuchen, filtern, laden oder löschen |

Tabellenspalten:

| Spalte | Beschreibung |
|--------|-------------|
| **Name** | Stabiler Instanzname |
| **User** | Der dieser Instanz zugewiesene API-Key-Benutzer |
| **Enabled On** | VPS, auf dem der Bot läuft (`disabled` = nicht aktiviert) |
| **Status** | Bestaetigter Synchronisations-/Runtime-Zustand; `collecting` bedeutet, dass noch keine exakte Beobachtung vorliegt |
| **Cfg Ver / Run Ver** | Lokal gespeicherte Config-Version und vom laufenden Prozess bestaetigte Version |
| **TWE** | Total Wallet Exposure — `L=` Long / `S=` Short |
| **Running On** | Hosts, die die exakte verwaltete Prozessidentitaet melden |
| **Desired** | Cluster-Sollzustand, falls die Runtime einen veroeffentlicht; andernfalls `-` fuer V7 |
| **Note** | Freitext-Notiz für eigene Zwecke |
| **Actions** | P/G/T Forced Modes, bedingtes N/Normal, Edit, Balance Calculator, V8- und V9-Entwürfe und Delete |

PBGui AI bietet aktive Bots als exakte Aktionsziele an. Eine `show_log`-Anfrage aus der Run-Liste oder von einer anderen Seite navigiert ueber den vorhandenen Instanz-Editor, behaelt die Aktion offen und ruft danach dieselbe Live-Log-Funktion wie der **Log**-Button der Editor-Sidebar auf.

Die Zeilenbuttons `P`, `G` und `T` schreiben PB7 `live.forced_mode_long` und `live.forced_mode_short` in `config.json`, erhoehen die Config-Version, erstellen ein Backup der vorherigen Config und synchronisieren die Aenderung zum Ziel-Host. Status zeigt den konfigurierten Globalmodus getrennt von der Prozesssynchronisierung. Sobald eine Seite erzwungen ist, setzt `N` beide globalen Modi ueber eine an die angezeigte Config-Version gebundene Bestaetigung auf PB7-Normal (`n`); neue Entries koennen nach der Synchronisierung fortgesetzt werden, waehrend deaktivierte Seiten und Coin-Modi unveraendert bleiben. Es sind Passivbot-Forced-Mode-Aktionen, keine direkten Exchange-Orders. Der Editor zeigt kanonische Werte wie `graceful_stop` ueber die passende PB7-Dropdown-Option an, auch wenn die gespeicherte Config die Langform statt des Kurz-Alias verwendet.

**V8** und **V9** öffnen deaktivierte, ungespeicherte Run-Entwürfe ohne Backtest. PBGui bereitet ältere PB7-Parameter auf und löst Kontraktnamen und lokale Coin-Overrides auf. V9 verwendet die PB8-Konvertierung und nähert das frühere Grid mit Trailing Martingale an. Prüfe Ein- und Ausstiege, Exposure, Forced Modes und Konto. Bei zwei aktiven HSL-Regeln wechselt das gemeinsame Signal zu getrennten Signalen je Seite. Auch ohne Konto oder lokale Kursdaten kannst du den Entwurf prüfen.

**V8** laesst die V7-Run-Config unveraendert und uebergibt die vollstaendige Strategy-, Backtest- und Optimize-Struktur an PB8s offiziellen Migrator. PBGui entfernt davor eigene Metadaten und den veralteten temporaeren Loader-Pfad, extrahiert retired Price-Distance-Namen und entfernt deaktivierte retired Volatility-Filter. Nach der V7-Shape-Konvertierung wird der extrahierte Wert an PB8s kanonische Config-Aufbereitung uebergeben: Ein positiver Wert wird zu `live.order_replacement_churn_gate_market_dist_pct`, ein deaktivierter Wert zu `live.order_replacement_churn_gate_activation_count = 0`; explizit widerspruechliche alte und neue Einstellungen lehnt PB8 ab. Keiner der retired Distance-Namen wird in den V8-Draft geschrieben oder zum manuellen Review angezeigt. Erfolgreiche und review-pflichtige Run-Migrationen bleiben im Run-Workflow und oeffnen als kurzlebige ungespeicherte PB8-Run-Editor-Drafts; sie werden niemals im Backtest-Configspeicher abgelegt. Erfolgreiche angepasste Drafts behalten ihren Migrationsreport und zeigen einen kompakten Hinweis, dass kein manuelles Feld-Review erforderlich ist. Das Run-Review zeigt nur verbleibende Run-relevante Befunde und keine `backtest.*`- oder `optimize.*`-Befunde. Ein dauerhafter Hinweis zeigt offene Felder und urspruengliche V7-Werte, ohne retired V7-Pfade in die V8-Config einzufuegen. Das bestehende V7-Review-Styling markiert betroffene kanonische Bot-Bereiche rot. Nicht pruefbarer oder ungueltiger Output stoppt weiterhin mit einer kompakten Fehlerliste.

Bei gemeinsamem V7-HSL mit einer aktiven HSL-Seite, Panic im Cooldown und einer Neustartgrenze von 100 % kann PBGui deren Werte im ungespeicherten Run-Entwurf als Portfolio-HSL vorschlagen. Prüfe vor dem Speichern die Neustartregel. PB8 startet mit `always` auch bei 100 % Drawdown neu. Alte Tier-Werte bleiben zur Prüfung sichtbar. Inaktive seitenspezifische HSL-Bounds und veraltete Neustart-Overrides entfallen.

**Statuswerte:**

| Icon | Bedeutung |
|------|-----------|
| **synced** | Bot laeuft auf dem erwarteten VPS mit der aktuellen Config-Version |
| **outdated** | Bot laeuft, aber die Config-Version weicht ab |
| **sync needed** | Instanz ist zugewiesen, aber die aktuelle Version wurde noch nicht laufend bestaetigt |
| **stop needed** | Trotz deaktivierter Instanz wird noch ein Prozess gemeldet |
| **collecting** | Es liegt noch keine exakte Prozessbeobachtung vor |
| **disabled** | Instanz ist deaktiviert und kein Prozess wird gemeldet |

---

## Bearbeitungsformular

Öffnet sich beim Klick auf **Edit** in einer Zeile oder nach **Add**.

Sidebar-Aktionen:

| Schaltfläche | Aktion |
|--------|--------|
| 🏠 Home | Zurück zur Instanzliste |
| 💾 Save | Änderungen speichern und Config zum VPS synchronisieren |
| 📥 Import | Bestehende Passivbot-Config-Datei importieren |
| 📊 Backtest | Diese Instanz-Config direkt als Draft auf der FastAPI-Backtest-Seite öffnen |
| 🔍 Strategy Explorer | Strategy Explorer mit dieser Config vorladen |
| 💰 Balance Calculator | Eigenständigen Balance Calculator für diese Instanz öffnen |
| ⚡ Calc Balance | Empfohlene Balance direkt berechnen (wird als Popup angezeigt) |
| 📖 Guide | Diesen Guide öffnen |

Wichtige Einstellungen im Bearbeitungsformular:

| Bereich | Beschreibung |
|---------|------|
| **User** | API-Key-Benutzer (Exchange-Konto) auswählen |
| **Enabled On** | Ziel-VPS für den Einsatz. Der Selektor zeigt nur Hostnamen; ein bereits konfiguriertes Ziel bleibt sichtbar, wenn seine aktuelle Capability nicht bestätigt werden kann, während die Validierung unsichere Zielwechsel weiterhin blockiert |
| **Note** | Optionales Label, das in der Liste angezeigt wird |
| **Logging level** | Passivbot-Selektor für die Log-Verbosity mit `warning`, `info`, `debug` und `trace` |
| **Long / Short** | Bot-Parameter — Positionen, TWE, Entry/Close-Bereiche |
| **JSON-Editoren** | Raw JSON, Long JSON, Short JSON, Import JSON und JSON-basierte Additional Parameters werden beim Tippen validiert; ungültiges JSON zeigt die genaue Zeile/Spalte und blockiert Speichern bis der Fehler behoben ist. Ältere in Run geladene Configs, einschließlich gepasteter Importe und Backtest→Run-Drafts, behalten außerdem die `neutralized`- / `review`-Markierungen im Long/Short-JSON |

Das **User**-Feld im Import-Dialog ist durchsuchbar. Einen Teil des konfigurierten Exchange-User-Namens eingeben und den passenden Vorschlag waehlen; unbekannte freie Namen werden abgewiesen.
| **Filters** | CoinMarketCap-basierter Symbol-Filter für diese Instanz |
| **Apply Filters** | Baut beide Long-/Short-Listen fuer Approved und Ignored sofort aus Market Cap, Volumenverhaeltnis, Tags, CPT und Notice-Einstellungen neu auf |
| **Approved / Ignored coins** | Die Approved-Coin-Picker verwenden jetzt direkt Passivbots kanonisches `all`-Verhalten. Der alte Schalter `empty_means_all_approved` wird nicht mehr angezeigt und beim Speichern auch nicht mehr zurückgeschrieben |
| **Coin Overrides** | Coin-spezifische Parameterüberschreibungen (Bot-Parameter, Live-Modus, separate Config-Dateien). Erlaubte Inline-Parameter werden aus der installierten PB7-Runtime geladen; ein bereits geöffneter Editor aktualisiert sich nach Eintreffen der Metadaten und zeigt bei einem Ladefehler eine klare Meldung statt leerer Bereiche |
| **Dynamic Ignore** | PB7-only Runtime-Watcher, der Coin-Listen kontinuierlich neu aufbaut. PB8 zeigt ihn deaktiviert, weil der Supervisor derzeit die expliziten Listen aus Apply Filters verwendet. |

**Apply Filters** prüft `minimum_coin_age_days` zum heutigen Stand. Null deaktiviert die Prüfung. Als Nachweis dienen das Listingdatum oder ausreichend alte Kerzendaten. Zu junge Märkte und Märkte ohne Altersnachweis kommen auf die Liste Ignored.

### Dynamic Ignore und der CMC-Pool

Dynamic Ignore ist eine Capability des Ziel-Hosts und keine Key-Einstellung pro Instanz oder VPS. Vor Save, Sync oder Start prüft PBGui secret-freie Host-Metadaten auf Credential Protocol v2, einen aktiven lokalen CMC-Pool und passende Katalog-/Materialisierungs-Generationen. Meldet das Ziel keinen aktiven Pool oder ist sein Status noch unbekannt, wird die Aktion mit dem gemeldeten Grund blockiert. Zuerst den Cluster-CMC-Pool auf diesem Host materialisieren. Deaktivierte Instanzen benötigen keine Pool-Readiness.

---

## Typische Arbeitsabläufe

### Neue Live-Instanz starten
1. **Add** → **User** und **Enabled On** (Ziel-VPS) auswählen
2. **Long / Short** Parameter und Coin-Filter konfigurieren → **💾 Save**
3. Status-Spalte zeigt 🔄, bis der VPS die Aktivierung bestätigt

### Laufenden Bot aktualisieren
1. Instanz mit **Edit** öffnen → Parameter anpassen → **💾 Save**
2. Die Config wird automatisch zum VPS übertragen; Status zeigt 🔄, bis bestätigt

### Parameter vor dem Live-Betrieb validieren
1. Instanz mit **Edit** öffnen
2. **📊 Backtest** klicken → Backtest mit derselben Config starten
3. **🔍 Strategy Explorer** klicken → Entry-/Close-Orders pruefen, Parameteraenderungen testen, begrenzte Simulationen ausfuehren, Fills vergleichen und einen Replay-Movie bauen

### Benötigte Balance prüfen
1. Instanz mit **Edit** öffnen
2. **⚡ Calc Balance** klicken → empfohlene Balance für die aktuelle Config anzeigen
3. Oder **💰 Balance Calculator** für den vollständigen Rechner öffnen

### Bot deaktivieren
1. Instanz mit **Edit** öffnen → **Enabled On** auf `disabled` setzen → **💾 Save**
2. Der Bot wird automatisch auf dem VPS gestoppt

JSON Import fragt vor dem Ersetzen der aktuellen Editorwerte einschliesslich ungespeicherter Aenderungen nach einer Bestaetigung. Abbrechen behaelt den Entwurf und den Importtext bei.

Die Run-Liste aktualisiert sich automatisch über ihren authentifizierten WebSocket; in der Sidebar gibt es keinen manuellen Refresh-Button. Such- und Statusfilter bleiben bei Aktualisierungen erhalten.

Suchtext, Statusfilter sowie Sortierspalte und -richtung werden nach einem Browser-Reload im selben Tab wiederhergestellt, getrennt für PB7 und PB8. Dabei werden weiterhin aktuelle Instanzdaten geladen. Gespeichert wird nur nicht geheimer Navigationszustand im Sitzungsspeicher; ist der Browser-Speicher nicht verfügbar, bleiben Filtern und Sortieren ohne Wiederherstellung nach einem Reload nutzbar.
