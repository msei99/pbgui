# Vast.ai GPU-Queue

PB8 und PB9 speichern die Mietdauer getrennt. Budget und GPU-Anforderungen gelten weiterhin gemeinsam. Prüfe vor einer Miete die Dauer auf der jeweiligen Seite.

**GPU Performance Comparison** öffnet sich bei mehreren aktiven PB9-Mieten über den GPU-Karten. Ein Klick auf die Überschrift sortiert die Spalte. Über **Columns** wählst du Kennzahlen aus. Mit dem Stern bestimmst du die Referenz für Tempo, Stundenpreis und Kandidaten pro Dollar. Die Rangfolge setzt identische geprüfte Eingaben und Worker-Versionen voraus. **Performance History** vergleicht die gefilterten Läufe der aktuellen Seite. Älteren Einträgen können Blockdaten fehlen.

Unter **Columns** vergleicht **Power Limit** das eingestellte Watt-Limit mit der NVIDIA-Desktop-Referenz für RTX 3060, 3090, 4060 Ti, 5060 Ti und 5080. Ein Stern kennzeichnet den alternativ verwendeten Standardwert der Karte. **Power Limit %** zeigt das Strombudget. Daraus lässt sich keine prozentuale Geschwindigkeit ableiten. Grün bedeutet mindestens 100 %, Gelb 85 bis unter 100 %, Rot unter 85 %. **Average Power**, **Peak Power**, **GPU Clock** und **Memory Clock** basieren auf verfügbaren Stichproben während der Optimierung. **Temperature** zeigt den letzten Messwert. **Throttling** hält fest, ob der Treiber während des Laufs eine Drosselung durch Strom oder Temperatur gemeldet hat. Kurze Ereignisse zwischen Messungen können fehlen. Ein Strich bedeutet unbekannt. Bereits laufende Worker liefern nur Leistungsdaten ab Aufzeichnungsbeginn. Die Mietauswahl bleibt unverändert.

**Avg/min** verwendet abgeschlossene Kandidaten und die summierte Laufzeit ihrer Blöcke. **Last/min** zeigt den letzten fertigen Block, **Batch** die Größe des letzten GPU-Replays. Mit Maus oder Tastatur kannst du die einzelnen Balken untersuchen.

Neue PB9-Mieten verwenden den offiziellen Passivbot-Stand `ec674b995` mit integriertem CUDA-Tuning und pymoo 0.6.2. Wähle unter PB9 Versions **Recommended**, um lokal denselben Stand zu verwenden.

Du kannst Jobs auch lokal mit `282b0a2d8` (PR #2561) vorbereiten. Der Worker verwendet weiterhin die offiziellen Daten zum Coin-Alter. Bei einem Mindestalter können die Bybit-Ergebnisse für DYDX, SHIB1000 und VET von lokalen Läufen abweichen.

Der aktuelle PB9-Cloud-Worker kann automatische CUDA-Batches im Modus **max** nach einem vollen, aufgewärmten Durchlauf von mindestens drei Sekunden anpassen, wenn der Optimizer die Kandidatengruppe vergrößern darf. Unter 4.096 verdoppelt er die Größe, danach erhöht er um bis zu 2.048. Bringt 8.192 gegenüber 6.144 weniger als 3 % Gewinn, kann PB9 nach der Wartezeit 7.168 testen. Manuelle Batchgrößen und bestehende Mieten behalten ihre Einstellungen.

Alle Gruppen verwenden dieselben Spaltenbreiten und scrollen gemeinsam. Rangfolge und Referenzvergleich gelten jeweils innerhalb einer Gruppe.

**Valid / checked** zählt abgeschlossene Auswertungen, die alle eingestellten PB9-Limits ohne Liquidation erfüllen. Auch Wiederholungen und Treffer außerhalb der Pareto-Front zählen. Die zweite Zahl ist die Gesamtzahl im selben geprüften Datenstand. Sie kann hinter **Completed** liegen. Eine Null bedeutet, dass bisher kein geprüfter Kandidat gültig war. Ein Strich bedeutet, dass noch keine geprüfte Zahl vorliegt.

**Last PB9 event** zeigt den letzten Auto-Tuning-Logeintrag über alle Szenarien hinweg. **Trial** testet eine Größe, **Accepted** übernimmt sie und **Retained** behält die vorherige Größe bei. PB9 kann nach jeder Entscheidung weiter optimieren. Bis zum ersten Eintrag siehst du den zuletzt gemeldeten Replay-Fortschritt oder die letzte abgeschlossene Generation. Der Prozentwert gilt für ein einzelnes Replay. Ein Strich bedeutet, dass kein Ereignis vorliegt.

**Variation %** zeigt die größte absolute prozentuale Abweichung vom mittleren Durchsatz der letzten drei abgeschlossenen Blöcke. PBGui berechnet sie nur, wenn alle drei zur aktuellen Batchgröße passen. Auch bei geringer Schwankung kann PB9 weiter tunen. **Stalled** neben der GPU meldet eine Offline-Miete oder fünf Minuten ohne Fortschritt.

**USD/1k** schätzt den Rechenpreis pro 1.000 Kandidaten bei gemessenem Tempo. **Effective USD/1k** berücksichtigt auch Einrichtung, Upload, Leerlauf und Transfers. **Billed USD** ist der letzte bekannte Rechnungsbetrag der gesamten Instanz und kann weitere Jobs enthalten.

Ein älterer fehlgeschlagener Start kann vorbereitete Eingaben ohne gültige automatische Startfreigabe in der Queue hinterlassen. **Start approval required** unterscheidet dies vom freigegebenen Warten auf einen GPU-Platz. Die KI findet vollständige Job-IDs über `list_vast_optimizer_jobs` und meldet `approval.state`, `approval.automatic_start` sowie die Wiederverwendbarkeit der Eingaben. Ein fehlgeschlagenes Freigabejournal wird nur seinem Besitzer angezeigt. Ein neuer Vorschlag mit `existing_job_id` verwendet genau diesen bereiten, unbezahlten Job weiter; vor Ausführung werden eingefrorene Eingaben, gespeicherte Quelle, Zugangsdaten und Grenzen erneut geprüft. Die Statusabfrage repariert oder startet nichts.

Per KI freigegebene Optimizer-Starts warten dauerhaft auf einen freien GPU-Platz, wenn **Max rentals** erreicht ist. Auch Mietaufbau und ausstehende Bereinigung belegen einen Platz. Bei zwei belegten Plätzen und Limit zwei wird DD40 nach Freigabe eingereiht, ohne eine dritte GPU zu mieten. PBGui versucht zuerst, eine kompatible GPU nach Abschluss und vollständiger Ergebnissicherung ihres bisherigen Jobs weiterzuverwenden. Der Folgejob erhält sein eigenes vollständiges Zeit- und Budgetfenster ab Übergabe, nachdem der unabhängige Wächter die neue Frist bestätigt hat. Vorherige Kosten bleiben beim vorherigen Job. Bei unbestätigter Übergabe erscheint **Preparing same-GPU handover**; eine dauerhafte Reservierung verhindert auch nach Neustarts eine zusätzliche Miete. Ist keine GPU weiterverwendbar, startet der Job nach verifiziertem Mietende automatisch, auch bei deaktiviertem Auto rent oder einer bereits zur Vorschau pausierten gemeinsamen Queue. Das Warten verbraucht weder Mietbudget noch Laufzeit; die freigegebenen Grenzen beginnen bei Mietannahme oder GPU-Übergabe. API-Neustarts und wiederholte Freigaben erzeugen keinen zweiten Job und keine weitere Miete. Ein späteres Pause/End, ein gestoppter Job sowie geänderte Mietgrenzen oder Zugangsdaten blockieren die wartende Freigabe; dann ist ein neuer geprüfter Start erforderlich.

Queue und KI-Werkzeuge unterscheiden **Waiting for GPU slot**, **Waiting for GPU offer**, **Preparing same-GPU handover**, **Setting up GPU rental**, **Uploading optimizer input**, **Optimizer running** und **Start blocked**. Eine Mietbestätigung belegt noch keinen rechnenden Optimizer. Die KI-Vorschau zeigt belegte Plätze, das wirksame Maximum und das automatische Warten; vor Mietannahme wird erneut geprüft. Bei einem blockierten Start ist der Grund sichtbar. Dauerhafte Eingabe- oder Freigabefehler werden nicht automatisch wiederholt.

Die PB9-Stagnationsprüfung liest den nativen Ergebnisstrom schrittweise. Ein privater Zwischenstand erhält die genaue Zahl vollständiger Datensätze und die zugehörige Pareto-Front über Prüfungen und lokale Supervisor-Neustarts hinweg. Muss die Prüfung eine große Datei nachlesen, zeigt sie die geprüften Bytes und setzt automatische Stopps bis zum Aufholen aus. Unvollständige Datensätze zählen nicht; beim Ersetzen oder Kürzen der Quelldatei beginnt eine neue Überwachungsbaseline. Budget und Mietfrist gelten weiterhin.

Vor dem Vorbereiten von Cloud-Eingaben aktualisiert PBGui fehlende oder abgelaufene öffentliche Börsen-Metadaten automatisch über begrenzte HTTP-Aufrufe ohne Zugangsdaten. Gleichzeitige Vorbereitungen verwenden dieselbe CoinData-Sperre je Börse und teilen einen erfolgreichen Abruf. Frische Snapshots bleiben reine lokale Lesezugriffe; bei Fehlern bleibt die alte Datei erhalten, Wiederholungen werden kurz begrenzt und eine Miete bleibt gesperrt. Die 24-Stunden-Grenze gilt weiterhin. Statusanzeigen rufen keine Märkte ab. Ein bereits in einem vorbereiteten Job eingefrorener abgelaufener Snapshot benötigt weiterhin frische Eingaben; sein geprüfter Inhalt wird nicht stillschweigend verändert.

Die Performance-Erfassung läuft nur während Provisionierung, Upload, Ausführung
oder Ergebnissammlung und erfasst danach einmal den Abschluss. Wartende/vorbereitete
Jobs und abgeschlossene Historie lösen keine wiederholte Manifest-/Config-Auswertung
oder Historien-Schreibzugriffe aus. Ohne aktive Jobs bleibt nur ein leichter lokaler
Dateistatus-Check, damit neue Aktivität automatisch erkannt wird. Unfertige Erfassungen
werden nach einem API-Neustart fortgesetzt; vorhandene historische Ergebnisse bleiben
verfügbar.

**Delete Selected** kann wartende Jobs entfernen, deren frühere GPU-Miete nachweislich gelöscht wurde. Aktive Jobs, unvollständige Mietbereinigung und ungeklärte Mietzuordnung bleiben geschützt; ein unsicherer Eintrag sperrt die gesamte Auswahl. Das Löschen des Queue-Verlaufs stoppt keine Miete.

PB8-Aufwandsschätzungen lesen eingefrorene Snapshot-Metadaten, ohne den PB8-Helper zu starten oder damit zu validieren. Historische Eingaben benötigen deshalb für diese optionale Anzeige keine Migration. Nicht unterstützte Schemata oder unaufgelöste Felder erscheinen als **—**.

## Wenn ein Vast-Host offline geht

Unter **Rental & Automation** legst du mit **If host goes offline** die Aktion und die Wartezeit fest (5 bis 1.440 Minuten, voreingestellt sind 15). Die Einstellung gilt für neue reguläre Queue-Mieten. Laufende Mieten behalten ihre bisherige Einstellung. Kalibrierungen und AI Loops haben eigene Regeln.

- **Wait until deadline** ist voreingestellt. PBGui überwacht dieselbe Instanz weiter und verbindet sich bei ihrer Rückkehr erneut.
- **Stop & collect** beendet die Miete nach Ablauf der Wartezeit. Solange der Host offline ist, bleibt nur die letzte lokale Sicherung verfügbar. Spätere Fortschritte können verloren gehen.
- **Replace & restart** setzt **Auto rent & start** voraus. Nach Ablauf der Wartezeit sperrt PBGui die Maschine für 24 Stunden. Sobald Vast die Löschung zweimal bestätigt hat, kann PBGui für denselben Job einmal Ersatz mit dem Restbudget und der ursprünglichen Frist mieten. Manuelle Reservierungen enden ohne Ersatz. Bei pausierter Queue, geänderter Freigabe, fehlenden Abrechnungsdaten oder zu wenig Restzeit oder Restbudget startet keine neue Miete.

**Langsamer erster Upload:** Bei neuen automatisch verwalteten Mieten prüft **Replace & restart** auch den ersten rsync-Upload ab Übertragung der Nutzdaten. Zwei aufeinanderfolgende Minuten müssen jeweils unter 128 KiB/s liegen. Dabei müssen noch mindestens 16 MiB und bei diesem Tempo mindestens 15 Minuten Übertragungszeit übrig sein. Diese Prüfung läuft unabhängig vom Offline-Timeout. PBGui sperrt die Maschine für 24 Stunden. Für langsame Uploads und Offline-Ausfälle gilt zusammen höchstens eine Ersatzmiete mit Restbudget und ursprünglicher Frist. Ist auch der Ersatz zu langsam, endet die Miete ohne dritte GPU. Wait, Stop & collect, manuelle Reservierungen, wiederverwendete GPUs, Kalibrierungen und AI Loops bleiben unverändert.

PB9 verlangt im Suite-Modus für Long und Short jeweils dieselben zugelassenen und ignorierten Coins. Für reine Long-Läufe bleibt Short deaktiviert und erhält dieselben Listen wie Long. PBGui prüft die Listen vor der Miete und vor dem Upload, auch bei einzeln ausgewählten Szenarien.

**Upload fortsetzen.** Bei einem API-Neustart läuft der aktive Upload-Dienst weiter. Nach einer vorübergehenden SSH-Störung kann PBGui den Vast-Proxy mit demselben geprüften Hostschlüssel verwenden. Bleibt der rsync-Fortschritt drei Minuten stehen, startet die Wiederherstellung. Der Balken berücksichtigt vollständige Dateien auf der GPU und zählt identische Dateien nur einmal. Der Balken zeigt die Übermittlung der Metadaten, bis ein Fortschritt für die Eingabedaten vorliegt. Beim erneuten Senden der Metadaten bleibt der erreichte Fortschritt sichtbar. Bis zur nächsten Cache-Prüfung bleibt der letzte Stand sichtbar.

Beim GPU-Wechsel verwendet PBGui die geprüften lokalen Dateien und das vorhandene Archiv weiter. Nur neue PB9-Pareto-Startkonfigurationen erfordern ein neues Paket. Dateien, die auf der Ersatz-GPU fehlen, müssen weiterhin hochgeladen werden.

Erst die bestätigte Meldung **offline** von Vast startet den Timer. Ein SSH-Fehler allein löst keine Kündigung aus. Das Log warnt nach fünf Minuten und zeigt die letzte Sicherung. Die ursprüngliche Mietfrist gilt weiterhin. Da Vast Gebühren verzögert melden kann, bleibt das Budget eine Schätzung.

PB9 nutzt die gesicherte Pareto-Front als Startpopulation, sofern sie vorliegt. PB8 und Jobs ohne gesicherte Front starten mit den ursprünglichen Eingaben neu. Die bisherigen Ergebnisse bleiben getrennt erhalten.

## Collect Pareto

Eine abgeschlossene Veröffentlichung wird auch nach der Rückkehr aus einem verborgenen Browser-Tab automatisch geladen. Der gewählte Results-/Paretos-Kontext bleibt erhalten, auch ohne aktive lokale Optimizer-Läufe; Browser-Neuladen oder erneutes Collect ist nicht nötig.

Ist Collect nicht verfügbar, steht der Grund neben den Log-Aktionen, einschließlich des Hinweises auf einen veralteten Run-Supervisor. Nach erfolgreicher Veröffentlichung aktualisiert Collect die aktuelle Results-/Paretos-Ansicht ausdrücklich, auch wenn während des Imports bereits eine Job-Aktualisierung eingetroffen ist. Snapshot-Sperren behalten ihre gemeinsame Identität auch über symbolisch verknüpfte Vorfahren wie `data`. Die bisherigen Pfadprüfungen für JobStore und Zugangsdaten gelten weiter: Die Store-Wurzel selbst muss ein reguläres Verzeichnis sein oder über ihren kanonischen Pfad konfiguriert werden. Symbolische Links auf Sperrdateien und Verzeichniswechsel während der Sammlung werden abgelehnt.

Öffne **PBv8 → Optimize → Queue → Open log**. **Collect Pareto** neben **Stop & collect** veröffentlicht den aktuellen unveränderlichen Pareto-Snapshot, ohne den Optimizer zu stoppen, Mietbereinigung anzufordern oder Konvergenz beziehungsweise Finalisierung auszuführen. Wiederholtes Sammeln aktualisiert denselben Ergebniseintrag. Results und Pareto Explorer aktualisieren sich automatisch; Jobauswahl und Seitenkontext bleiben erhalten. Stop bleibt während der Sammlung bedienbar.

Entferntes Sammeln benötigt die Snapshot-Transaktionsfähigkeit des aktuellen Run-Supervisors und eine bereits verifizierte Worker-Verbindung. Ein veralteter Supervisor muss ausdrücklich über die vorhandenen Supervisor-Bedienelemente neu gestartet werden; Collect startet ihn nicht neu. Stop und finale Sammlung haben Vorrang. Für Zwischenarchive gilt einschließlich des neuen Archivs ein Limit von 1 GiB. Bei einer bestehenden PB9-Front verwendet die manuelle Abfrage denselben geprüften Dateiabgleich wie die automatische Aktualisierung. Mietfrist, Reserve für die Abschlusssicherung, Budget und Leerlaufbereinigung gelten weiter. Collect verlängert keine Miete. Fehlende Pareto-Daten oder unerreichbare Instanzen erhalten das bisher veröffentlichte Ergebnis. Nach Browser-Timeout bleibt der Ausgang unbestätigt; der Jobstatus aktualisiert sich automatisch, ohne den POST zu wiederholen.

Verifizierte Finaldaten lassen sich nach Mietende ohne Vast-Zugriff lokal veröffentlichen. Collect bestimmt nicht den Ausführungsstatus. Bei ausstehender Finalisierung bleibt **Retry result import** auch nach Veröffentlichung des vollständigen Ergebnisses verfügbar. Die Aktion führt die reguläre lokale Finalisierung aus; vollständig abgeschlossene terminale Ergebnisse erhalten keine unnötige Wiederholung.

Das Warten auf lokale Job-Metadaten verwendet dieselbe Sammlungsfrist und denselben Shutdown-Abbruch. Vor der Veröffentlichung erhält ein Abbruch das bisherige Ergebnis. Ist die Veröffentlichung bereits übernommen, werden die passenden Job-Metadaten noch vor Abschluss der Anfrage fertiggeschrieben.

## Verifizierte Hostsperren im KI-Chat

Unlesbare lokale Hostmetadaten oder beschädigte Ausführungsnachweise werden als Fehler oder unbestätigter Ausgang gemeldet. Sie belegen keine erfolgreiche Sperre und erlauben keinen weiteren Schreibversuch. Die ausschließlich lesende Statusabfrage prüft den Nachweis gegen den freigegebenen Job, Lease, die Maschine, den Boolean und die Revision, bevor sie historischen Erfolg meldet.

Öffne über **PBv8 → Optimize → Queue → Open log** das Log des betreffenden Cloudjobs, klappe **Rental & Hardware** auf und bitte den KI-Drawer ausdrücklich, dessen Maschine zu sperren. Prüfe Job, Lease, Machine ID und gewünschten Boolean im Vorschlag vor **Approve**. Die Sperre verhindert zukünftige Mieten auf derselben physischen Maschine, auch unter neuen Angebots-IDs; bestehende Mieten und Optimizer laufen weiter. Wiederholtes ausdrückliches Sperren entsperrt niemals. Zum Entsperren sind ein eigener ausdrücklicher Auftrag und Vorschlag nötig.

Der Assistent liest die gespeicherten Ausschlüsse vor und nach der Freigabe lokal. Historisches Ausführungsergebnis und Revision bleiben vom aktuellen Zustand getrennt, der sich durch weitere menschliche Entscheidungen ändern kann. Fehlende oder widersprüchliche Job-/Lease-/Maschinenmetadaten verhindern die Aktion; ältere Mieten ohne lokal gespeicherte Machine ID erfordern die menschlichen Bedienelemente. Generische KI-Klicks auf **Block host** / **Unblock host** sind gesperrt; menschliche Klicks, **Prefer host** und **Mark working** bleiben verfügbar. Die Hostbedienelemente aktualisieren sich automatisch. Nach einem Transportfehler nur Status und Ausschlüsse lesen, keine Mutation wiederholen. Die dauerhafte Liste steht unter **Hosts**; ihre Prüfung löst keine Miete aus.

Ändern sich Ausschlüsse durch den Assistenten oder Hintergrundabfragen, verschwinden Angebote der gesperrten Maschine automatisch, einschließlich aller Angebots-IDs dieser Maschine. Verspätete Vorschauantworten stellen sie nicht wieder her. Eine weiterhin geeignete Auswahl und ungespeicherte Filter bleiben erhalten; eine gesperrte Auswahl wird mit Erklärung aufgehoben. Nach verlorener Freigabeantwort liest der Drawer denselben eigenen Vorschlag, ohne die Freigabe zu wiederholen. Der Assistent kann ihn mit der ausschließlich lesenden Fähigkeit `get_vast_host_action_status` prüfen; damaliger Ausgang und aktueller Ausschluss bleiben getrennt.

## GPU für einen AI Loop ersetzen

Ein nicht lesbares optionales Optimizer-Diagnoselog darf einen verifizierten Ausführungsfehler nicht verdecken. Exitcode 1 bleibt auch bei Stop und lokaler Publikationswiederherstellung `failed` mit dem Exitcodefehler. Kann das Log nicht gelesen werden, erklärt die Fehlermeldung dies; separate Publikationsprobleme erscheinen weiterhin als wiederholbarer Sammlungsfehler.

Die Ersetzung friert das manuelle GPU-Mietprofil und das ausgewählte GPU-Profil des unterbrochenen Jobs ein. Beide Mietstartpfade erhalten diese Werte und binden nur dessen Jobprofil auf den Nachfolger um. Die [sichere Ersatzprüfung](43_pbv8_optimize.md#sichere-manuelle-prüfung-der-gpu-ersetzung) umfasst Profilübernahme und einen isolierten Stop-Publikationstimeout; dafür sind keine echten Providerressourcen nötig.

Verwende **PBv8 → Optimize → Queue → Replace GPU and continue loop** auf der GPU-Karte des eigenen Loops oder dieselbe Aktion unter **AI Loops Queue → Loop rental**. Diese geprüfte Aktion sammelt verfügbare Artefakte, bestätigt die Löschung ausschließlich der ausgewählten Miete und reserviert andere Kapazität innerhalb der ursprünglichen Restgrenzen. Bestehender Loop, logische Runde, eingefrorene Eingaben, Baseline und Incumbent bleiben erhalten. Laufende Arbeit startet ohne angenommene Checkpoint-Kompatibilität neu; disponierte Versuche bleiben angerechnet. Maschinenausschlüsse gelten nur für diese Loop-Ersatzkette. Globale Mietautomatik wird nicht eingeschaltet. Providerfehler sowie fehlende Kapazität oder Limits hinterlassen einen recoverablen Wartegrund; wiederholte Anfragen und API-/Browserneustarts verwenden die archivierte Absicht weiter.

Das unterscheidet sich von **Replace GPU** im automatisch autorisierten Pool und von **End rental**, das zugeordnete Optimizerarbeit abbricht und den Loop scheitern lassen kann. Gewöhnliches Beenden einer oder aller Mieten erfordert die Bestätigung der aktuell zugeordneten Loops. **Block host** verändert nur zukünftige Host-Eignung. Details zu Pause/Resume/Stop, Zustandserhalt und Berichten stehen im [PB8-Optimize-Guide](43_pbv8_optimize.md#gpu-innerhalb-desselben-ai-loops-ersetzen).

Der letzte Create-Guard erzwingt auch aktuelle **Max concurrent GPUs** und Hostsperren. Ein inzwischen gesperrter Host oder belegte Kapazität lässt dieselbe noch nicht gesendete Ersatzreservierung mit sichtbarem Grund warten. Bereits gesendete oder mehrdeutige Anfragen werden weiter rekonstruiert und bereinigt. Andere bereits gestartete Optimizer behalten während Ersatzwartezeiten und Pause ihre Stunden-/Proxygrenzen; die Überwachung startet den reservierten Nachfolger niemals über den gewöhnlichen Queue-Pfad.

Das Ersatzrestbudget berücksichtigt bestätigte, bereits gebundene und noch ausstehende Transferreserven jeder Miete der Kette auch vor Eingang der Providerabrechnung. PBGui verwendet je Miete den höchsten zutreffenden Reservewert, addiert verstrichene Rechenkosten und erhält einen höheren abgerechneten Betrag. Kostensteigerungen nach Reservierung verhindern einen noch ungesendeten Create oberhalb des Restbudgets, ohne seine Identität zu verlieren oder die Bereinigung einer bereits gesendeten Anfrage zu verhindern.

Die Pool-Planung ordnet wartende Jobs freien Mieten anhand des gespeicherten Worker-Images, der PB8-Revision und der CPU-Zuteilung zu. Eine freie ältere Miete verhindert nicht die Anmietung eines Workers, den ein neuerer Job benötigt. Angebotssuche und Job-Profilauswahl einer Miete verwenden dieselbe Kompatibilitätsprüfung wie der Dispatch; unpassende Jobs bleiben mit einem Hinweis wartend, passende Jobs laufen weiter.

Neue Mieten verwenden die offizielle PB8-Revision `15d6404f` mit den Upstream-Korrekturen für Backtest-EMAs und frische Zufallspopulationen. Die veröffentlichten Anpassungen für rollierende CPU-HSL-Historie, GPU-History-Cache und adaptive CUDA-Speicherverwaltung bleiben erhalten. Jobprüfung und Kalibrierung verwenden dasselbe unveränderliche Image. Bestehende Mieten behalten ihr ursprüngliches Image und ihre Revision. Alte Kalibrierungsmessungen werden nicht für die neue Revision wiederverwendet. Rust-, Optimizer-/Suite- und Offline-Checkpoint-Sampling-Tests sind bestanden; echte GPU-Leistung, Neukalibrierung und ein echter Optimizer-Checkpoint-/Resume-Lauf sind für dieses Image noch nicht geprüft.

Die Job-Ansicht verwendet gespeicherte Durchsatzmessungen für abgeschlossene, fehlgeschlagene und abgebrochene Jobs erneut. Das Optimizer-Log eines beendeten Jobs wird nur gelesen, wenn die Durchsatzmessung noch fehlt.

Ist eine Mietsteuerung noch nicht verfügbar, erklärt ein Klick den Grund. Die Karten zeigen dafür keinen dauerhaften Starthinweis.

Die Job-Ansicht pausiert ihre 10-Sekunden-Aktualisierung, solange der Browser-Tab verborgen ist, und lädt die aktuellen Jobs sofort beim Zurückkehren.

Ungespeicherte Eingaben für Budget, Transferreserve und Minuten bleiben bei automatischen Aktualisierungen des Log-Dashboards erhalten. Beim Wechsel zu einer anderen Miete werden sie verworfen. Änderungen gelten erst nach dem Speichern und der Bestätigung des Workers.

Beim Image-Download gewichtet der Fortschrittsbalken die komprimierten Layer-Größen aus dem Manifest des festgelegten Worker-Images. „At least … GB available“ zählt vollständig geladene und bereits gecachte Layer; laufende Downloads werden nicht geschätzt. Der Ready-Zähler zeigt das Entpacken separat. Bei unbekannten Image-Versionen bleiben Layer-Zähler sichtbar. Beim Veröffentlichen eines neuen Worker-Images muss `vast_image_layers.py` aktualisiert werden.

Die Cloud-Optimierung ist direkt in **PB8 Optimize** integriert. Eine separate
Vast-Seite unter System gibt es nicht mehr. Jeder Nutzer verwendet sein eigenes
Vast-Konto und Mietguthaben.

Das Log-Dashboard zeigt **Proxy / min**, **Exact / min**, **Proxy / exact** und **Exact / USD (estimate)**. Proxy verwendet Zählerdifferenzen mit Zeitstempeln, soweit vorhanden, sonst die zuletzt von PB8 gemeldete native Proxy-Rate; Exact verwendet den kumulierten nativen Exact-Fortschritt über mindestens 10 Sekunden. Messintervall und Alter werden angezeigt; die zuletzt gültig gemessenen Raten bleiben bis zu neueren Zählern sichtbar. Beendete Jobs zeigen das letzte gemessene Intervall, keinen Gesamtdurchschnitt. Proxy/Exact beschreibt den kumulierten Auswahlaufwand, keine Ergebnisqualität oder Annahmequote. Exact/USD verwendet den Mietpreis pro Stunde und berücksichtigt weder Transfers noch Start- und Leerlaufzeiten. Fehlende Zähler bleiben unbekannt; die Populationsgröße dient nicht als Ersatz. PBGui liest die letzten 512 KiB des entfernten Optimizer-Logs und speichert bei den Job-Abfragen eine begrenzte Messhistorie, die beim Ersetzen des Log-Ausschnitts sowie beim Neuladen der Seite oder API erhalten bleibt. Ein Update des entfernten Workers ist nicht erforderlich. Aktuelle PB8-Fortschrittsmeldungen verwenden die protokollierten abgeschlossenen Evolution-Zaehler, auch in Generations-, Exact-Warte- und Abschlussphasen. Separate Seed- und Pending-Zaehler werden nicht addiert. Aeltere GPU-Logformate bleiben unterstuetzt.

Bei PB9 zeigt **Completed / min** die Summe der Kandidaten aus abgeschlossenen Blöcken geteilt durch deren gesamte Rechenzeit in Minuten. Bis zum ersten Blockabschluss erscheint ein Strich. Während des nächsten Blocks bleibt der Wert stabil. **Completed / USD** verwendet diesen Wert und den stündlichen Mietpreis. Bei älteren Logs ohne Rate gilt das gemessene Zählerintervall. Fortschrittsbalken und Restzeit des GPU-Replays beziehen sich nur auf den aktuellen Block eines Szenarios. Offene Kandidaten zählen erst, wenn PB9 sie als abgeschlossen meldet.

## Performance History

**Export HTML** und **Export CSV** exportieren ein bis vier ausgewählte Läufe. **HTML · all matching runs** erzeugt für einen ausgewählten Lauf einen englischen Bericht über dieselbe geprüfte Arbeitslast auf allen Seiten (bis zu 200 Läufe). Die Datei funktioniert offline und kann in einem Git-Archiv veröffentlicht werden. Es erfolgt kein automatischer Upload. Der Bericht enthält Messwerte, Preise und Hardwaredaten. Konfigurationsnamen, Job-IDs, Maschinen-IDs, Konten und Logs bleiben privat. Prüfe Preise und Messwerte vor der Veröffentlichung. CSV enthält eine Zusammenfassung pro Lauf.

Die bestehende Erfassung speichert strukturierte Messwerte aus normalen Optimizer-Jobs. PB9-Worker können Hardwarewerte, Replay-Größen, Batch-Zeiten, abgeschlossene Blöcke und Tuner-Entscheidungen melden. Doppelte Beobachtungen werden zusammengeführt. Fehlende Angaben bleiben unbekannt. Die letzte Replay-Größe kann vom Tuning-Ziel abweichen. Ein Plateau gilt für einen Tuner-Vorgang in einem Szenario. Andere Szenarien können weiterhin testen. Abweichende Worker-Versionen und History-Einstellungen werden beim Hardwarevergleich getrennt. Einzelne Messreihen löschst du separat unter **System → Storage → Jobs & Results → GPU performance measurements**.

Die PB9-Performance-Historie liest eingefrorene Eingaben nach Prüfung ihrer Manifest-Prüfsumme. Historische v9-Werte bleiben ohne aktuell installierte PB9-Runtime lesbar; die Erfassung startet keine Config-Helper. Unaufgelöste Coin-Selektoren bleiben unbekannt. Ein Optimizer-Start benötigt weiterhin die normale native Validierung.

Die History-Aktionen (Aktualisieren, Öffnen, Vergleichen und Filtern) stehen in der Werkzeugleiste über der History-Tabelle. Die Sidebar enthält die fünf festen Vast.ai-Navigationspunkte.

Öffne **Vast.ai → Performance History** in der vorhandenen Sidebar. Die API speichert ungefähr alle 60 Sekunden lokale Job-Snapshots, auch ohne geöffneten Browser. Die private SQLite-Datenbank liegt unter `data/vast/performance.sqlite3`; beim Entfernen eines Queue-Jobs bleibt seine Historie erhalten. Bei gestoppter API pausiert die Aufzeichnung. Nach dem Neustart können noch vorhandene Log-Zähler übernommen werden; fehlende frühere Messungen lassen sich nicht rekonstruieren.

Markiere bis zu vier Zeilen per Klick, Tastatur (Leertaste/Enter) oder Ziehen. **View selected run** öffnet einen einzelnen Lauf, auch ältere unvollständige Einträge. **Same workload only** filtert die gesamte Historie nach der Aufgabe des ersten ausgewählten Laufs. **Compare hardware** ist nur bei identischen verifizierten Fingerabdrücken möglich; die API prüft dies ebenfalls. **Filter this page** durchsucht die geladene Seite nach Config, GPU, Machine ID, Coin oder Exchange. Previous/Next blättern durch ältere Einträge; **Refresh history** lädt neue Messwerte.

Der Fingerabdruck umfasst vorbereitete Config, Daten-Prüfsummen und PB8-Version/Worker-Image. Jobspezifische Pfade, lokaler Benutzername und zugeteilte CPU-Worker werden ausgeschlossen. Seed, Population, Objectives, Bounds, Szenarien und Datenzeiträume gehören weiterhin zur Aufgabenidentität. CPU-Zuteilung, GPU, Speicher und Mietpreis sind getrennte Vergleichsmerkmale. Fehlende oder inkonsistente Eingaben gelten als unverifiziert und werden nicht automatisch zusammengefasst. Gleiche Fingerabdrücke garantieren keinen identischen Cache-Zustand, Ablauf oder Zufallsverlauf.

Die Komplexitätsdaten unterscheiden konfigurierte Coins von exportierten Symbol-Datensätzen einschließlich BTC-Referenzen. Exportierte Kerzen werden anhand der NumPy-Header gezählt, ohne die Arrays zu laden; die tatsächlich vom Optimizer verwendete Kerzenmenge bleibt unbekannt. Nicht lesbare Header führen zu unbekannten Werten statt Schätzungen. Szenarienzahl, Zeitraum, Zeitauflösung, Population, Parameterzahl und Seed bleiben je Lauf erhalten. Vollständige Configs, Zugangsdaten und SSH-Details werden nicht in der Historie gespeichert.

Die Diagramme zeigen Proxy/min und Exact/min relativ zur ersten aufgezeichneten Zählermessung. Durchschnittswerte teilen die gemessene Gesamtarbeit durch die erfasste Zeit, statt Einzelraten ungewichtet zu mitteln. Sinkende Zähler unterbrechen das Intervall. Doppelte oder alte Beobachtungen zählen keine zusätzliche Arbeit; je Minute bleibt die neueste native Zählermessung erhalten. Auslastung behält ihren ursprünglichen Messzeitpunkt; veraltete Werte bleiben unbekannt. Phasen und echte Auslastungsmessungen werden unabhängig von neuen Zählern gespeichert.

Die Anlaufzeit bezeichnet den **ersten beobachteten** Zähler seit Container-Setup, ersatzweise seit Job-Erstellung. Spät beginnende Aufzeichnung kann diese Zeit überschätzen. Exact/USD verwendet Optimizer-Durchsatz und Stundenpreis. Die Kostenschätzung weist Container-Zeit und beobachtete Transfers separat aus; sie ist keine Provider-Rechnung und verteilt keine gemeinsamen Leerlaufkosten zwischen Jobs. Die Zahl vergleichbarer Host-Läufe berücksichtigt gleichen Fingerabdruck, gleiche Machine ID und ein messbares Zählerintervall. Es gibt keinen pauschalen Komplexitätsscore und keine automatisch angemieteten Benchmark-Läufe.


### Config workload comparison

PB8-Queue und Performance History zeigen **Est. coin candles / candidate**. Die Schätzung summiert inklusive Kalendertage × 1.440 ÷ Kerzenintervall × eindeutig gewählte Coins über aktive Trainingsszenarien. Eigene Coin-Auswahl und Ausschlüsse je Szenario werden berücksichtigt; derselbe Coin auf Long und Short zählt einmal. Ohne Suite Mode gilt der Basiszeitraum. Jede ausgewählte Börse zählt separat, auch bei szenariospezifischen Exchange-Listen. Iterationen und Populationsgröße sind keine zusätzlichen Multiplikatoren. Holdout-Validierung, Warm-up, Datenlücken und tatsächlich verarbeitete Kerzen sind nicht enthalten. Unbekannte oder dynamische Eingaben zeigen **—**. Dies schätzt die Datenmenge einer vollständigen Kandidatenbewertung, weder Laufzeit noch Gesamtberechnungen des Runs. Die Queue verwendet den eingefrorenen Snapshot. Für ältere History-Einträge lässt sich die Schätzung nur bei noch vorhandenem Snapshot nachholen.

Zwei bis vier Runs markieren und mit **Compare configs** unterschiedliche Aufgaben vergleichen. **Compare hardware** verlangt weiterhin identische verifizierte Workload-Fingerprints. Proxy/min und Exact/min bleiben getrennt. **Minutes / 1k exact** = 1.000 ÷ gemessene Exact/min; **USD / 1k exact** = 1.000 ÷ gemessene Exact/USD. Dies sind Hochrechnungen aus dem gemessenen Durchsatz ohne Startzeit, Leerlauf und Transfers, keine Prognose der gesamten Mietkosten. Bei null oder unbekanntem Durchsatz erscheint **—**. GPU, CPU-Zuteilung, Worker-Version, Strategie und Sucheinstellungen beeinflussen ebenfalls den Durchsatz; der Config-Vergleich isoliert keine Hardwareleistung.

Eine automatische Batchgröße bleibt auch in der Ausführungskonfiguration leer. Dadurch kann PB8 die tatsächlichen Pakete abstimmen, HSL-Arbeitsspeicher aus dem freien GPU-Speicher zuweisen und internen Fortschritt melden. Für CUDA-HSL bemisst Auto den History-Speicher am tatsächlichen Paketbedarf und freien VRAM. Wenn verfügbar, bleibt der größere Wert aus 1 GiB oder 20 % des gesamten VRAM als Reserve. Die Berechnung erfolgt zwischen abgeschlossenen Replays; bei Speicherdruck bleibt die Zuteilung konservativ, und MPS behält die bisherige Obergrenze. Explizite Batchgrößen und manuell gewählte Mietprofile bleiben fest.

## Optimizer Settings

**Queue Settings** enthält nur den lokalen Autostart, die CPU-Anzahl, CPU-Override und die Auswahl der PBGui-Marktdaten.

Öffne **PB8 Optimize → Vast.ai** über den eigenen Sidebar-Eintrag, unabhängig von Queue. Seine fünf Einstellungsbereiche erscheinen unter der Hauptnavigation:

- **Account**: API-Key, Verbindungstest und Guthaben. Zugangsdaten mit **Save key** speichern.
- **GPU & Offers**: Hardware-Anforderungen, maximaler Stundenpreis, Angebotsvorschau und manuelles Rent. Speichern mit **Save GPU requirements**.
- **Hosts**: bekannte/bevorzugte/funktionierende Hosts und gesperrte Maschinen, mit Statusfilter All/Preferred/Working/Blocked. Host-Aktionen werden direkt gespeichert.
- **Rental & Automation**: maximale Mietdauer, Budgetziel, Aufräumen bei leerer Queue und Stop on stagnation. Speichern mit **Save rental & automation**. Dies sind Vorgaben für zukünftige Mieten/Jobs.
- **Performance History**: aufgezeichnete Runs und Vergleiche gleicher Workloads.

Beim ersten Aufruf von GPU & Offers öffnet sich Account, falls noch kein Key eingerichtet ist. Jedes Formular speichert nur seine eigenen Felder. Ungespeicherte Eingaben anderer Bereiche und Änderungen während des Speicherns bleiben erhalten. Manuelles Rent verwendet die gespeicherten Mietregeln. Laufende Mieten steuerst du über Queue und Job-Log. **Guide** folgt dem aktuellen Bereich; **Queue** in der linken Sidebar führt zur Jobliste zurück.

### Vast API key

1. Auf der [Keys-Seite der Vast-Konsole](https://console.vast.ai/manage-keys/) anmelden und unter **API Keys** auf **+New** klicken.
2. Den Key `PBGui` nennen. Benutzerdefinierte/eingeschränkte Rechte wählen und die folgenden Kategorien aktivieren.
3. **Create** klicken und den einmalig angezeigten Key kopieren.
4. In PBGui **PB8 Optimize → Vast.ai → Account** öffnen. Unter **Vast API key** einfügen, **Save key** und danach **Test connection & refresh balance** klicken.

| Berechtigung | Verwendung in PBGui |
| --- | --- |
| `user_read` | Konto und verfügbares Guthaben |
| `misc` | GPU-Angebote suchen |
| `instance_read` | Instanzstatus und Logs |
| `instance_write` | Mieten, starten, stoppen, löschen und Worker-SSH-Key zuordnen |
| `billing_read` | Tatsächliche Instanzkosten abfragen |

`billing_write`, `user_write`, Machine- und Team-Rechte werden hierfür nicht benötigt. Ein reiner Read-only-Key kann weder mieten noch Instanzen aufräumen. Billing **Read** erlaubt keine Guthabenüberweisungen.

Der Key bleibt mit Besitzerrechten im lokalen PBGui-Credential-Store; er wird nicht auf GPU-Worker oder Bot-Server kopiert. Weder ein manuell hinterlegter SSH-Key noch GitHub-Zugangsdaten sind nötig. PBGui verwaltet die Worker-SSH-Identität selbst. Guthaben separat bei Vast aufladen; PBGui lädt nichts nach.

Ein erfolgreicher Guthabentest bestätigt den Kontozugriff, nicht sämtliche Mietrechte. Bei Berechtigungsfehlern in Angebotssuche, Logs oder Start die passende Kategorie prüfen. Ohne `billing_read` schlägt die Kostenabfrage fehl; mit Berechtigung kann bis zur Buchung durch Vast weiterhin **Pending** stehen. Einen Ersatz-Key zuerst speichern und testen, danach den alten Key bei Vast widerrufen.

Quellen: [Vast-Key-Einrichtung](https://docs.vast.ai/guides/reference/api-keys) und [Berechtigungsreferenz](https://docs.vast.ai/api-reference/permissions).

**Create Vast.ai account** steht direkt unter der Account-Überschrift und verwendet deinen PBGui-Empfehlungslink. Erst ein Klick
öffnet die externe Seite. Das öffentliche, versionierte Image
`ghcr.io/msei99/pbgui-pb8-worker` benötigt weder GitHub-Konto noch Registry-Key.
PBGui prüft vor einer bezahlten Miete den anonymen Zugriff auf den festen Digest.
Das Image enthält Software, keine Nutzerkonfigurationen, Kursdaten oder Keys.

Neue Mieten und Kalibrierungen verwenden den Worker für PB8-Schema v8.6.0 mit
festem Manifest-Digest. Bestehende Mieten behalten ihr gespeichertes Image und
ihre PB8-Revision; eine Änderung des Pins aktualisiert keinen laufenden Container.
Frühere Kalibrierungsergebnisse bleiben lesbar, Profile werden jedoch nicht über
PB8-Revisionen hinweg wiederverwendet. Nach einem Worker-Update aktiviert die
angezeigte PBGui-API-Neustart-Schaltfläche den neuen Pin für anschließend
eingereihte Jobs.

## GPU & Offers

Im Cloud-CPU-Modus **Auto** bestimmt **Min CPU cores** die Mindestleistung der Miete. Trage hier 16 oder 32 ein, wenn diese CPU-Zahl benötigt wird. Die CPU-Zahl einer lokalen Optimizer-Config überschreibt diesen Wert nicht; die Cloud-Ausführung verwendet die gemessene Zuteilung, begrenzt auf die gemietete CPU-Quote. Ältere Jobs mit einer explizit festen CPU-Anforderung behalten diese Anforderung.

PBGui bestimmt das vollstaendige abgestimmte CUDA-Profil, nachdem der gemietete Worker seine tatsaechliche Hardware gemeldet hat. Mit aktiviertem `auto_lean_parallelism` und leeren Groessenfeldern waehlt PBGui 2.048 Kandidaten bis 8 GB VRAM, 4.096 unter 11,5 GB und 8.192 fuer allgemeine Karten ab 11,5 GB. Eine Karte ab 15 GB mit mindestens 500 GB/s Speicherbandbreite und 25 TFLOPS verwendet 16.384; eine Karte ab 20 GB mit mindestens 600 GB/s und 25 TFLOPS verwendet 24.576. Fehlende Leistungsdaten fuehren nie allein wegen des VRAM zu einem groesseren Profil. Exact-Validierungen, Drift-Probes und Drift-Fenster wachsen proportional von 16/8/256 bei 2.048 Kandidaten bis 192/96/3.072 bei 24.576. PBGui berechnet die automatische Candidate-Bar-Grenze aus dem groessten aktiven Szenario einschliesslich des nativen PB8-Optimizer-Warmups und addiert 5 % Arbeitsreserve fuer einen vollstaendigen Dispatch. Explizite und gemessene Profillimits bleiben massgebend. PB8 startet einen CUDA-Thread pro Kandidat. Live-Messungen auf einer RTX 3060 bestimmten das 8.192-Profil fuer 12-GB-Karten; ein echter 41-Coin-Vergleich auf einer RTX 3090 steigerte den Gesamtdurchsatz einer Generation von 40,71 Kandidaten/s bei 12.288 auf 58,09 Kandidaten/s bei 24.576 und verwendete dabei 2,62 GB VRAM. Native PB8-Meldungen zu Dispatch und zeitlichem Replay liefern Zwischenfortschritt, sofern er unterstuetzt wird. PBGui schreibt alle aufgeloesten Werte vor dem Upload in die gepruefte Ausfuehrungskopie. Damit bleibt das Standardverhaeltnis von 128 geprueften Proxy-Kandidaten pro Exact-Validierung erhalten. Der Worker behaelt nur sichere Fallbacks fuer einen eigenstaendigen Start; bei einem PBGui-Vast-Job waehlt er das Profil nicht aus. Deaktiviere die automatische Parallelisierung oder trage Groessenwerte ein, um manuelles Tuning beizubehalten. Quellkonfiguration und vorbereiteter Snapshot bleiben unveraendert. Die GPU-Karte in Queue zeigt die angewandten automatischen Werte. Bei einer Ersatz-GPU wird vor dem Upload ein neues Hardwareprofil erzeugt, damit keine Einstellung der vorherigen Karte weiterverwendet wird.

Die automatische Populationswahl bleibt aktiv, wenn `validate_per_generation`, `drift_probes` oder `drift_window` ausdrücklich gesetzt sind, auch wenn ein AI Loop Werte aus einer vorherigen Ausführung übernimmt. PBGui wählt die Population anhand der aktuellen Hardware oder des gewählten Profils und erhält diese Prüfeinstellungen. Damit fällt eine automatische Population zwischen Runden nicht unbemerkt auf 1.024 Kandidaten zurück. Explizite Populations-, Batch- und Dispatch-Größen, deaktivierte automatische Parallelisierung und der Schutz kurzer Läufe behalten ihr bisheriges Verhalten.

Für einen neuen Vast-GPU-Optimizer-Job lässt du `optimize.gpu.population_size`, `batch_size` und `max_dispatch_candidate_bars` mit aktiviertem `auto_lean_parallelism` leer. PBGui wählt dann nach der Miete anhand der tatsächlich gemessenen GPU ein abgestimmtes Profil. Diese Felder sind weder für Save noch für Save & Queue Pflichtfelder. Für manuelles Tuning trägst du eigene Werte ein. **Apply measured suggestion** setzt alle drei Werte nur bei einem passenden ausgewählten Angebot und ändert keinen Job ungefragt; der Angebotsvergleich bleibt bis zur Laufzeitprüfung vorläufig. Die Dispatch-Vorschau erscheint bei expliziten Werten. Ein echter Optimizer-Lauf führt keinen vorgeschalteten Tuning-Test aus.

Öffne die PB8-Config und wähle **Run on → Vast.ai GPU**. Unter **GPU optimization → Population & dispatch** lässt du die drei Grössenfelder für die automatische Wahl nach der Miete leer oder trägst vor **Save & Queue** manuelle Werte ein. Bei diesen drei Feldern führt **−** von 1 zu Auto zurück und **+** von Auto zu 1. Explizite Config-Werte bleiben für diesen Queue-Job fest.

Nach Auswahl eines Angebots zeigt **GPU & Offers** jeden vorbereiteten Queue-Job mit Population, Batchgröße und Arbeitslimit, die Auto für diesen Job und diese Karte berechnet. Das Arbeitslimit wird in Milliarden Candidate-Bars angezeigt und eingegeben; PBGui speichert die exakte Ganzzahl. Für jeden Auto-Job kannst du Auto, eine mitgelieferte Messung für exakt diese Arbeitslast und GPU/VRAM-Variante oder eigene Werte wählen. Messungen mit anderem Power-Limit werden als vorläufig gekennzeichnet. Angebot und beworbenes Power-Limit sind noch keine verifizierten Werte der gemieteten Karte. Explizite Größenwerte in der gespeicherten Job-Config bleiben maßgebend. Manuelles Rent speichert die Wahl pro Job; bis zum Start des ersten Jobs ist sie unter **Rental & Automation** oder über **GPU profile** auf der Queue-Karte änderbar. Später ergänzte Jobs verwenden Auto. Es findet kein Optimizer-Vortest statt.

Manuelles **Rent** verwendet GPU-Typ, Hardware, Disk-Größe, Verifizierungsstatus und angezeigten Preis des ausgewählten Angebots. Nachträgliche Änderungen der Suchfilter ersetzen dessen Eigenschaften nicht. Mietdauer und Budget stammen weiterhin aus den Miet-Einstellungen; Verfügbarkeit und Grenzen werden vor der Miete erneut geprüft.
Die GPU-Spalte zeigt vor der Miete auch das von Vast angegebene Power-Limit oder **not reported**, falls die Angabe fehlt. Dieser Angebotswert ist keine Live-Messung; das tatsächlich gesetzte Limit wird während des Betriebs an der gemieteten GPU überprüft.
Abgeschlossene Performance-Testprofile speichern auch das gemessene konfigurierte Power-Limit. Bei einer echten Miete bevorzugt PBGui ein exaktes Profil und nimmt andernfalls das Profil mit dem nächstliegenden Power-Limit für dieselbe Laufzeit-GPU und exakt dieselbe VRAM-Variante. Mod-Karten mit abweichendem VRAM werden nicht vermischt.

Die Auswahl eines Angebots zeigt neben **Rent** auch die Abdeckung durch GPU-Leistungsprofile. PBGui unterscheidet **Local test**, eine versionierte, mit PBGui ausgelieferte **PBGui reference** und den bisherigen konservativen Standard. Die Zuordnung aus den Marktplatzdaten ist vorläufig. Nach der Miete prüft der Worker GPU-Name, exakten VRAM in MiB, Compute Capability und Gerätekennung direkt zur Laufzeit; gleich benannte Karten mit abweichendem VRAM bleiben getrennte Varianten.
Abgeschlossene Messwerte und **Use completed test profile** erscheinen hier nur, wenn das ausgewählte Angebot denselben beworbenen GPU-Namen und VRAM wie die getestete Karte hat. Wähle ein passendes Angebot, um dessen Ergebnis zu sehen; in Queue bleiben alle früheren Ergebnisse unabhängig von der Angebotsauswahl erhalten.

**Run performance test** nutzt PBGui's versionierten EMA-Anchor-Vergleichs-Workload: BTC, ETH und SOL auf Binance im Jahr 2024, mit festem Seed und Objective. Normale Optimizer-Jobs werden nie automatisch getestet. Die getrennte, ausdrücklich bestätigte Tuning-Aktion am Queue-Job nutzt genau dessen eingefrorene vorbereitete Eingabe, ohne den ursprünglichen Job zu ändern oder zu starten. Erst nach der Bestätigung bereitet PBGui lokale Marktdaten auf und friert sie ein; vor der Miete wird das gewählte Angebot nochmals geprüft. Das neue Protokoll beginnt bei 4.096 und 8.192 Kandidaten und testet danach 12.288, 16.384 und weitere 4.096er-Schritte, solange die Skalierung lohnt. Mindestens 10 % Gewinn führt zur nächsten Stufe; ein kleinerer positiver Gewinn behält die neue Population, eine Verschlechterung die vorherige. Die prognostizierte VRAM-Reserve von 15 %, die Mietfrist und die Sicherheitsgrenze von 131.072 gelten weiter. Nach dem Test wird die isolierte Miete gelöscht.
Das Ergebnis zeigt Kandidatenrate, Messfenster abgeschlossener Generationen, GPU-Proxy-Zeit und – sofern PB8 sie liefert – wirksame Dispatch-Größe und -Anzahl. Protokoll 3 akzeptiert eine Population nur, wenn PB8 den vollständigen angeforderten Batch als einen Dispatch bestätigt. Ein begrenzter Fall kann keine wiederverwendbare Empfehlung werden. Die gesamte Fall-Laufzeit ist nicht zwingend das Messfenster der Rate. Ältere Trailing-Martingale-Ergebnisse aus Protokoll 2 bleiben sichtbar und nutzbar, sind aber als Legacy-Evidenz markiert; ihre Rate aus dem seltenen Optimizer-Log kann nur eine protokollierte Generation abbilden. EMA- und Trailing-Martingale-Werte sind nicht direkt vergleichbar. **Use completed test profile** übernimmt ein Ergebnis nur für die exakt zur Laufzeit verifizierte GPU-Variante und das gemessene Power-Limit; mitgelieferte Referenzen bleiben unverändert. Wiederholungen erhalten ältere Ergebnisse. Der veröffentlichte Kalibrierungs-Worker ist für neue Tests per unveränderlichem Digest festgelegt.

**Reference workload** bietet Small (3 Coins/Binance/ein Szenario 2024), Medium (10 Coins/zwei Börsen/zwei Szenarien) und Large (41 Coins/zwei Börsen/vier Szenarien 2024). Mit **Adjust test search** lassen sich Startpopulation, Schrittweite, Obergrenze, Mindestgewinn und Timeout pro Fall vor der Bestätigung ändern. Das unveränderte Small-Preset verwendet weiterhin den veröffentlichten Protokoll-3-Test. Der veröffentlichte und gepinnte Protokoll-4-Worker ermöglicht auch die anpassbaren Tests; bei einem Versionskonflikt mietet PBGui keine GPU. Wartende Tests nutzen derzeit nur die feste Small-Referenz. Protokoll 4 misst pro Population mindestens eine vollständige GPU-Generation und verwirft Fälle, bei denen ein Szenario die angeforderte Population auf mehrere Dispatches aufteilen musste. Die Empfehlung ist der beste validierte Schritt unter der gewählten Stoppregel, kein universelles Optimum. Population und Batch sind gleich; das gespeicherte Arbeitslimit entspricht den größten gemessenen Candidate-Bars des gewählten Schritts und teilt größere echte Workloads auf. Der exakte Workload-Fingerprint verhindert, dass Messraten auf fremde Konfigurationen übertragen werden.

Referenz-Workload und Testsuche bleiben bei einer normalen Miete verborgen. Erst **Performance test…** öffnet diese Optionen; danach bestätigst du **Run performance test** oder aktivierst einen wartenden Test.

Bei einem bereits vorbereiteten, inaktiven PB8-GPU-Queue-Job erstellt **Tune GPU with this frozen input** erst nach Auswahl eines Angebots und ausdrücklicher Mietbestätigung eine getrennte Testkopie. Sie verwendet die unveränderlichen vorbereiteten Dateien, bereitet die Daten nicht erneut auf und startet oder verändert den ursprünglichen Optimizer-Job nicht. Das Messergebnis steht beim Test-Queue-Job. Seine Übernahme speichert ein lokales Profil für genau diesen Workload; der ursprüngliche Queue-Snapshot wird nicht stillschweigend umgeschrieben. Normale Queue-Jobs führen nie automatisch einen Tuning-Test aus.

Die Eingabeaufbereitung beginnt erst nach dieser Bestätigung und erscheint in Queue als vorbereitende Kalibrierung mit Kopier- und Komprimierungsfortschritt. Eine kostenpflichtige Miete startet erst nach erfolgreicher Vorbereitung und erneuter Prüfung des ausgewählten Angebots. Eine deaktivierte Aktion nennt ihren Grund deutlich direkt bei den Knöpfen. Eine aktivierte automatische GPU-Planung wird als Teil des bestätigten Tests pausiert, statt eine ansonsten freie Miete zu blockieren; eine aktive Miete, eine andere Kalibrierung oder fehlende Mietüberwachung sperren die Aktion weiterhin.

Die GPU-Angebotssuche bietet zusätzlich ein Mindest-Power-Limit laut Vast (W) und eine Mindest-Zuverlässigkeit des Hosts (%). **Test when matching GPU is available** nutzt die gespeicherten Filter, die gewählte Mietdauer und das Budget nach einer gesonderten ausdrücklichen Freigabe. Der Auftrag wartet bis **Cancel waiting test** – bei Bedarf unbegrenzt; das Warten allein mietet nichts und kostet nichts. Bei einem Treffer prüft PBGui unmittelbar vor einem Mietversuch nochmals Angebotskennung, Preis und alle eingefrorenen Grenzen. Lehnt Vast ein veraltetes Angebot ab und bestätigt unabhängig, dass keine Instanz entstanden ist, sucht PBGui weiter. Solange der Ausgang unklar ist, wird kein weiterer Mietversuch gestartet. Die erste bestätigte Miete beendet die Wartesuche. Unter GPU & Offers zeigt eine kompakte Statuskarte die eingefrorenen Suchgrenzen und die aktuelle Phase, auch wenn eine passende GPU gefunden wurde und der Test startet. Gespeicherte Mietlimits und GPU-Anforderungen sind darunter einklappbar und bei Bedarf weiterhin sichtbar. Das tatsächliche GPU-Power-Limit wird erst nach der Miete gemessen; liegt es unter dem freigegebenen Mindestwert, stoppt der Test und die Miete wird aufgeräumt, statt still eine andere Karte zu testen. Ein automatischer GPU-Scheduler oder eine aktive Miete kann nicht parallel zu dieser Wartesuche laufen.

Jede Kalibrierungs-Population bekommt die von PBGui bereitgestellten Markt- und Erstkerzen-Caches in ihrem eigenen Arbeitsverzeichnis. Fehlen Metadaten oder sind sie abgelaufen, stoppt der Test statt live eine Börse abzufragen. Sofortige und wartende Tests benötigen den inzwischen veröffentlichten und per unveränderlichem Digest festgelegten Kalibrierungs-Worker für Protokoll 3. PBGui prüft diesen Pin vor dem Provider-Zugriff, statt einen gewöhnlichen Optimizer-Lauf als Kalibrierung zu werten.

Im Editor nur **Execution → Vast.ai GPU** oder **Local** wählen.
Unter **Queue → GPU & Offers** GPU-Typ, maximalen Stundenpreis,
Mindestwerte für VRAM/RAM/CPU, Disk-Größe und verifizierte Hosts festlegen.
**Preview available GPUs** dient zur Vorschau: Ein Klick auf eine Zeile übernimmt
nur den Typ, keine Angebots-ID. **Save GPU requirements** speichert die Vorgaben.
Ein leerer Typ erlaubt jede GPU, welche die übrigen Anforderungen erfüllt.
Die Suche akzeptiert Teilbegriffe unabhängig von Groß-/Kleinschreibung: `3090`
findet `RTX 3090`; Leerzeichen, Unterstriche und Bindestriche sind austauschbar.
Existiert der vollständige Modellname in Vasts Modellliste, hat er Vorrang.
Gespeicherte Teilbegriffe funktionieren auch beim Queue-Start.

Die Vorschau zeigt CPU-Modell/Zuteilung, GPU-Speicherbandbreite, maximale Mietdauer
und Kompatibilität zusätzlich zu Preis, Transferkosten, Netzwerk, Standort und
Zuverlässigkeit. **Details** klappt PCIe-Generation/Lanes/Bandbreite sowie
Datenträgermodell und Lesegeschwindigkeit auf, ohne einen GPU-Typ auszuwählen.
Fehlende Angaben erscheinen als **Unknown**. Fehlende oder ungültige numerische
Metriken erscheinen ebenfalls als **Unknown**, ohne die Anzeige abzubrechen.
Der Worker benötigt einen Treiber mit CUDA 13 oder neuer und eine GPU mit
Compute Capability ab 7.5. Unbekannte Werte, Tesla P40 und V100 sowie Angebote
mit zu kurzer Mietdauer werden standardmäßig ausgeblendet.
**Show incompatible hosts** zeigt sie mit Begründung; geänderte Filter mit
**Preview available GPUs** anwenden. Kompatibilität ist eine Prüfung der
Marktplatzangaben, kein Benchmark oder Leistungsversprechen. Die Verfügbarkeit
gilt zum Suchzeitpunkt und wird beim Start erneut geprüft.
Die Einheiten folgen der [Vast-Angebots-API](https://docs.vast.ai/api-reference/search/search-offers).

Beim Klick auf **Start** in der Jobzeile sucht PBGui aktuelle Angebote und wählt den
niedrigsten Stundenpreis unter passenden Single-GPU-Hosts mit CUDA 13.
Die CPU-Mindestzuteilung wird bei Bedarf für die wartenden Jobs angehoben.
Typ und Grenzen werden nicht stillschweigend gelockert. Ohne passendes Angebot
startet keine Miete; später erneut versuchen oder die Anforderungen ändern.
Verschwindet ein Angebot zwischen Suche und Bereitstellung, kann der Start
weiterhin scheitern. PBGui erzeugt keine nicht freigegebene Ersatzmiete.
Der Stundenpreis enthält Disk; Transfers kosten zusätzlich. Der Worker prüft die
tatsächliche CPU-Quote. Gespeicherte Vorgaben gelten für die nächste Miete.
Mit **Min TFLOPS** wird die vom Provider angegebene Mindest-GPU-Rechenleistung
gefordert; `0` lässt die Rechenleistung offen. Die Vorgabe gilt sowohl für die
Vorschau als auch für die endgültige Angebotsauswahl vor einer Miete.

**Save & Queue** speichert die aktuelle Konfiguration und erstellt sofort eine
Cloud-Queue-Zeile mit dem Status **Preparing input**. Der feste Eingabestand wird
anschließend im Hintergrund kopiert und komprimiert; vor dem Status **queued**
kann keine GPU gemietet werden. Die Zeile zeigt kopierte Eingabe-MB, die Anzahl
fertiger Dateien und einen Fortschrittsbalken; die abschließende Komprimierung
erscheint als unbestimmte Phase. **Queue Selected** beachtet ebenfalls das gespeicherte Ziel. Lokale
Konfigurationen bleiben im bisherigen lokalen Ablauf. Cloud-Jobs erscheinen als
gemeinsamen Tabelle unter **Queue**, erkennbar an der Spalte **Execution**.

Aktuell unterstützt: frische Multi-Coin-Läufe mit `ema_anchor` oder
`trailing_martingale`, Binance, Bybit, Bitget, OKX, Hyperliquid, KuCoin und Szenarien mit eigenen Coins, Börsen, Zeiträumen und unterstützten GPU-Parameter-Overrides. HSL, separate Coin-Override-Pakete,
BTC-Collateral und Successive Halving werden vor der Miete abgewiesen.
Pareto-Seeds werden nicht übernommen. `gain_strategy_eq` wird vom festen
GPU-Backend nicht unterstützt. Gegebenenfalls bewusst ein unterstütztes Ziel
wie `adg_strategy_eq` im Editor auswählen; PBGui ändert das Ziel nicht heimlich.
Die vorhandene Historie des Coins und der BTC-Referenz wird inklusive Warmup
übernommen. Fehlende Daten zuvor über Market Data laden.

### Bekannte, funktionierende und bevorzugte Hosts

In **GPU & Offers** tragen passende Suchergebnisse direkt neben dem GPU-Namen gut sichtbare Kennzeichen **Rented before** und **Real opt run**. PBGui gleicht gespeichertes GPU-Modell und Vast Machine ID ab; ein anderes Modell auf derselben Maschine wird nicht markiert. In der Standortzeile stehen die Anzahlen der Mieten und Läufe. Ein manuelles **Mark working** wird getrennt angezeigt und erzeugt keines dieser Kennzeichen. Performance-Tests und beim Image-Download hängende Mieten zählen nicht als echte Optimizer-Läufe. Die Kennzeichen beschreiben die lokale bisherige Nutzung und garantieren keinen Erfolg bei der nächsten Miete.

Mit **Prefer host** in den Angebotsdetails, in der Host-Karte einer Miete oder unter **Hosts** bevorzugst du einen Rechner. Bevorzugte Maschinen erscheinen zuerst und werden innerhalb dieser Gruppe nach Preis ausgewählt. PBGui sucht diese Maschinen zusätzlich gezielt, auch wenn sie nicht auf der ersten Seite der günstigsten Angebote stehen. Hardware-Anforderungen, Preisgrenze, Laufzeit und Budgetprüfung gelten weiterhin. Qualifiziert sich kein bevorzugter Rechner, bleiben andere passende Angebote verfügbar. Manuelles **Rent** mietet weiterhin exakt das ausgewählte Angebot. Eine Sperre hat immer Vorrang.

Präferenzen und manuelle Working-Markierungen bleiben nach Neuladen und API-Neustart erhalten. **Remove preference** und **Clear working mark** heben deine Markierungen auf; nachgewiesene historische Ergebnisse bleiben sichtbar. Alte Mieten ohne gespeicherte Machine ID können nicht anhand des GPU-Namens zugeordnet werden. Bei einer noch existierenden Miete ermittelt eine Host-Aktion die ID über Vast; andernfalls kannst du die bekannte Machine ID manuell eintragen. Die Mietüberwachung speichert künftig die Rechner-ID automatisch. Die Markierungen ändern oder beenden keine laufende Miete.

### Unzuverlässige Hosts sperren

Mit **Block host** neben einem Angebot, unter Hosts oder in der **Host**-Karte des Optimizer-Logs sperrst du einen Rechner. PBGui speichert dessen dauerhafte Vast **Machine ID**. Auch neue Angebote desselben Rechners werden damit aus der Vorschau sowie aus zukünftigen manuellen und automatischen Mieten ausgeschlossen. Eine laufende Miete bleibt bestehen; beende sie bei Bedarf separat mit **End rental**.

Unter **Hosts** mit dem Filter **Blocked** kannst du die IDs ansehen, eine bekannte Vast Machine ID manuell sperren und mit **Unblock host** wieder freigeben. Die Sperren bleiben nach Neuladen und API-Neustart erhalten. Bei älteren Mieten ermittelt PBGui die Machine ID beim Klick auf Block host anhand der zugehörigen Vast-Instanz. Ist diese nicht mehr verfügbar, kannst du die ID manuell eintragen. Angebote ohne gültige Machine ID werden in der Marktvorschau immer ausgeblendet und können nicht gemietet werden, weil PBGui ihren Host nicht zuordnen kann.

## Prüfung der GPU-Konfiguration

**Execution → Vast.ai GPU** startet automatisch die Prüfung gegen das feste
Worker-Image, unabhängig vom lokalen GPU-Backend. Änderungen lösen eine neue
Prüfung aus. Fehlerhafte Scoring-/Limit-Zeilen und zugeordnete Felder werden rot
markiert; das Prüffeld nennt Feldpfade und Gründe. Neue Metrik-Auswahlen sind auf
das Cloud-Profil beschränkt. Bestehende Werte werden niemals automatisch ersetzt.

**Save & Queue** ist während der Prüfung und bei Fehlern gesperrt. Ansonsten
gültige Konfigurationsentwürfe können weiterhin normal gespeichert werden.
Vor dem Einreihen wird die aktuell erfasste Konfiguration nochmals geprüft.
Serverseitig gelten dieselben Regeln vor jedem Datenexport, auch bei Queue Selected
oder externen API-Aufrufen. Geprüft werden Profilgrenzen, Metriken, Ziele,
Penalty-Werte/Bereiche, Szenario-Bezüge und Reducer sowie GPU-Größen und Bounds.
Die Regeln sind an Image-Digest und PB8-Revision gebunden; für unbekannte Images
werden die alten Regeln nicht übernommen. Datenverfügbarkeit/Export und native
Runtime-/Geräteprüfungen folgen zusätzlich. Eine erfolgreiche Konfigurationsprüfung
garantiert deshalb noch keinen erfolgreichen GPU-Lauf.

### Richtungsprüfung vor der Anmietung

Beim aktuellen Worker (`00ce7d0`, verglichen über den vollständigen Image-Digest
und die Revision) prüft PBGui die Long-/Short-Aktivierung im Editor und vor dem
Export. Eingefrorene Queue-Eingaben einschließlich Requeue und Kalibrierungen werden
vor der Metadatenvorbereitung, einer neuen Miete und einer Zuweisung an diesen Worker
erneut geprüft. Eindeutig inkompatible wartende Optimierungen werden mit Job/Szenario,
Feldpfad und Korrekturwegen als fehlgeschlagen markiert; nach der Korrektur erneut
vorbereiten. Nicht lesbare Eingaben bleiben mit Begründung wartend. Ein fehlerhafter
Performance-Test-Watch endet sichtbar, statt wiederholt Angebote abzufragen.
Unterstützte ältere Mieten behalten ihr bisheriges Zuweisungsverhalten; laufende
Jobs bleiben unberührt.

Die Prüfung berücksichtigt Fixed-Parameter-Selektoren, die Fixierung deaktivierter
Seiten-Bounds, Quantisierung/Rundung der Startwerte sowie Runtime- und Szenario-Pins
in Worker-Reihenfolge. Positive Szenario-Exposure allein aktiviert Short nicht
zwangsläufig: Auch Positionen und Approved-Coins müssen es erlauben. Eine auf null
fixierte Exposure-Bound kann insbesondere die Positions-Bounds dieser Seite auf
null fixieren. PBGui ändert die Konfiguration nicht automatisch. Für nur Long bleibt
Short im effektiven Suchraum und den Szenarien deaktiviert. Für Long + Short müssen
Coins freigegeben sowie effektive Exposure strikt positiv und Positionen für das
Dataset gültig sein.

Die frühe Prüfung verlangt mindestens eine aktive Seite in der materialisierten
Basis und jedem Szenario. Dafür gelten die Approved-Coins der Basis plus ausdrückliche
Konfigurations-Overrides. Die Szenario-Coin-Auswahl gilt erst im späteren Dataset-Kontext.
Jedes Szenario erhält weiterhin eine eigene Richtungsprüfung. Einzelcoin-Szenarien
dürfen unterschiedliche, jeweils nicht leere Seitenmengen aktivieren; Mehrcoin-Suites
brauchen eine gemeinsame Topologie. Prüfungen, die von der noch unbekannten vorbereiteten
Coin-Anzahl abhängen, werden ohne vorläufige Warnung oder Queue-Sperre zurückgestellt.
Die abschließenden datenabhängigen Prüfungen bleiben beim Worker.

Richtungsfehler erklären die effektiven WE-/Positionsgrenzen und wie die Seite dauerhaft an oder aus bleibt. Die betroffenen Zeilen unter **Bounds long/short** der Basiskonfiguration werden rot umrandet; gültige benachbarte Grenzen bleiben unmarkiert. Nach der Korrektur verschwindet die Umrandung automatisch.

Diese Vorprüfung deckt Richtungsregeln ab, nicht alle GPU-Voraussetzungen (etwa HSL,
Metriken oder den Exposure-Enforcer). Nicht leere Fine-Tune-Anchor-Pläne werden in
diesem Cloud-Profil nicht unterstützt. Ein historischer Traceback-Pfad wie
`/opt/passivbot` oder seine Zeilennummer bestimmt weder Image noch Ausführungsort.
Ohne Originalkonfiguration und Miet-Intent lässt sich der historische FET-Fehler
nicht rekonstruieren.

## Einen vorbereiteten Optimizer starten

Unter **PBv8 → Optimize → Queue** beim vorbereiteten Cloud-Job **▶ Start** oder **Open log → Start** wählen. Die Prüfung nennt genau diesen eingefrorenen Job, Börsen/Zeitraum, Iterationen, GPU-Anforderungen, maximalen Stundenpreis, Budget, Stunden und Stagnationsregel. **Start job** genehmigt eine GPU-Miete für diesen Job und deren automatische Bereinigung danach. **Cancel** mietet und startet nichts.

Das funktioniert auch mit bereits von einer KI-Anfrage vorbereiteten Eingaben; ein KI-Chat oder Modellaufruf ist nicht erforderlich. Die gemeinsame Queue kann pausiert bleiben. Andere Jobs und globales **Auto rent & start** bleiben unverändert. Ein späteres Pause/End oder Änderungen an Eingabe, Konto oder gespeicherten Limits machen eine offene Prüfung ungültig. Erneut Start wählen, um aktuelle Werte zu prüfen. Prüfungen verfallen nach 15 Minuten. Eine wiederholte Bestätigung derselben Prüfung mietet keine zweite GPU. Bestehende Kapazitäts- und Bereinigungsprüfungen gelten weiterhin; eine vorhandene Miete wird nicht automatisch beendet.

## GPU-Pool und gemeinsame Mieten

Unter **Rental & Automation** lässt sich **Max concurrent GPUs** einstellen (Standard **1**, maximal **16**). Damit nicht jeder Queue-Job von Hand gestartet werden muss, **Auto rent & start** auf **On** stellen und speichern. Die Bestätigung genehmigt ausdrücklich die Budgetziele pro Miete und für alle gleichzeitigen Mieten. Danach reicht **Save & Queue**: Sobald die Eingabevorbereitung fertig ist, mietet PBGui bis zum gespeicherten Limit und startet pro GPU einen Optimizer. Passende freie GPUs werden zuerst wiederverwendet. Aufbauende und noch nicht nachweislich gelöschte Mieten zählen zum Limit. **Auto rent & start** funktioniert auch mit Limit 1. **Start** in einer Jobzeile prüft unabhängig von Auto rent nur diesen ausgewählten Job. Ein weiterer Job genehmigt keine manuelle Miete. Fuer eine weitere ausdrueckliche Miete waehrend laufender Jobs unter **GPU & Offers** ein anderes Angebot auswaehlen und **Rent** klicken. Die reservierte GPU auf ihrer eigenen Queue-Karte mit **Start queue** starten; jeweils nur eine manuelle Reservierung kann auf diesen Start warten.

Stunden, Budget und Leerlaufregel gelten **pro GPU-Miete**. Die Einstellungen zeigen die Summe der gleichzeitig geltenden Budgetziele. Dies ist kein Gesamtbudget über die Laufzeit des Pools: Solange der Pool aktiv ist und vorbereitete Jobs warten, kann er nach Ende einer Miete Ersatz-GPUs mieten. Neue Angebote müssen die genehmigten Anforderungen und Host-Sperren erfüllen. Ohne passendes Angebot zeigt die Queue den Grund und versucht es automatisch erneut.

**Pause queue** verhindert neue Zuteilungen und Mieten; laufende Jobs und Leerlaufbereinigung bleiben aktiv. Ein pausierter Pool wird oberhalb der Queue deutlich angezeigt; dort setzt **Resume auto start** den autorisierten Pool für wartende Jobs fort. Werden automatische Einstellungen während der Pause gespeichert, ändern sich die Limits, ohne die Queue fortzusetzen. Jede aktive GPU erscheint in der Queue als kompakte Karte mit Instanz, Job, Phase und laufendem Upload- oder Optimizer-Fortschritt. Beim Upload werden die gemessene Rate und, sofern verfügbar, deren Sättigung gegenüber der vom Provider angegebenen Host-Download-Bandbreite gezeigt. Die Mietaktionen gelten jeweils nur für diese Karte. **Replace GPU** beendet nur diese Miete und lässt die automatische Planung aktiv; PBGui wartet auf die bestätigte Löschung beim Provider, bevor die Pool-Kapazität ersetzt wird. Eingaben ohne Optimizer-Ergebnis werden automatisch wieder in die Queue gestellt. Bereits vorhandene Ergebnisse bleiben erhalten und müssen ausdrücklich mit Requeue neu gestartet werden. Wird die Automatik über die Einstellung ausgeschaltet, pausiert die Zuteilung und es entstehen keine neuen Mieten; eine laufende Miete wird dabei nicht beendet. Ein niedriger gespeichertes Limit beendet ebenfalls keine bestehende Miete. Der Scheduler wird nach einem API-Neustart wiederhergestellt. Logs, Deadline und Budget eines Jobs gehören immer zu seiner eigenen GPU.

Benötigt ein später hinzugefügter Job mehr Transferreserve, kann ein Worker mit aktuellem Budget-Control-Guard ungenutzte Mietzeit innerhalb desselben genehmigten Budgets in Transferreserve umschichten. PBGui startet den Job erst nach Bestätigung der verkürzten Deadline durch den Worker. Während einer ausstehenden Anpassung greift keine Leerlaufbereinigung. Bei älteren Guards oder unzureichendem Restbudget zeigt PBGui einen Hinweis zur manuellen Anpassung von **Transfer reserve/Budget**. Unbestätigte Reserven werden nicht ausgegeben und das Budget wird nicht automatisch erhöht.

Im KI-Chat kannst du für einen einzelnen normalen PB8- oder PB9-Optimizer die Mietdauer, das Budget und den maximalen Stundenpreis vorgeben. Zum Beispiel „Nur für diesen Lauf maximal 5 Stunden“. Prüfe die wirksamen Grenzen in der Startfreigabe. Die Mietdauer zählt ab bestätigter GPU-Übergabe oder Anmietung. Die Einrichtung gehört zur Laufzeit. Die gespeicherten Vorgaben und **Max concurrent GPUs** bleiben unverändert.

Unter **Rental & Automation** maximale Stunden, Budgetziel und Leerlaufregel zusammen mit den GPU-Anforderungen speichern. Gemeinsame Mieten über **Auto rent & start** oder **Start queue** einer ausdrücklich gemieteten GPU richten verifiziertes SSH ein und bearbeiten passende Queue-Jobs nacheinander auf dieser GPU. Ergebnisse werden vor dem nächsten Start lokal gesichert und importiert. Die CPU-Parallelität kommt aus der jeweiligen Optimizer-Konfiguration. **Start** in einer Jobzeile verwendet dagegen die Einzeljob-Prüfung oben und beendet die eigene Miete nach diesem Job.

Auch später hinzugefügte passende Jobs verwenden denselben Worker. Kursdaten
werden anhand ihrer Prüfsummen zwischengespeichert; nur fehlende oder geänderte
Dateien werden erneut übertragen. Jeder Job besitzt eigene Eingabe- und
Ergebnisverzeichnisse. Jobs mit zu hohem CPU-Bedarf oder unzureichender
Transferreserve bleiben mit Begründung wartend.

Mietfrist und Budget gelten für die gesamte Miete und werden durch Folgeläufe
nicht zurückgesetzt. Ersatzmieten erfolgen nur mit ausdrücklich gestartetem automatischem Pool. Budget oberhalb der
maximalen Mietkosten steht für weitere Job-Transfers zur Verfügung.

## Anzeige und Steuerung

Das Log ist ein nicht modales Begleitfenster; die Seite dahinter bleibt bedienbar. Bei der Rückkehr über den Browserverlauf wird die Cloud-Queue erneut geprüft und Polling fortgesetzt. Öffnen oder Schließen eines Logs hat Vorrang vor einer ausstehenden Wiederherstellung.

Unter **Open log** bleiben Queue-/Laufaktionen oberhalb aller Karten. Rental/Hardware und Run Details bilden die obere Reihe, Utilization/Throughput und Convergence/Stagnation die untere (eine Spalte unter 640 px Fensterbreite). Gruppen starten eingeklappt und behalten ihren Zustand bei Polling. Aufgeklappte Inhalte verschieben das Log automatisch nach unten; beim Einklappen erhält das Log den Platz zurück. Die Trennleiste ist nicht verschiebbar. Bei wenig Platz scrollt der Detailbereich gemeinsam statt jeder Gruppe separat. Hardware, Budget-/Deadline-Eingaben, Durchsatzzähler und Konvergenzsamples bleiben verfügbar. GPU-Auslastung behält ihre Aktualitätsregeln; der Durchsatz zeigt das Alter seines gemessenen Intervalls. Fehler und Überwachungshinweise bleiben außerhalb geschlossener Gruppen sichtbar. Browser-Reload stellt das noch verfügbare ausgewählte Queue-Log und Layout in diesem Tab wieder her. **Reset to default** stellt die zentrierte Standardgröße wieder her und klappt alle Detailgruppen ein; das ausgewählte Log und ungespeicherte Mieteingaben bleiben erhalten.

Der Worker zeigt Mietstatus, Stundenpreis, Frist und Leerlauf-Löschzeit. Die
Jobanzeige unterscheidet exakte Auswertungen und GPU-Vorselektionen. Paretos und
Logs werden ungefähr jede Minute gesichert. **Open last downloaded log** öffnet
den gemeinsamen Logviewer. Fertige Ergebnisse inklusive Sweep-Metadaten werden
in PB8 Results/Paretos importiert; der genaue lokale Pfad wird angezeigt.

- **Stop & collect** beendet den gewählten Job und sichert Ergebnisse. Bei aktiver
  Queue kann danach der nächste Job dieselbe GPU verwenden.
- **Pause queue** verhindert Folgestarts; der aktuelle Lauf geht weiter.
- **Start queue** auf der Karte einer reservierten GPU gibt nur diese manuelle Reservierung für die Abarbeitung frei.
- **End rental** auf einer manuellen GPU-Karte beendet/sichert deren aktiven Job und löscht diesen Worker. Die globale Aktion **End all rentals** wird bei mehreren manuellen GPUs angezeigt und muss bestaetigt werden.
- **Replace GPU** auf einer automatisch verwalteten Karte beendet nur diese Miete. Die Pool-Planung bleibt aktiv und stellt die Kapazität nach bestätigter Bereinigung wieder her.
- **Resume supervision** stellt die Überwachung derselben Miete nach einem
  Controller-/Host-Ausfall wieder her, ohne eine Ersatzinstanz zu mieten.

Ohne passende Arbeit bleibt die Instanz standardmässig bis zum Ende der Mietfrist
erhalten, damit hochgeladene Daten und der Worker-Cache für Folgeläufe verfügbar
bleiben. Sofortige Bereinigung sowie 5 Minuten, 30 Minuten oder 1 Stunde Leerlauf
bleiben auswählbar. Mit **Custom** unter **When idle** lässt sich eine eigene Leerlaufzeit in Minuten eingeben (auf ganze Sekunden gerundet). Eine frühere Mietfrist beendet die Miete weiterhin. Die GPU-Karte zeigt die aktive Regel und verbleibende Zeit.
Neue passende Jobs heben einen laufenden Countdown auf. Auch eine
pausierte Queue unterliegt dieser Leerlaufregel. GPU-Karten zeigen auch nach dem Neuladen **Ending rental** oder **Deletion pending** sowie Fehler bei der Provider-Bereinigung. **Retry cleanup** wiederholt den bestehenden Beendigungsauftrag ohne neue Mietfreigabe; ein bereits freigegebener automatischer Ersatz bleibt freigegeben. Die Karte bleibt bis zur bestätigten Provider-Löschung sichtbar.

PBGui teilt die Anfragedrosselung zwischen seinen lokalen Prozessen: vorsorglich mindestens fünf Sekunden je Endpoint, nach HTTP 429 automatisch größere Abstände bis 60 Sekunden und eine gemeinsame exponentielle Wiederholungspause von 30–300 Sekunden (bei Provider-Vorgabe länger). Erfolgreiche Aufrufe anderer Endpoints setzen den Backoff eines fehlschlagenden Endpoints nicht zurück; erfolgreiche Aufrufe verringern dessen Abstand schrittweise. Angenommene Löschaufträge werden höchstens einmal pro Minute wiederholt, während frische Abwesenheitsprüfungen weiterlaufen. Vast dokumentiert Endpoint-/Identitäts- und Burst-Limits ohne feste Zahlen; diese Werte sind PBGui-Einstellungen, keine Provider-Quoten. Siehe [Vast API-Limits](https://docs.vast.ai/api-reference/rate-limits-and-errors).

Erst **deletion_verified**
bestätigt die Löschung; blosses Stoppen kann weitere Speicherkosten verursachen.

### Große Pareto-Sammlungen

Manuelles Sammeln verwendet eine gemeinsame Frist für Verbindung, Übertragung,
Verifikation und lokale Veröffentlichung. Standard sind 120 Sekunden plus eine
Sekunde pro Pareto-JSON-Datei, mindestens 120 und höchstens 3600 Sekunden. PBGui
verwendet den gespeicherten `pareto_count` oder bei fehlender Anzahl eine zeitlich
begrenzte entfernte Dateinamenabfrage. Die dreiminütige Reserve für die abschließende
Sammlung vor Mietende hat weiterhin Vorrang.

Betreiber können `[vast] collect_timeout_seconds` in `pbgui.ini` oder die
Umgebungsvariable `PBGUI_COLLECT_TIMEOUT_SECONDS` setzen. Der INI-Wert hat Vorrang;
ausdrücklich gesetzte positive Fristen werden nicht auf 3600 Sekunden begrenzt.
`[vast] collect_batch_files` legt die Paketgröße fest: standardmäßig 100
Pareto-JSON-Dateien, zulässig sind positive ganze Zahlen.

Jedes Paket wird vor der Veröffentlichung vollständig vorbereitet. Bei Timeout
wird nur das noch unbestätigte Paket verworfen; die Meldung nennt **N/M Dateien**,
bereits veröffentlichte Dateien bleiben erhalten. Der Job speichert
`collection_incomplete` und `collection_progress` mit `published_files` und
`total_files`; jedes bestätigte Paket aktualisiert außerdem `.pbgui_vast.json`.
Ein erneuter Versuch desselben verifizierten Snapshots setzt am gespeicherten
Paketstand fort. Veraltete Dateien der vorherigen Front werden erst nach dem
letzten Paket entfernt. Bis dahin wird ein finales Ergebnis ausdrücklich als
teilweise veröffentlicht markiert. Die Download-Verifikation bleibt vollständig:
abgebrochene Downloads werden nicht veröffentlicht.

## Grenzen und Wiederaufnahme

Vorübergehende Upload-/SSH-Fehler erhalten ein Wiederherstellungsfenster von 15 Minuten statt einer Grenze von zwei Versuchen. PBGui wartet zunächst 15, dann 30 und anschließend höchstens 60 Sekunden zwischen Versuchen und verwendet Teildateien bzw. geprüfte Blöcke weiter. Neuer beobachteter Transferfortschritt erneuert das Fenster; wiederholte Versuche ohne Fortschritt nicht. Das Log zeigt den nächsten Versuch und den ursprünglichen Verbindungsfehler. Der separate 15-Minuten-Timer für die Worker-Einrichtung gilt nach erfolgreicher Health-Prüfung nicht mehr für den Upload. Die Mietfrist abzüglich drei Minuten für Ergebnissicherung begrenzt weiterhin die Übertragung. Stop reagiert auch während der Wartezeit. Identitäts-, Integritäts- und Speicherplatzfehler führen weiterhin zum sofortigen Abbruch; Mietfrist und Budget werden nicht automatisch verlängert.

OpenSSH und ein funktionierender systemd-User-Manager sind erforderlich.
Controller und Mietwächter überleben Browser-/API-Neustarts. Ein entfernter
Wächter versucht die Löschung unabhängig zur festen Frist. Nach einem Neustart
des PBGui-Rechners mit **Resume supervision** die temporären Dienste wiederherstellen.

Aktualisierte Worker für mehrtägige Mieten unterstützen Budget-, Deadline- und Transferreserve-Änderungen in der Queue und im zugeordneten Loop. Automatische Erhöhungen der Transferreserve warten weiterhin auf die Bestätigung des Workers und bleiben innerhalb des gewählten Budgets. Eine Budgetänderung verlängert die Loop-Laufzeit nicht automatisch.

**Maximum rental hours** erlaubt bei neuen PB9-Mieten mit dem geprüften CUDA-Growth-Worker auch mehrere Tage. Eine Verlängerung um 1.440 Minuten macht aus 16 Stunden insgesamt 40 Stunden, wenn das genehmigte Budget die gesamte Zeit und den Transfer deckt. Wenn du zuerst das **Budgetziel** erhöhst, warte auf die neue Deadline. Die Budgetänderung berechnet die Laufzeit bereits neu. Bei PB8, ungeprüften Workern und Mieten mit dem bisherigen 24-Stunden-Wächter bleibt die Grenze bestehen. PBGui prüft den gewählten Worker vor dem kostenpflichtigen Start.

**Budget**, **Deadline** und **Transfer reserve** stehen in eigenen Karten. Reserve-Eingaben zeigen vier Nachkommastellen. Das Eingabefeld für die Deadline-Anpassung startet immer mit 60 Minuten. Zum Verlängern oder Verkürzen gibst du eine positive ganze Minutenzahl ein. Das Budget muss ausreichen und es müssen mindestens zehn Minuten für die Ergebnissicherung und Freigabe bleiben. Bei einer ausdrücklich angeforderten Deadline-Änderung aktualisiert PBGui einen älteren Mietwächter, während der Optimizer weiterläuft. Der neue Wächter muss zuerst die unveränderte Deadline bestätigen; erst danach wird die gewünschte Änderung gesendet. Bei fehlgeschlagener Übergabe wird der alte Wächter wieder aktiviert. Unbestätigte Anpassungen bleiben ausstehend und verlängern die lokale Deadline nicht. Während der Übergabe ist ein API-Neustart blockiert.

In der Karte der aktiven Miete kann das **Budgetziel** geändert werden. PBGui
berechnet daraus die Löschfrist neu und übergibt die Änderung zur Bestätigung an
den Worker-Guard; bis zur Bestätigung bleibt sie ausstehend. Dieselbe Karte zeigt
die für Ein- und Ausgaben reservierte Transferreserve. Bei der Meldung einer zu
kleinen Transferreserve kann sie dort erhöht werden; PBGui verkürzt dafür die
Frist innerhalb des gewählten Budgets. Das Budget ist keine harte Vast-Ausgabensperre. Zur Frist hat die Löschung Vorrang
vor unvollständiger Sicherung; Provider-Ausfälle können sie verzögern. Grenzen
pro Job: 10 GiB Eingabedaten, zwei Uploadversuche, 2 GiB für Ergebnisarchive.
Rohbackups bleiben unter `data/vast/jobs/<job-id>/`. Checkpoints bleiben dort und
werden nicht für automatisches lokales Resume importiert. Zwischenarchive enthalten Paretos und Logs. Der laufende PB9-Abgleich überträgt nur Pareto-Daten. Die vollständige Optimizer-Binärdatei folgt am Ende.

Der neue gemeinsame Queue-Ablauf ist offline und im Browser getestet. Ein
bezahlter End-to-End-Abnahmelauf dieses Ablaufs steht noch aus.

Die Prüfung akzeptiert feste PB8-Bounds und `[Minimum, Maximum, Schrittweite]`, einschließlich `0` oder `null` für kontinuierliche Werte. Bei echten Fehlern werden Alternativen samt Auswirkungen gezeigt, etwa tägliches Wachstum über ADG oder Beibehalten des bisherigen Ziels mit Local. Vorschläge verändern keine Konfiguration. Ab dem siebten Fehler ist die weitere Liste aufklappbar.

Das Prüffeld verwendet das Editor-Design. **Use ADG** ersetzt nur die betroffene Scoring-Metrik im aktuellen Entwurf; Zielrichtung und Szenario bleiben erhalten. **Use Local** wechselt das Ausführungsziel. Beide aktualisieren die Prüfung, ohne automatisch zu speichern oder einzureihen. Eine offene Inline-Scoring-Bearbeitung vor der ADG-Übernahme abschließen.

Hilfen zur Ausführung, Worker-Version und Erklärungen der Alternativen stehen im Hover. Sichtbar bleiben nur echte Fehler und ihre Aktionsknöpfe; erfolgreiche und laufende Prüfungen erzeugen keinen Infoblock. Während der erneuten Prüfung bleibt der bisherige Fehlerinhalt stehen. Unveränderte Ergebnisse erhalten DOM, Fokus und aufgeklappte Details.

Bei Vast-Ausführung behält **Apply Training Scenarios** vorhandene Scoring-Einträge bei, einschließlich einer bewusst gewählten ADG-Metrik. Nur eine leere Scoring-Liste erhält GPU-kompatible Standardziele. Das lokale Preset bleibt unverändert.

Beim Speichern einer PB8-Optimizer-Konfiguration werden auch Vorlage und Eingaben des Scenario Generators gespeichert, bereits vor Preview oder Apply. Beim erneuten Öffnen erscheinen diese Werte wieder. Bei älteren Konfigurationen werden sie aus den Metadaten der angewendeten Vorlage übernommen, sofern vorhanden. Änderungen der Generator-Eingaben allein ersetzen die angewendeten Szenarien nicht.

Lokale und Cloud-Jobs stehen in derselben **Queue**-Tabelle. **Execution** zeigt **Local** oder **Vast.ai**. Der Cloud-Status **ready** erscheint als **queued**. **Open log** in der Jobzeile öffnet Details und verfügbare Logs; **Close** blendet sie aus. Mietlimits, Konto und GPU-Anforderungen werden getrennt unter Rental & Automation, Account und GPU & Offers gespeichert. **Start** lässt die Queue sichtbar. **Open log** öffnet dasselbe schwebende Optimize-log-Fenster wie bei lokalen Jobs, mit Cloud-Fortschritt, Status und den Aktionen Pause, Stop, Mietende und Wiederaufnahme. Während der Bereitstellung wird dort bereits der Status angezeigt, bevor ein heruntergeladenes Log vorliegt. Erklärungen stehen in der Hover-Hilfe.

Die GPU-Prüfung bietet **Replace metric** mit unterstützten Scoring-Metriken, **Edit limit** oder **Remove limit** für nicht unterstützte Grenzen und **Choose coins** für ungültige Coin-Listen. Änderungen betreffen nur den Entwurf. Ein Metrikwechsel ändert die Bedeutung; das Entfernen eines Limits lockert die Einschränkungen. Erklärungen stehen an gepunktet unterstrichenen Hover-Bezeichnungen neben den Aktionen, nicht auf den Knöpfen. **Use Local** erscheint einmal als Alternative.

Der feste Worker-Stand akzeptiert 1–64 unterschiedliche freigegebene Coins über beide Seiten. Die frühere Ein-Coin-Sperre stammte aus PBGuis erstem Benchmark-Profil und ist entfernt. Ein Multi-Coin-Lauf auf Vast wurde hier noch nicht getestet.

**Open log** erscheint bei vorhandener heruntergeladener Logdatei oder während Bereitstellung/Ausführung eines Cloud-Jobs. Wartende Cloud-Jobs haben einen Papierkorb statt Stop. Das Löschen eines inaktiven Queue-Eintrags entfernt dessen Wiederholungsversuche, lokale Job-Snapshots, und Job-Logs. Die Messwerte bleiben in Performance History und importierte Ergebnisse unter Results erhalten. Alte inaktive Einträge lassen sich auch löschen, während ein anderer Job **preparing** anzeigt. Die Einträge verschwinden automatisch, bevor grosse Snapshot-Verzeichnisse fertig gelöscht sind; diese Dateibereinigung hält die Queue-Sperre nicht fest und unterbricht die Aktualisierung der Queue nicht. Wird PBGui dabei neu gestartet, bereinigt es markierte Löschreste nach dem Start selbstständig im Hintergrund. Aktive Jobs müssen vor dem Entfernen vollständig beendet und gesichert sein. Auch durch den früheren Löschfehler bereits ausgeblendete Einträge bereinigt PBGui beim API-Start automatisch. Ein ausgeblendeter Job mit sichtbarem oder aktivem Wiederholungsversuch bleibt erhalten, bis die gesamte Retry-Kette sicher entfernt werden kann.

Die Spalte **Exchange** zeigt die Börsen des eingefrorenen Cloud-Jobs. Ältere Einträge verwenden ihr Exportmanifest; spätere Änderungen der Quellkonfiguration ändern diese Anzeige nicht.

Instanzabfragen verwenden einen kurzen gemeinsamen Cache. Bei HTTP 429 pausieren Provider-Abfragen automatisch entsprechend Retry-After. Die Löschprüfung verwendet frische Abfragen. Bis Vast eine Instanz bestätigt, zeigt das Log provisioning (instance not confirmed). Mietfehler behalten HTTP-Status und ursprünglichen Erstellungsfehler; eine unklare Erstellung wird nicht automatisch wiederholt.

Fehlgeschlagene Cloud-Jobs behalten **Open log** auch ohne heruntergeladene Logdatei, damit der gespeicherte Fehler zugänglich bleibt.

Ohne heruntergeladenes Optimizer-Log öffnet der Viewer **VastRunner.log**, das gemeinsame lokale Überwachungslog mit Bereitstellungs- und Rate-Limit-Fehlern. Es kann Meldungen anderer Cloud-Jobs enthalten. Sobald verfügbar, wechselt der Viewer zum Optimizer-Log des Jobs.

**Requeue** bereitet einen inaktiven fehlgeschlagenen/abgebrochenen Cloud-Job mit der gespeicherten Konfiguration und den bisherigen Evaluations-/Worker-Einstellungen erneut vor. Der alte Eintrag wird erst nach erfolgreicher Vorbereitung entfernt; seine Dateien bleiben erhalten. Die Eingabevorbereitung zeigt getrennten Kopier- und Archiv-Komprimierungsfortschritt; beim Komprimieren erscheinen verarbeitete MB, Prozent, gemessene Rate und geschätzte Restzeit. Wurde ein autorisierter **Auto rent & start**-Pool durch den fehlgeschlagenen Versuch pausiert, setzt dieses ausdrückliche Requeue ihn fort und der Ersatz startet automatisch. Ohne automatische Autorisierung steuert Start die Ausführung.

Start meldet einen Konflikt, solange die vorherige Miete beendet oder bereinigt wird. Wartende Jobs behalten Open log, solange eine gemeinsame Miete ungeklärt ist; dort bleiben Überwachung und Bereinigungsaktionen erreichbar.

Die lokale Mietüberwachung erkennt auch direkt bei Vast.ai gelöschte Instanzen. Zwei frische erfolgreiche Abwesenheitsprüfungen im Abstand von mindestens zehn Sekunden lösen die Miet-Sperre, beenden unfertige Jobs dieser Miete und pausieren deren Queue. Wartende Jobs und lokale Ergebnissicherungen bleiben erhalten. Provider-Fehler setzen die Bestätigung zurück. Gestoppte/Offline-Instanzen, die Vast noch auflistet, gelten nicht als gelöscht. Bei geändertem Eigentumslabel ist eine Prüfung nötig; PBGui nimmt keine Löschung an. Neue oder unklar erstellte Instanzen erhalten zwei Minuten Wartezeit für die Sichtbarkeit. Diese Prüfung mietet keine Ersatzinstanz. Die Überwachung muss laufen; Resume supervision kann sie nach einem Ausfall erneut starten.

Bei unklarer Erstellung wartet die Bereinigung bis zwei Minuten nach dem Versuch und verlangt danach zwei frische erfolgreiche Abfragen ohne passende Instanz. So kann Start vor dem Mietende freigegeben werden. Provider-Fehler und Rate-Limits zählen nicht als Abwesenheitsbestätigung.

Nach Klick auf Start zeigt die Queue-Zeile sofort **Starting…**, solange die Anfrage läuft. Cloud-Startknöpfe sind währenddessen gegen doppelte Aufrufe gesperrt.

Das Job-Logfenster bietet **Requeue** für inaktive fehlgeschlagene/abgebrochene Jobs und **Start** für vorbereitete Jobs. Requeue lässt das Fenster beim Ersatzjob geöffnet und setzt einen bereits autorisierten **Auto rent & start**-Pool fort.

**Stop & collect** ist vor dem Start und nach Abschluss deaktiviert. Die Aktion ist während Bereitstellung, Upload, Ausführung und Ergebnissicherung verfügbar.

Während Requeue zeigt die Queue nur den vorbereiteten Ersatz als preparing. Schlägt die Vorbereitung fehl, bleibt der ursprüngliche Job für einen erneuten Versuch verfügbar.

Während der Bereitstellung ruft PBGui das Vast-Image-Downloadlog höchstens einmal pro Minute ab und zeigt es im vorhandenen Viewer. Hat Vast anfangs noch kein Log, ruft PBGui den wartenden Platzhalter erneut ab, sobald die Worker-Verbindung bestätigt ist. Sobald verfügbar, hat das Optimizer-Log Vorrang. Die Dateiliste hat eine begrenzte Breite; Aktivitäts- und Fehlertexte werden umgebrochen.

Der Image-Download bleibt durch die Mietfrist begrenzt. Das separate Zeitlimit von 15 Minuten für die Worker-Einrichtung beginnt erst, sobald Vast den Container als laufend meldet. Der SSH-Hostschlüssel wird anhand eines öffentlichen Schlüsseleintrags im Container-Log dieser Miete geprüft. Einrichtung und Wiederholungen verlängern die ursprüngliche Mietfrist nicht.

Nach einem Jobfehler pausiert die Queue; die eingestellte automatische Bereinigung bei Leerlauf bleibt aktiv. Sobald Vast die Löschung bestätigt, lässt sich diese Instanz nicht mehr fortsetzen. Requeue bereitet einen weiteren Versuch vor und setzt einen autorisierten automatischen Pool fort. Ohne **Auto rent & start** ist Start für eine neue Miete erforderlich.

Wenn das zusätzliche Bereitstellungslog noch nicht verfügbar ist, versucht PBGui das Container-Log. Leere Antworten oder Meldungen über fehlende Dateien ersetzen keine vorhandene Logausgabe. Ohne nutzbares Log zeigt der Viewer an, dass er auf Provider-Logs wartet.

Das Optimize-Log zeigt GPU, VRAM, CPU/RAM, Speicher-/PCIe-/Disk-/Netzwerkbandbreite, Stunden- und Transferpreise, Host-Zuverlässigkeit sowie Budget/Mietfrist des gemieteten Angebots. Das sind gespeicherte Angebotswerte, keine Live-Geschwindigkeiten oder abgerechneten Gesamtkosten. Gepunktete Beschriftungen erklären die Werte beim Überfahren.

Während der Image-Bereitstellung zählt der Fortschrittsbalken erkannte Image-Schichten: heruntergeladen und bereit (entpackt oder bereits vorhanden). Da Schichten unterschiedlich groß sind, ist dies kein Prozentwert nach Datenmenge und keine Zeitschätzung. Danach folgt die Worker-Einrichtung; mit Beginn der Optimierung zeigt der Balken wieder die Auswertungen.

Uploads zeigen an SSH übergebene Bytes, Prozent und mittlere Geschwindigkeit, danach die Eingabeprüfung. Die Kostenkachel verwendet die von Vast gemeldeten Instanzkosten statt einer berechneten Job-Schätzung.

Optimizer-Logs werden während des Starts alle 15 Sekunden aktualisiert, auch vor
der ersten Auswertung. Vast läuft immer mit `backtest.offline=true`, auch wenn
die lokale Ausgangskonfiguration Downloads erlaubt. PBGui liefert Kerzendaten,
öffentliche Markt-Snapshots und Erstkerzen-Metadaten vor dem Optimizer-Start.
Fehlende Eingaben führen zu einem klaren Fehler statt zu Börsen-Downloads auf Vast.
Vorbereitete Offline-Pakete können öffentliche Markt-Caches
enthalten; deren ursprüngliches Alter bleibt erhalten. Abgelaufene Caches blockieren den Start.

**Vast instance charges** zeigt den Betrag der Billing-API für die gesamte
Mietinstanz, einschließlich anderer Jobs auf dieser Instanz. Die Hover-Hilfe
zeigt GPU-, Speicher- und Transferbeträge sowie die Abrufzeit. Der API-Schlüssel
benötigt Billing-Leserechte. Die Abfrage wird fünf Minuten zwischengespeichert und
blockiert die Statusabfrage nicht. Pending bedeutet, dass noch kein Kostenposten
gemeldet wurde, nicht dass die Miete kostenlos ist.

Nach dem ersten geprüften PB9-Zwischenstand prüft PBGui etwa jede Minute, ob weitere Kandidaten fertig sind. Für jeden neuen Block gleicht PBGui die gesamte Pareto-Liste ab, lädt nur neue oder geänderte Dateien und entfernt ausgeschiedene Einträge nach erfolgreicher Prüfung. Bei einem Abbruch bleibt der letzte geprüfte Stand verfügbar. Das funktioniert auch nach Erreichen der 1-GiB-Grenze für Zwischenarchive. Von den bereits reservierten 3 GB pro Job bleiben 2 GiB für Archive vorgesehen. Der Rest steht für den laufenden Abgleich zur Verfügung. PB8 nutzt weiterhin regelmäßige Archive und kann danach die Stagnationsprüfung fortsetzen. Die Abschlusssicherung aktualisiert denselben Ergebniseintrag.

### Stopp bei ausbleibender Verbesserung

Neue PB8-Konfigurationen verwenden beim ersten Wechsel auf Vast **20.000 exakte Auswertungen**, sofern das Iterationsfeld noch nicht bearbeitet wurde. Gespeicherte Konfigurationen und ausdrücklich eingestellte Werte bleiben erhalten. Dies ist eine Obergrenze; die aktivierte Sättigungserkennung kann früher stoppen, garantiert dies aber nicht.

Setup bietet einen optionalen vorzeitigen Stopp (standardmäßig aus). **PB8** bleibt bei mindestens 512 ausgewählten exakten Validierungen, weiteren 512 Validierungen Geduld und 0,25 % Toleranz. **PB9** verwendet zunächst 32.768 vollständig ausgewertete Kandidaten für die Ausgangsbasis, danach 32.768 Kandidaten Geduld und 0,2 % Toleranz. PB9 wertet jeden gezählten Kandidaten vollständig aus; PB8-Proxy-Auswertungen entsprechen nicht den ausgewählten Validierungen. Dies sind Startwerte, kein nachgewiesenes allgemeines Optimum. Die Stopp-Einstellungen werden für PB8/PB9 getrennt gespeichert; GPU-Auswahl, Mietbudget und Zeitgrenzen bleiben gemeinsam. Ohne gespeicherte PB9-Einstellungen wird die frühere gemeinsame Vorgabe 512/512 (0,2 % oder 0,25 %) durch die neuen PB9-Vorgaben ersetzt. Abweichende eigene Einstellungen und ausdrückliche Job-Einstellungen bleiben maßgeblich. Jeder Job übernimmt die Einstellungen beim Start; Änderungen beeinflussen laufende Jobs nicht.

Nach dem Minimum bewertet PBGui die zulässige exakte Pareto-Front anhand des normalisierten Hypervolumens. Skala und Referenz werden mit der ersten Front festgelegt und bleiben unverändert. Unterstützt werden ein bis drei bereits zur Minimierung vorzeichenkorrigierte Ziele, einschließlich PB8-Suite-Auswertungen. Relative Verbesserungen über der Toleranz setzen das Geduldsfenster zurück; kleinere Verbesserungen summieren sich gegenüber dem zuletzt akzeptierten Stand. Proxy-Zahlen und verstrichene Minuten verbrauchen keine Geduld. Fehlende, ungültige, nicht unterstützte oder ausschließlich unzulässige Snapshots unterbrechen die Erkennung und starten das Beobachtungsfenster neu.

Das Joblog zeigt Phase, Auswertungen seit der letzten relevanten Verbesserung und verbrauchte Geduld. Die Prüfung folgt den verifizierten periodischen Ergebnissnapshots; der Stopp kann deshalb um ein Snapshot-Intervall verzögert erfolgen. Bei Stillstand fordert PBGui einen geordneten Stopp an, übernimmt die Endergebnisse und kennzeichnet einen erfolgreichen Stopp als abgeschlossen mit Konvergenzgrund. Anschließend folgt der nächste Queue-Job oder die eingestellte Leerlaufbereinigung. Das Verfahren ist eine Heuristik, kein Optimalitätsbeweis; Mietfrist und Iterationslimit gelten weiterhin.

Die geöffnete Results-/Paretos-Liste aktualisiert sich, sobald die nächste Jobabfrage (alle zehn Sekunden) einen neu veröffentlichten Snapshot erkennt: normalerweise etwa 60 Sekunden plus bis zu zehn Sekunden und Übertragungszeit. Elapsed misst die Optimizer-Laufzeit ohne Bereitstellung und Upload und bleibt nach Abschluss auf der gemeldeten Laufzeit stehen.

PBGui misst nvidia-smi einmal direkt nach der Bereitschaft des Workers, bevor automatische Ausführungseinstellungen festgelegt werden, und danach etwa alle 15 Sekunden über die bestehende SSH-Verbindung. Die CPU-Auslastung bezieht sich auf die effektive Container-Kapazität und benötigt zwei Messungen. RAM enthält den Container-Cache; VRAM, GPU-Aktivität, aktuelle Kartenleistung und das konfigurierte Leistungslimit stammen von nvidia-smi. Aktuelle und maximale Watt erscheinen unter der GPU-Auslastung. Werte über 45 Sekunden sowie nicht verfügbare Messungen erscheinen als Strich, nicht als Null.

Neue Cloud-Jobs verwenden automatisch die gemessene CPU-Quote, auf ganze Worker abgerundet (mindestens einer), für n_cpus und gpu.exact_workers. Eine Quote von 9,6 ergibt neun Worker, auch wenn das Angebot zehn Kerne nennt. Die Quell-Config bleibt erhalten; eine getrennte geprüfte Ausführungskopie wird übertragen. Laufende Pools werden nicht umgestellt. Lokale Backtests aus Cloud-Ergebnissen entfernen den nur im Container gültigen HLCV-Pfad und verwenden lokale Daten, auch für Holdout-Zeiträume.

Stop & collect verlangt zuerst eine Bestätigung für den gewählten Optimizer. Nach der Bestätigung erscheint sofort **Stopping…**, danach **Stop requested**, bis die Überwachung **Collecting results…** meldet. Nach der Sicherung startet der nächste geeignete Queue-Job.

Stoppaktionen in Queue und Jobdetails teilen eine Sperre pro Job, auch während der Bestätigung. **Retry result import** verwendet dieselbe Sperre; andere Jobs bleiben bedienbar. Ein Abbruch der Bestätigung löst die Sperre, ohne Stop zu senden. Bei Rückkehr zur Seite und nach einer Aktion wird der aktuelle Status automatisch geladen, ohne den ursprünglichen Job erneut auszuwählen.

Browseranfragen für Stop und Ergebnisimport laufen nach 30 Sekunden ab. Die Meldung erklärt, dass die serverseitige Arbeit weiterlaufen kann; PBGui fragt den Status weiterhin automatisch ab und wiederholt die Aktion nicht automatisch. Ein möglicherweise angenommener Stop bleibt bis zum Zustandsabgleich vorgemerkt. Das Verlassen der Seite bricht die Browseranfrage ab, nicht den Servervorgang.

Der Supervisor wiederholt einen unbestätigten Remote-Stop höchstens drei Minuten ab dem ursprünglichen Auftrag, einschließlich Provider-/SSH-Verbindungsfehlern und Supervisor-Neustarts. Danach zeigt der Job **Stop not confirmed** und bleibt belegt; nur Statusprüfungen laufen weiter, höchstens alle 30 Sekunden. Ist der Stop bestätigt, aber das Prozessende nach 60 Sekunden noch unklar, lautet der Status **Stop acknowledged; waiting for exit**. Ein verifizierter Teil-Snapshot wird innerhalb eines einmaligen begrenzten Transfer-/Veröffentlichungsfensters eingesammelt und veröffentlicht; der Job bleibt belegt. Das Teilergebnis gibt die GPU nicht frei. Ein später nachgewiesenes Prozessende löst die vollständige Sammlung aus und ersetzt das Teilergebnis. Die GPU kann weiterhin Mietkosten verursachen. Mit dem bestehenden **End rental** lässt sich die Miete ausdrücklich beenden; verifizierte Snapshots bleiben erhalten, noch nicht übertragene Ergebnisse können verloren gehen. Das Wiederholungslimit beendet keine Miete automatisch. Bestätigt eine spätere Statusprüfung das Prozessende, wird die finale Sammlung automatisch fortgesetzt.

Nach einem unterbrochenen Stop gibt eine neue Statusanfrage mit aktivem Job ohne gespeicherten Stoppauftrag **Retry stop & collect** frei. Das Dashboard zeigt **Stop status unconfirmed**: Die alte Serveranfrage kann weiterhin ausgeführt werden. Die Wiederholung ist eine ausdrückliche Aktion mit der bestehenden Stoppbestätigung; ein Abbruch sendet nichts. Antworten auf vor der Unterbrechung gestartete Anfragen dürfen die Wiederholung nicht freigeben. Ein später bestätigter Stop oder die Sammlung sperrt Retry automatisch. Derselbe Abgleich gilt nach der Rückkehr aus dem Vor-/Zurück-Cache des Browsers.

**Retry result import** ist bei gesicherten Rohdaten ohne vollständig veröffentlichtes Ergebnis sowie bei **failed** mit exakt **Raw results saved locally; result import needs retry** verfügbar, auch wenn Ergebnisse vor einem späteren Finalisierungsfehler bereits veröffentlicht wurden. Ein Stop-Publikationstimeout nach einem verifizierten finalen Snapshot erhält stattdessen den tatsächlichen Ausführungsstatus `completed`, `cancelled` oder `failed` und zeigt einen separaten Sammlungsfehler; auch diese unvollständige Veröffentlichung gibt Retry frei. Retry serialisiert Import, abschließende Qualitätsbewertung und Statusspeicherung mit der Überwachung, verwendet lokale finale Daten ohne erneuten Download und vermeidet doppelte Veröffentlichungen. Erfolgreiche Wiederherstellung entfernt den Sammlungsfehler. Ein vollständig finalisierter Optimizerfehler behält seine Ausführungsfehlermeldung und erhält nicht allein wegen des Fehlerstatus diese Wiederholung. Stop & collect stoppt den Optimizer; für die gemeinsame Miete gelten weiterhin Queue-, Leerlauf- und Fristregeln. Sie muss dadurch nicht sofort enden.

Jede GPU-Karte bietet **Log** für die detaillierte Live-Ansicht des zugeordneten Jobs und **Results** für dessen verknüpftes Optimizer-Ergebnis. Results bleibt mit einer Hover-Erklärung deaktiviert, bis ein verifizierter Ergebnissnapshot vorliegt. **Replace GPU** verlangt eine Bestätigung, da diese Aktion den zugeordneten Optimizer stoppt, seine aktuellen Ergebnisse einsammelt, die Miete beendet und Auto rent & start nach bestätigter Bereinigung die Pool-Kapazität wiederherstellen lässt.

Wurde ein Optimizer direkt in einem behaltenen PBGui-Worker gestartet, kennzeichnet die Karte ihn als **Observed run**. **Log** öffnet dafür eine schreibgeschützte Detailansicht mit aktueller Aktivität, GPU-Auslastung, Leistung und dem gespiegelten Optimizer-Log. Die Erkennung umfasst auch den normalen PB8-Aufruf, der `optimize.json` relativ zum Arbeitsverzeichnis des Optimizer-Prozesses übergibt. Queue-Aktionen bleiben deaktiviert, weil PBGui diesen Prozess nur beobachtet und nicht dessen Lebenszyklus übernimmt. Eine Beobachtung, die älter als 45 Sekunden ist, wird auch bei vorübergehend ausgefallener Fernabfrage nicht mehr als laufend angezeigt.

Uploads behalten per Prüfsumme bestätigte 8-MiB-Teilstücke bei SSH-Abbrüchen. Nur fehlende Teile werden erneut übertragen; vor dem Einrichten wird das gesamte Archiv geprüft. Wiederverbindungen erscheinen im Upload-Status.

Das Live-Log folgt der neuesten Zeile auch nach dem Umbruch langer GPU-Meldungen. Bewusstes Hochscrollen pausiert das Folgen; am unteren Ende wird es wieder aufgenommen.

CPU checks outstanding zählt eingereichte exakte Prüfungen, die PB8 noch nicht übernommen hat: wartende, laufende und bereits fertige Ergebnisse, die hinter früher eingereichten Prüfungen warten. PB8 meldet diese Gruppen nicht getrennt. Der Wert stammt aus Generationsprofilen; sein Alter wird angezeigt, ältere Werte sind als letzte Messung markiert. Der obere Exact-Zähler zählt übernommene Ergebnisse.

Beim abschließenden Einsammeln wird auch der finale Pareto-Snapshot geprüft, mit dem verifizierten Auswertungszähler des Imports. Die Anzeige kennzeichnet dies als finale Snapshot-Prüfung, nicht als Wiederholung jeder einzelnen Auswertung. Der ursprüngliche Stoppgrund (Sättigung, angeforderter Stopp oder Mietzeitlimit) bleibt erhalten; ein erst nachträglich erkanntes Erreichen der Schwelle ändert ihn nicht. Auch ein erneuter Ergebnisimport führt diese Prüfung aus. Ist die finale Front nicht auswertbar, bleiben die gesicherten Ergebnisse verfügbar und die Prüfung wird als nicht verfügbar angezeigt.

Die gepunkteten Info-Beschriftungen im Job-Log zeigen beim Darüberfahren Hilfetexte. Stagnation 0 / 512 bedeutet, dass der letzte geprüfte Snapshot eine Ausgangsbasis oder ausreichende Verbesserung festgehalten hat. Nach 512 weiteren exakten Prüfungen ohne ausreichende Verbesserung wird gestoppt und gesammelt. Since last improvement verwendet den aktuellen Exact-Zähler; der Stagnationsbalken den letzten geprüften Snapshot und kann deshalb zurückliegen. Der Tooltip zeigt Mindestanzahl, Geduld und Prozentschwelle des Jobs.

Zusätzlich zeigt das Log den zuletzt geprüften Exact-Stand, die letzte ausreichende Verbesserung und noch ungeprüfte neue Ergebnisse. Wiederholt null kann laufende Verbesserungen bedeuten, nicht eine stehengebliebene Prüfung.

Vast verwendet für Scoring und Limits den vollständigen PB8-GPU-Metrikvertrag einschließlich gültiger Aliasnamen. Aktueller Worker und lokales PB8 besitzen identische Quell-Hashes für Metrikschema, Registry und Berechnung: 157 unterstützte Metriknamen und 460 gültige Schreibweisen einschließlich Aliasnamen. Das sind nicht 460 verschiedene Kennzahlen. CPU-exklusive Metriken bleiben ausgeschlossen; andere GPU-Strategie- und Ausführungsgrenzen bleiben bestehen.

Ein neuer Run zeigt einen Wartehinweis, bis sein eigenes Provider- oder Optimizer-Log verfügbar ist. Frühere Starts aus dem globalen Runner-Log werden nicht als Ausgabe des neuen Runs angezeigt.

### Fehlgeschlagene UI-Anfragen wiederholen

- Worker-Aktionen zeigen einen Wartezustand und bleiben bis zum Ende der Anfrage gesperrt. Requeue zeigt **Preparing…** in der Queue; das Löschen eines Queue-Eintrags fragt nach einer Bestätigung.
- Kann die GPU-Validierung nicht abgeschlossen werden, hilft **Retry validation**. Normales **Save** bleibt verfügbar; **Save and Queue** benötigt eine erfolgreiche Validierung.
- Ein abgelehnter Vast-Key oder fehlende Provider-Rechte erscheinen als Provider-Fehler. Key/Rechte korrigieren und erneut versuchen. **PBGui session expired** bedeutet dagegen: erneut anmelden und die Seite neu laden.
- **Vast instance charges** zeigt nach einer fehlgeschlagenen Abrechnungsabfrage **Unavailable**. Ein bereits geladener Betrag bleibt als **last retrieved** sichtbar; der Hinweis am Feldtitel nennt Fehler und Abrufdetails.
- Fehlt die lokale Mietüberwachung, erklären Settings und Job-Log die systemd/OpenSSH-Voraussetzung. Jobs werden über **Open log** in der gemeinsamen Queue ausgewählt; dieses Fenster enthält Fortschritt, Fehler, Mietdetails und das zuletzt heruntergeladene Log.
- **Show incompatible hosts** aktualisiert die Angebotsvorschau. Die Auswahl eines Angebots übernimmt dessen GPU-Typ in die Anforderungen; diese vor dem Start speichern. Das Angebot wird dadurch nicht reserviert.

Der Cloud-Export plant alle aktiven Szenarien gemeinsam: `coins`, `ignored_coins`, `exchanges`, Datumsfelder und `coin_sources` werden berücksichtigt. Er exportiert den gemeinsamen Markt-Datenbestand inklusive BTC-Referenz und entfernt doppelte Dateien. Tagesdateien werden auf den gemeinsamen Basis-/Szenariozeitraum plus PB8s berechneten Optimizer-Warmup begrenzt und nach außen auf ganze Tage gerundet. Optimierungsgrenzen, Szenario-Overrides und native Warmup-Obergrenzen werden berücksichtigt; eine Obergrenze von null bedeutet unbeschränkten berechneten Warmup, nicht die gesamte vorhandene Historie. Kann der Warmup nicht bestimmt werden, stoppt die Vorbereitung. Requeue erstellt mit diesen Grenzen ein neues Paket aus der gespeicherten Konfiguration; bestehende Pakete werden nicht verändert. Zusätzliche Szenario-Börsen werden auch bei Markt- und Erstkerzen-Metadaten berücksichtigt. Die ursprüngliche Konfiguration bleibt unverändert; verschachtelte Parameter-Overrides werden nur in der eingefrorenen Worker-Kopie in Punktpfade umgewandelt.

Fehlende Mappings oder lokale OHLCV-Dateien nennen Szenario, Coin und Börse; die benötigte Historie vor dem Einreihen unter Market Data herunterladen. Eine Coin muss nicht auf jeder Börse gelistet sein. `coin_sources` muss eine Coin über die Suite hinweg derselben Börse zuordnen. Hyperliquid verwendet USDC, die anderen unterstützten Börsen USDT.

Vor Kopieren und Archivieren prüft die Cloud-Vorbereitung die exportierten OHLCV-Daten offline anhand der tatsächlichen Minutenfenster, des Warmups, der Listing-Metadaten und von `backtest.gap_tolerance_ohlcvs_minutes` des gepinnten Workers (nativer Schema-Default: 120). Interne Lücken nennen Börse, Coin, UTC-Tag und fehlende Minuten; Metadatenfehler erscheinen getrennt. Die Queue aktualisiert sich automatisch; **Open log → Last Error** zeigt den Grund. Die betroffene Historie auf dem PBGui-Host korrigieren und danach **Requeue** verwenden. Der periodische Updater allein belegt keine vollständigen alten Tage. Die Vorbereitung selbst mietet keine GPU. Relative Enddaten mit `now` werden in der Jobkopie eingefroren. Neue Mieten, Zuweisungen, Kalibrierungen und Archivwiederverwendung verlangen einen an die Dateibytes gebundenen Integritätsnachweis; ältere ungeprüfte Archive müssen neu vorbereitet werden. Bereits laufende Jobs bleiben erhalten.

Leere oder fehlende Szenario-`exchanges` übernehmen die Basisbörsen. Fehlende/null `coins` übernehmen die Basisauswahl; `coins: []` wählt dagegen ausdrücklich keine Coins und wird mit dieser Begründung abgelehnt, entsprechend PB8. Leere `overrides` und `coin_sources` sind erlaubt. Pro aktivem Szenario gelten 1–64 ausgewählte Coins; die gesamte Suite darf mehr enthalten. Parameter-Overrides müssen vorhandene kanonische PB8-Pfade verwenden, die der festgelegte GPU-Worker unterstützt. Separate Coin-Override-Pakete, Datenpfad-Overrides und HSL bleiben außerhalb dieses Cloud-Profils; Fehler nennen Szenario und konkretes Feld.

Der Restart-Knopf in der Navigation erkennt auch veraltete lokale Vast-Run- und Guard-Supervisoren, einschließlich älterer Prozesse ohne Startversion. Restart ersetzt diese lokalen Steuerprozesse und setzt ihre gespeicherten Jobs auf der vorhandenen Miete fort; die Miete wird nicht beendet und keine neue GPU angefordert.

Beim Upload zeigt **Transferring job metadata** die komprimierten Konfigurations-/Manifest-Bytes an, die an SSH übergeben wurden. Das bestätigt noch keinen Empfang beim Worker. Die Synchronisation der Kursdateien beginnt nach dessen Bestätigung der Metadatenvorbereitung.

**Stop & collect** bricht auch einen Upload ab, der auf die Metadatenbestätigung wartet. Die Transfer-Steuerung prüft Stop-Anforderungen weiter, während SSH oder rsync keine Ausgabe liefert – auch nach dem Schließen der Ausgabekanäle bis zum tatsächlichen Prozessende. Vor dem Optimierungsstart gibt es keine Optimierungsergebnisse abzuholen; der Job wechselt auf **Cancelled**. Für eine pausierte Miete gelten weiterhin die bestehende Leerlaufbereinigung und Deadline.

Gueltige Pareto-Fronten mit mehr als 1.000 Ergebnissen werden weiterhin auf Stagnation geprueft; alle zulaessigen Punkte gehen in die exakte Hypervolumenberechnung ein.

Aktionen zum Leistungsvergleich sind während einer laufenden Vergleichsanfrage deaktiviert. So werden doppelte Anfragen verhindert.

Der frühere Oktober-Worker verwendete PB8 `b9d6692ea` mit dem gemergten PR #1871 ohne temporären Patch. Diese Revision und der aktuelle Worker unterstützen die HSL-Budget-Skalierung. Ältere inkompatible Worker werden bei Vorbereitung und Dispatch geprüft: Gesperrte Jobs bleiben wartend, während nachfolgende passende Jobs starten können. Die Pool-Planung gleicht jeden Job mit dem tatsächlichen Image und der Revision der Miete ab. Alte Kalibrierungsprofile bleiben an ihre gemessene Revision gebunden.

Ältere Worker lehnen das neue HSL-Feld auch bei `false` ab. Die Vorbereitung entfernt nur dieses deaktivierte Feld aus der Cloud-Kopie und erhält die Originalconfig. Bereits eingefrorene Jobs mit dem Feld müssen erneut vorbereitet werden; ihre unveränderlichen Snapshots werden beim Dispatch nicht umgeschrieben.

## Unlesbare lokale Jobdatensätze

Unter **PBv8 → Optimize → Queue** weist eine Warnung auf unlesbare lokale Datensätze hin; gesunde Jobs und Mietinstanzen bleiben sichtbar. Die Warnung aktualisiert sich automatisch und verschwindet nach der Reparatur. Neue Mieten, Jobneuzuweisungen und referenzbasierte Verlaufslöschungen bleiben bis zum vollständigen Bestand gesperrt. Stop-, Deadline- und Cleanup-Behandlung gesunder, eindeutig zugeordneter Mietinstanzen bleiben erreichbar. PBGui erhält unlesbare Datensätze und rekonstruiert keine verlorenen Mietzustände.
## Automatische PB9-Ausführungsgrößen

PB9 trennt behaltene Population, Suchkohorte und GPU-Batch. Protokoll 6 vergleicht die ganze Batch-Reihe (128–8192) und anschließend mehrere Populationen. Die Auswahl verwendet vollständige warme Optimizer-Kohorten und monotone Laufzeit samt Host-Arbeit; beobachtete Dispatch-Größen und Leistungsaufnahme werden getrennt gezeigt. Eine fehlerhafte oder abgebrochene Matrix wird nicht zum automatischen Profil. Das neue Protokoll benötigt einen passenden veröffentlichten Worker; ein lokaler Kandidat genügt nicht.

Profile binden Workload, natives Max, CPU-Modell/Zuteilung, gemessene GPU/Leistungsgrenze und unveränderlichen Worker/Quellstand. Feste Einstellungen bleiben maßgeblich. Alte Protokoll-5-Gruppenmessungen bleiben lesbar, werden aber nicht als Optimum angewendet. Ohne passende Messung bleiben Population, Batch und Suchkohorte natives Auto; PBGui erzwingt keine ungemessene Ausweichgröße von 128. Natives Max kann hardwareabhängig breite Suchkohorten unabhängig von der behaltenen Population bereitstellen. Conservative und feste Einstellungen bleiben maßgeblich. Automatische Max-Angebotssuchen verlangen mindestens zwölf angebotene CPU-Kerne für acht Vorbereitungs-Worker samt Host-Reserve. Vollständig gemessene passende Hosts können nach vollständigen Kandidaten pro Kosten verglichen werden; unbekannte Hosts behalten die bisherige Preis-/Präferenzreihenfolge. Budget und Dauer bleiben erhalten. Die vollständigen Messregeln stehen im PB9-Optimize-Guide.

Die PB9-Stagnationsprüfung verwendet Kandidatenzahl und Zielfunktions-Front aus demselben festen Präfix vollständig gespeicherter Einträge in `all_results.bin`. Ein nachlaufender Anzeigezähler kann die Geduld dadurch nicht erneut verbrauchen. Fehlt ein konsistenter Ergebnisverlauf (etwa bei deaktiviertem `optimize.write_all_results`), wartet der automatische Abbruch und behält die letzte geprüfte Baseline. Ältere Baselines aktiver PB9-Läufe werden einmal neu aufgebaut; bereits angenommene Stopps werden nicht zurückgenommen. Mindestzahl, Geduld und Verbesserungsschwelle bleiben unverändert.

### Erstaufbau der Listing-Metadaten

Bei einer Neuinstallation ermittelt PBGui fehlende Zeitpunkte der ersten Kerze lokal mit dem vorhandenen Resolver der gewählten PB8- oder PB9-Runtime, bevor eine GPU gemietet wird. Ein vorab angelegter Cache ist nicht erforderlich. Gültige Einträge werden wiederverwendet; unvollständige Erstaufbauten werden neu ermittelt. Beschädigte oder inkompatible Metadaten bleiben ein Fehler. Ohne bestätigte Metadaten benötigt diese Ermittlung Exchange-Zugriff: Candle-Dateien allein belegen kein Listing-Datum. PB9 fällt dabei nicht auf PB8 zurück.
