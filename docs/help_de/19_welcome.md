# Welcome & Login

Nach der Anmeldung mit Passwort findest du auf der Welcome-Seite oben rechts neben **About** das Türsymbol **Logout**. Ein Klick beendet die aktuelle Browsersitzung und öffnet die Anmeldeseite. Für Gäste und im No-Login-Modus ist der Knopf ausgeblendet.

Die **Welcome**-Seite ist der Standalone-Einstieg in PBGui. Hier erledigst du den ersten Login, die Grundkonfiguration und die wichtigsten Laufzeitprüfungen, bevor du in die restliche Anwendung wechselst.

## Wofür die Seite da ist

Nutze die Welcome-Seite, um:

- dich mit dem aktuellen PBGui-Passwort anzumelden
- das Passwort zu ändern
- die lokalen PBv7-, PBv8- und optionalen PBv9-Pfade und Interpreter zu konfigurieren
- festzulegen, ob diese Maschine als **Master** oder **Slave** arbeitet
- zu prüfen, ob der API-Server die aktuelle Runtime-Konfiguration korrekt lesen kann

## Bereich Overview

Der Standardbereich **Overview** fasst den aktuellen lokalen Zustand zusammen:

- **Session**: ob du eingeloggt bist oder noch als Gast arbeitest
- **PB7**: ob die konfigurierte PBv7-Runtime verwendbar aussieht
- **PB8**: ob Source, V8-Config-Schema, Python, CLI und die kompilierte Rust-Erweiterung bereit sind
- **PB9**: eigenständige, automatisch aktualisierte Erkennung der optionalen V9-Quelle, des Schemas, von Python, CLI, Rust-Artefakt und Quell-Commit. **Detected** bezeichnet statische Befunde; vor der Ausführung wird die native Kompatibilität erneut geprüft. **Incomplete** bedeutet, dass Installation oder Update nicht erfolgreich abgeschlossen wurde.
- **Identity**: aktuelle Host-Rolle und konfigurierter Bot-Name
- **Runtime Status**: detaillierte Readiness-Pruefungen aus dem Backend
- **Login security**: aktive Login-Sperren und behaltene Brute-Force-Lockout-Historie
- **CPU, Memory, Disk, Uptime** (nach dem Login): aktuelle Systemwerte, alle 10 Sekunden aktualisiert. Memory zeigt zusaetzlich, wie viel RAM die PBGui-eigenen Prozesse belegen. Ein Klick auf eine Kachel oeffnet **System -> Storage**.
- **Speicherzeile**: freier Plattenplatz und wie viel sich laut dem letzten Hintergrund-Scan sicher aufraeumen laesst. Sie oeffnet die Storage-Uebersicht.

Ist die Platte zu mindestens 85 % voll (kritisch ab 95 %), sind weniger als 10 % Arbeitsspeicher frei oder ist mehr als die Haelfte des Swap belegt, zeigt die Issue-Liste eine Warnung mit Link zu Storage.

Dieser Bereich ist als schneller Kontrollpunkt nach dem ersten Start, nach Passwortwechseln oder nach Pfad-Anpassungen gedacht.

Die Browser-Authentifizierung verwendet ein geschuetztes HttpOnly-Session-Cookie statt eines Tokens in Seitenskripten oder URLs. Die Navigation richtet sich nach dem von der API gemeldeten Anmeldestatus. Im No-Login-Modus erhalten getrennte Browser eigene Sessions, auch hinter demselben Proxy oder derselben oeffentlichen IP-Adresse. Das Abmelden eines Browsers meldet die anderen nicht ab.

Der erste Seitenaufruf im No-Login-Modus stellt keine Session aus. Welcome richtet das Cookie mit einem Same-Origin-POST ein, auch ueber HTTP-LAN-Adressen. Schreibzugriffe im Browser und WebSockets erfordern exakt den PBGui-Origin; eine benachbarte Subdomain gilt nicht als gleich. Seiten koennen nur vom selben Origin eingebettet werden. Bei HTTP 403 hinter einem Reverse Proxy den sichtbaren Host und das vertrauenswuerdig weitergegebene Schema pruefen, statt die Kontrollen abzuschalten.

Die Problemliste zeigt ausserdem dauerhaft eine Sicherheitswarnung, wenn PBGui auf allen Interfaces lauscht und noch das bekannte alte Standardpasswort verwendet. PBGui kann externe NAT- oder Firewall-Regeln nicht selbst pruefen. Stelle daher sicher, dass der API-Port nur ueber VPN oder vertrauenswuerdige Netze erreichbar ist, oder setze ein individuelles Passwort. Neue Installer-Laeufe erzeugen automatisch ein individuelles Passwort; bei Remote-Installationen ist der PBGui-Port standardmaessig nur fuer das konfigurierte OpenVPN-Netz freigegeben.

Wenn wiederholte fehlgeschlagene Logins eine temporaere Sperre ausloesen, zeigt die Problemliste eine Warnung mit der letzten direkten Client-Adresse und dem Ereigniszeitpunkt. **Acknowledge** blendet diese Warnung global aus, waehrend Login-Sicherheitsstatus und behaltene Historie sichtbar bleiben. Ein neuerer Lockout aktiviert die Warnung automatisch erneut.

Wenn die Authentifizierung bewusst deaktiviert ist, zeigt jede Standalone-Seite dauerhaft einen roten Hinweis **NO LOGIN**. PBGui kann externe Firewall-Regeln nicht pruefen: Jeder, der die konfigurierte API-Adresse erreichen kann, besitzt vollen administrativen Zugriff.

## Bereich Setup

Im Bereich **Setup** bearbeitest du die Werte aus `pbgui.ini`.

Wichtige Felder:

- **Passivbot V7 path**: Stammverzeichnis des lokalen PBv7-Checkouts
- **Passivbot V7 python interpreter**: voller Pfad zur Python-Binary in der PBv7-Virtualenv
- **Passivbot V8 path**: Stammverzeichnis des lokalen PBv8-Checkouts
- **Passivbot V8 python interpreter**: voller Pfad zur Python-Binary in `venv_pb8`
- **Bot name**: lokale Bot-Identitaet von PBGui
- **Role**: **Master** waehlen, wenn dieser Host Remote-VPS verwaltet, sonst **Slave**

Mit den **Browse**-Buttons kannst du Verzeichnisse und den Python-Interpreter direkt aus dem Server-Dateisystem auswaehlen.

Der separate Bereich **Passivbot V9 Setup** nutzt die vorhandene PB9-Verwaltung
der Runtime-Pfade. **Save PB9 Paths** prüft beide Pfade und ihre Trennung von
PB7/PB8/PBGui vor dem atomaren Speichern. Leere beide Pfade, um den optionalen
Slot zu entfernen. Änderungen gelten für die nächste PB9-Operation ohne
PBRun-Neustart. Statusaktualisierungen erhalten ungespeicherte Eingaben in beiden
Setup-Bereichen. Ein Browser-Neuladen stellt Overview, Setup oder Password wieder
her, speichert aber keine ungespeicherten Feldwerte. Welcome beschreibt immer den
Host, der diese Seite bereitstellt, nicht den ausgewählten VPS-Host.

Wenn PB9-Pfade bereits separat konfiguriert wurden, duerfen
geaenderte PB7/PB8-Quellpfade den reservierten PB9-Quellbaum nicht ueberlappen.
Die Interpreter duerfen dessen Umgebung nicht gemeinsam verwenden. Ein Konflikt
lehnt den gesamten Speichervorgang ab; bisherige Einstellungen und Formulareingaben
bleiben zur Korrektur erhalten. Unveraenderte Pfade und unabhaengige Namens- oder
Rollenaenderungen erfordern keine funktionsfaehige PB9-Installation.

Die Rolle wird nach dem Speichern von neuen Arbeitszyklen uebernommen.
Aenderungen an PB7-Pfad, PB7-Interpreter oder Bot-Namen erfordern einen Neustart
des PBRun-Dienstes; die Speicherbestaetigung zeigt die jeweilige Apply-Semantik.
Änderungen an den PB8-Pfaden gelten ab der nächsten PB8-Operation ohne Neustart
von API oder PBRun. Welcome prüft die Dateien auf dem System. Bei der Installation
von PB8 führt der Installer zusätzlich die PB8-CLI aus und prüft den Rust-Import.

Auf einem Master mit eingerichtetem PB9 zeigt Welcome ungenutzte PB7- und
PB8-Versionen als **optional** an. Sobald du für eine Version einen Pfad
einträgst, prüft Welcome die Einrichtung und meldet fehlende Komponenten.
Ein fehlgeschlagenes PB8-Update bleibt sichtbar. Auf Mastern ohne PB9 werden
weiterhin PB7 und PB8 erwartet. Auf Slaves bleibt PB8 optional.

## Bereich Password

Die Aktion **Password** in der linken Sidebar oeffnet das Passwort-Formular.

Damit kannst du:

- das aktuelle Login-Passwort ersetzen
- den No-Login-Modus bewusst ueber **Disable Authentication** und dessen Sicherheitsbestaetigung aktivieren
- die Passwort-Authentifizierung durch Eingabe eines neuen Passworts wieder aktivieren

Ein leeres Passwort allein wird abgelehnt. Jeder Passwort- oder Auth-Modus-Wechsel widerruft bestehende Sessions und stellt dem aktuellen Browser eine neue Session aus. Zum Aendern dieser Einstellung musst du authentifiziert sein.

## Passwort vergessen?

Auf der Anmeldeseite zeigt **Forgot password?** die Anleitung an. Melde dich lokal oder per SSH als Eigentümer der Installation am Master an. Führe im PBGui-Verzeichnis `./setup/pbgui.sh reset-password` aus und gib das neue Passwort zweimal ein. Beide Eingaben bleiben unsichtbar. Das funktioniert auch bei fehlender oder beschädigter Anmeldedatei.

Der Reset aktiviert den Passwortschutz und widerruft alle Browser- und API-Sitzungen. Offene WebSockets schließen bei der nächsten Sitzungsprüfung. Melde dich mit dem neuen Passwort an. Ein Neustart ist nicht nötig.

PBGui speichert einen Argon2id-Hash. Beim ersten Lesen nach dem Update wird ein vorhandenes Klartextpasswort automatisch umgewandelt. Das Passwort bleibt gleich. Der Modus ohne Anmeldung bleibt erhalten, bis du ein Passwort setzt.

## Typischer Ablauf beim ersten Einrichten

1. Welcome-Seite oeffnen.
2. Mit dem aktuellen PBGui-Passwort einloggen.
3. Prüfe unter **Role** die Rolle des Rechners. Wähle für die Hauptinstallation **Master**.
4. Für einen neuen Master empfehlen wir, nur PB9 zu installieren. Prüfe unter **Runtime Status**, ob **PB9 detected** erscheint. Lass die Felder für PB7 und PB8 leer.
5. Falls PB9 fehlt, prüfe unter **Passivbot V9 Setup** den Quellpfad und den Python-Interpreter. Speichere Korrekturen mit **Save PB9 Paths**.
6. Falls du auch PB7 oder PB8 nutzt, trage für jede installierte Version Quellpfad und Interpreter ein. Speichere diese Angaben und Änderungen der Rolle mit **Save Setup**.

## Schnelle Fehlersuche

- **PB7 blocked**: der konfigurierte PBv7-Pfad oder Interpreter fehlt oder ist ungueltig
- **PB8 blocked/partial**: PBv8-Source, Schema, Interpreter, CLI oder Rust-Erweiterung fehlt oder ist ungueltig
- **Save Setup** bleibt deaktiviert: zuerst einloggen
- **Browse** funktioniert nicht: Authentifizierung und Server-Pfadrechte pruefen
- **Du willst nur das Passwort aendern**: die Sidebar-Aktion **Password** verwenden statt die Setup-Felder anzupassen

Login und Save Setup verarbeiten jeweils nur eine Anfrage. Nach einem Fehler werden die Eingabefelder wieder freigegeben.

Die Seitenleiste markiert den aktiven Passwortbereich. Wenn das Laden eines Serververzeichnisses fehlschlägt, zeigt der Dateibrowser den Fehler im Dialog an. Sie können einen anderen Pfad wählen oder den Dialog schließen.
