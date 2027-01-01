# factena env – Entwicklungsumgebungen für Factena

**Status:** M1–M4 umgesetzt und geprüft. Die freie YAML-Konfiguration ist ein separater Entwurf, kein implementiertes Dateiformat. [Einrichtung und Bedienung](../deploy/README.md#environment-quickstart).

## Ziel

Nach einmaliger Einrichtung startet ein Befehl eine erreichbare Umgebung mit dem aktuellen Adapter. Ein weiterer baut sie gezielt wieder ab. Das Terminal bleibt frei. Niemand muss Portweiterleitungen verwalten oder beim Beenden wissen, wie die Umgebung gestartet wurde.

Ausgangspunkt: [deploy/run.cjs](../deploy/run.cjs) ruft Helm ohne vorherigen Image-Build oder k3d-Import auf, wartet bis zu acht Minuten und hält anschließend Portweiterleitungen offen. Der bisherige Stopp setzt `paused=true`. Künftig sind Pausieren und Abbau getrennte Aktionen.

## Bedienung

```bash
# Kubernetes: einmalige Einrichtung, danach parallele Umgebungen
factena env setup
factena env up postgres
factena env up mongodb

# Docker Compose ohne Cluster
factena env up postgres --runtime compose --name comparison
factena env up mongodb --runtime compose --name benchmark

# Nur den Adapter als lokalen Prozess, vorhandene DB über DATABASE_URL
factena env up postgres --runtime local --name myapp

# Betrieb über den Namen der Umgebung
factena env list
factena env status mongodb
factena env logs mongodb
factena env url mongodb
factena env restart mongodb
factena env stop mongodb
factena env up mongodb
factena env down mongodb
factena env destroy mongodb
```

Ohne `--name` dient der Profilname als Umgebungsname. Mehrere Instanzen desselben Backends erhalten eigene Namen. Ein bestehender Name darf nicht stillschweigend auf eine andere Runtime, einen anderen Cluster oder ein anderes Backend zeigen. `list` zeigt Name, Backend, Runtime und tatsächlichen Zustand. `url` liefert die Client-URL ohne Begleittext oder Zugangsdaten.

## Start und Aktualisierung

1. Konfiguration auflösen, Ziel und Eigentümerschaft prüfen. Nur die für die gewählte Runtime nötigen Werkzeuge voraussetzen.
2. Für Container den aktuellen Arbeitsstand mit Build-Cache bauen. Auch nicht eingecheckte Änderungen berücksichtigen. Dem Ergebnis einen eindeutigen Image-Tag geben. Bei k3d vor dem Rollout in den Zielcluster importieren. Lokal den Adapter direkt bauen und als verwalteten Node.js-Prozess starten.
3. Verwaltete Datenbank bereitstellen und Betriebsbereitschaft prüfen. Bei MongoDB ein Replica Set initialisieren und auf einen schreibbaren Primary warten. Bei externer Datenbank nur Verbindung und Voraussetzungen prüfen.
4. Adapter ausrollen, tatsächlich laufende Version prüfen und Endpunkt ermitteln. Die ausgegebene URL mit dem offiziellen `@kurrent/kurrentdb-client` vom Host aus über einen lesenden Aufruf prüfen. Ein laufender Pod allein genügt nicht.
5. Runtime, Backend, Ziel, Client-URL und passenden Abbaubefehl ausgeben. Das Kommando endet; laufende Logs gibt es nur auf ausdrücklichen Aufruf.

Jede Phase zeigt Fortschritt und hat ein Zeitlimit. Bei Fehlern: betroffene Phase, bereinigte Diagnose, verbleibende Ressourcen und nächster sinnvoller Befehl. Kein stiller Rückfall auf ein altes Image oder einen Port-Forward. Ein erneutes `up` aktualisiert dieselbe Umgebung ohne Datenverlust. Nach Abbruch müssen `status`, `up` und `down` auch mit teilweise erstellten Ressourcen umgehen können.

## Lebenszyklus und Daten

- **`stop`** pausiert den Betrieb. Infrastruktur und Daten bleiben erhalten. `up` nimmt die Umgebung wieder in Betrieb.
- **`restart`** startet die vorhandene Umgebung mit ihrer bisherigen Konfiguration neu. Für einen neuen Quellstand dient `up`.
- **`down`** beendet den Adapter kontrolliert und entfernt die eigenen Laufzeitressourcen einschließlich Routen und verwalteter Datenbankprozesse. Persistente Daten bleiben für das nächste `up` unter demselben Namen erhalten.
- **`destroy`** zeigt vorab Ziel und betroffene eigene Speicherressourcen. Erst nach ausdrücklicher Bestätigung entfernt es auch diese Daten. Das muss auch nach `down` möglich sein.

Zuerst Lastgeneratoren und neue Anfragen stoppen, dann laufende Adapterarbeit abschließen und Verbindungen schließen. Erst danach die verwaltete Datenbank beenden. Das tatsächliche Ende prüfen. Bei unbestätigtem Shutdown keinen Erfolg melden. Andere Umgebungen, gemeinsam genutzte Infrastruktur und externe Datenbanken bleiben unangetastet. Insbesondere darf das Löschen eines Namespace bei `down` keine aufbewahrten Volumes mitlöschen.

## Erreichbarkeit

**Kubernetes:** `factena env setup` prüft Traefik, die Erreichbarkeit des k3d-Loadbalancers vom Host, Namensauflösung und Zertifikatsvertrauen. Beim untersuchten Cluster war nur der Kubernetes-API-Port veröffentlicht. Änderungen an Cluster, Portfreigaben oder Vertrauensspeicher erst nach Freigabe. Keine automatische Neuerstellung eines bestehenden Clusters.

Je Umgebung eine eigene Route über den gemeinsamen Ingress. Beispiel: `kurrentdb://mongodb.adapter.localhost:8443`. TLS mit vertrauenswürdiger Entwicklungs-CA vom Client bis Traefik, gRPC über HTTP/2 und bei unverschlüsseltem internem Adapter h2c zum Dienst. Keine abgeschaltete Zertifikatsprüfung. Lange Subscriptions über die tatsächliche Route testen. Grafana und Labor erhalten bei Bedarf eigene, je Umgebung eindeutige Hosts.

**Compose und lokal:** automatisch zugewiesene Loopback-Ports ohne separaten Proxy. Keine Veröffentlichung ins LAN oder Internet als Standard. Die tatsächlich geprüfte URL ist maßgeblich, nicht eine fest angenommene Portnummer.

## Konfiguration und Architektur

Optionale `factena.yaml` im Repository, Beispiel:

```yaml
defaults:
  runtime: kubernetes
  backend: postgres
  build: auto

kubernetes:
  context: k3d-k3s-default
  domain: adapter.localhost
  ingress: traefik

environments:
  postgres:
    backend: postgres
  mongodb:
    backend: mongodb
  local-dev:
    runtime: local
    backend: postgres
    database:
      external: true
      urlFromEnv: DATABASE_URL
```

Damit startet `factena env up local-dev` nur den Adapter. Geheimnisse gehören weder in die versionierte Konfiguration noch in Statusdaten, Prozessargumente oder Logs.

Ein gemeinsamer **Environment Manager** löst Profile auf, koordiniert Start und Abbau und verwaltet die Zuordnung von Namen zu Ressourcen. Drei Provider setzen denselben Lebenszyklus um:

- **Kubernetes:** Helm-Release und Namespace je Umgebung, k3d-Image-Import, Traefik-Routen und getrennt verwalteter persistenter Speicher.
- **Compose:** eigenes Projekt mit isoliertem Netzwerk und benannten Volumes je Umgebung.
- **Local:** eigener Node.js-Prozess mit überprüfbarer Prozessidentität und externer Datenbank. Keine Abhängigkeit von Docker oder Kubernetes.

Build, Verbindungsprüfung, Endpunktermittlung und Ausgabe nutzen gemeinsame Komponenten. Lokale Zustandsdaten dienen der Zuordnung, nicht als Beweis für laufende Ressourcen. Vor Aktionen mit Kubernetes, Docker oder dem Betriebssystem abgleichen. Bei widersprüchlicher Identität abbrechen statt fremde Ressourcen zu verändern.

## Integration und Testlabor

```bash
factena env up mongodb                 # Adapter und Datenbank
factena env up mongodb --monitoring    # zusätzlich Monitoring
factena env up mongodb --lab           # vollständiges Labor, zunächst ohne Last
factena test --env mongodb
factena trace --env mongodb
factena env list --json
```

`factena env` stellt die Umgebung bereit. `factena lab` steuert Testszenarien, Last und Chaos ausschließlich auf ausdrücklichen Aufruf. `--json` liefert strukturierte Ergebnisse für Skripte und Agenten; Fortschrittsmeldungen bleiben davon getrennt.

Die npm-Skripte delegieren ohne eigene Deployment-Logik an die repo-lokale CLI. Eine global installierte `factena` darf nicht nötig sein.

- `npm run start` → `factena env up postgres`
- `npm run start:mongodb` → `factena env up mongodb`
- `npm run stop` → `factena env down postgres` (bewusst vollständiger Abbau statt Pause)
- `npm run status` → `factena env list`

## Meilensteine und Abnahme

### M1 – Kubernetes

- [x] PostgreSQL und MongoDB parallel in k3d starten. Beide ausgegebenen URLs mit dem offiziellen Client für Schreiben, Lesen und Subscription prüfen, ohne Portweiterleitung.
- [x] Nach lokaler Quelländerung über `npm run start` den neuen Build, Import und tatsächlich laufenden Image-Stand nachweisen. Vorherige Daten bleiben lesbar.
- [x] Eine Umgebung pausieren, wieder starten und abbauen. Die zweite bleibt erreichbar. Nach erneutem `up` sind die Daten der ersten vorhanden.
- [x] Abbruch, fehlerhaften Import und nicht bereite Datenbank testen. Fehler sind zeitlich begrenzt, verständlich und hinterlassen einen gezielt aufräumbaren Zustand.
- [x] `destroy` nur an einer isolierten Testumgebung prüfen: Abbruch der Bestätigung erhält Daten; bestätigte Löschung entfernt ausschließlich eigene Ressourcen.

**Abnahme M1:** Auf `k3d-k3s-default` über die gemeinsame Loopback-Bridge zu Traefik (8443, TLS, kein `kubectl port-forward`). Offizieller Client: `node cli/test/env-smoke.mjs <name>` schreibt Testereignisse, prüft Lesen und Live-Zustellung und gibt eine ID für `node cli/test/env-smoke.mjs <name> <id>` nach einem Neustart aus. Nur auf Testdaten anwenden. Beide Backends wurden nach `down` erneut gelesen. Ein abgebrochener Build, ein absichtlich ungültiges k3d-Importziel und ein MongoDB-Readiness-Timeout ließen sich gezielt aufräumen. `destroy` löscht nach Bestätigung auch das aufbewahrte PostgreSQL-Secret, reserviert aber den leeren Namespace. Kein Nachweis für HA oder Produktionsbetrieb.

### M2 – Docker Compose

- [x] Beide Backends ohne Cluster mit denselben Befehlen betreiben. Parallele Projekte kollidieren weder bei Ports noch bei Netzwerken oder Volumes.
- [x] URL, Aktualisierung, Datenbestand nach `down` und gezielten Abbau wie in M1 prüfen.

**Abnahme M2:** Beide Backends liefen gleichzeitig mit deaktivierter Kubernetes-Konfiguration in getrennten Compose-Projekten. Der offizielle Client hat Schreiben, Lesen und Live-Subscriptions über unterschiedliche Loopback-Ports geprüft. Die ursprünglichen Ereignisse waren nach Update, Pause/Restart und `down`/`up` lesbar. Ein abgebrochenes `destroy` behielt die Volumes; nach Bestätigung verschwanden ausschließlich die Testressourcen. [Bedienung und Wiederholung](../deploy/README.md#managed-docker-compose-environments).

### M3 – Standalone

- [x] Ohne Docker und Kubernetes gegen vorhandenes PostgreSQL sowie externes MongoDB Replica Set starten und über die ausgegebene URL testen.
- [x] Nach `down` ist der eigene Prozess beendet, der Port frei und die externe Datenbank weiterhin mit ihren Daten verfügbar. Veraltete Prozessdaten führen nicht zum Beenden fremder Prozesse.

**Abnahme M3:** Beide Node-Adapter liefen unter Linux ohne Docker- oder Kubernetes-CLI im Suchpfad. Separate Testcontainer stellten nur die externen Datenbanken bereit. Der offizielle Client bestätigte Schreiben, Lesen und Live-Zustellung sowie die ursprünglichen Event-IDs nach `restart` und `down`/`up`. PID und Port wurden nach dem Abbau geprüft. Auch nach `destroy` liefen beide Datenbanken weiter. [Standalone einrichten](../deploy/README.md#standalone-node-adapter-with-an-external-database).

### M4 – Integration

- [x] `test` und `trace` finden per `--env` den richtigen Endpunkt. Maschinenlesbare Ausgaben lassen sich ohne Logfilter verarbeiten.
- [x] Standardstart enthält keine Labordienste. Monitoring und Labor sind gezielt zuschaltbar. Nach Start oder Neustart läuft keine unbeauftragte Last.
- [x] Schnellstart für alle Runtimes, npm-Kurzbefehle und Wiederanlauf nach Fehlern aus einem frischen Checkout prüfen und dokumentieren.

**Abnahme M4:** Frischer lokaler Klon mit M4-Arbeitsstand und `npm ci` in Root und CLI. Standalone nach unerreichbarer DB, Compose nach Pause und k3d nach Abbau wieder gestartet. JSON direkt geparst. Über Traefik mit TLS wurden SDK-Aufrufe und Trace einschließlich gRPC-Trailern geprüft. Standardstart ohne Zusatzdienste, Monitoring mit aktivem Prometheus-Scrape und Grafana-Dashboard, Labor mit zwei inaktiven Workern und Toxiproxy ohne Fehlerregeln. Expliziter 30-Sekunden-Smoke: PASS, 1.178 bestätigte Events, 129 Lesevorgänge, keine Anomalien. Nach Neustart keine Jobs, Worker-Artefakte oder Fehlerregeln. [Labor bedienen](../deploy/README.md#monitoring-and-lab-on-k3d).