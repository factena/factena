# Factena – Backend-Readiness

**Analyse vom 01.01.2027 · Stand `0b23bc43cd` · Keine Produktionsfreigabe.**

Die gemeinsamen Stream-Operationen funktionieren im getesteten Ausschnitt. Die Treiber sind noch nicht austauschbar: Bei einem bereits bestätigten Write kann dieselbe Wiederholung je nach Backend als Erfolg oder Revisionskonflikt zurückkommen. Daneben melden einige RPCs Erfolg ohne Wirkung. Ein vollständiger öffentlicher Zugriffsschutz fehlt bei beiden.

## Direkter Vergleich

Node 26.15.1, offizieller Client 1.1.1, Nest-gRPC im Testprozess, echte Wegwerfcontainer mit PostgreSQL 16 bzw. MongoDB 7 (ein Replica-Set-Mitglied). **34 identische Fälle pro Backend bestanden, 68 erfolgreiche Ausführungen.** Abgleich nach Suite und Testtitel, nicht nur Anzahl. 6 Fälle je Backend bewusst nicht ausgeführt (Delete, Tombstone und Lesen eines tombstonierten Streams). Kein Test der öffentlichen Proxy-/TLS-Schicht, von HA oder von KurrentDB in diesem Lauf.

| Gemeinsame Tests | PostgreSQL | MongoDB |
|---|---:|---:|
| Append | 8 | 8 |
| BatchAppend | 3 | 3 |
| ReadAll | 7 | 7 |
| Subscriptions | 7 | 7 |
| Restart | 1 | 1 |
| Read | 4 | 4 |
| Stream metadata | 4 | 4 |

**Zusätzlicher SDK-Versuch, außerhalb der obigen Zählung:** Je Backend und Fall einen frischen Stream verwenden. Ein Event mit `NO_STREAM` schreiben oder nach einem Seed mit erwarteter Revision `0` anhängen. Nach dem ACK exakt dasselbe Event mit gleicher Vorbedingung noch einmal senden. Danach eine andere ID mit derselben veralteten Vorbedingung senden.

| Fall | PostgreSQL | MongoDB | Inhalt nach Kontrolle |
|---|---|---|---|
| `NO_STREAM` wiederholt | `WrongExpectedVersionError` | ACK | nur Original, Revision 0 |
| Revision `0` wiederholt | `WrongExpectedVersionError` | ACK | Seed und Original, Revisionen 0 und 1 |

Die andere ID wurde in allen Fällen abgewiesen. SDK-Readback prüfte IDs, Reihenfolge, Revision und Daten. Kein Duplikat beobachtet. Das ist eine serielle Beobachtung nach Erfolg, kein Beweis für einen verlorenen ACK, parallele Retries oder Exactly-once. Die zusätzliche Probe ist noch kein CI-Vertrag.

**Reproduktion der gemeinsamen Auswahl** aus dem Repository mit installierten Abhängigkeiten und Docker:

```sh
E2E_BACKEND=dev node --experimental-vm-modules node_modules/jest/bin/jest.js \
  --config test/jest-e2e.json --runInBand --runTestsByPath \
  test/streams.e2e-spec.ts test/mongodb/mongodb-contract.e2e-spec.ts \
  --testNamePattern='^Streams contract: .+ (Append |BatchAppend |ReadAll |Subscriptions |Restart |Stream metadata |Read (returns|reads|limits))'
```

## Abnahmematrix

[Quelldaten und Testnamen](backend-readiness.json). Die BR-IDs bezeichnen vorgeschlagene Anforderungen; `-A` ist der jeweilige offene Abnahmetest für beide Backends. P0 zuerst bearbeiten, P1 Semantik, P2 Betriebsnachweise. Alle gehören vor der Freigabe geprüft. Quellen sind Implementierungs- und Testhinweise, nicht automatisch Nachweise bestandener Tests. Keine Aussage über die Vollständigkeit fremder APIs.

### BR01 · Ehrliche gRPC-Funktionsliste (P0)

- **PostgreSQL:** Persistent Create protokolliert und gibt {} zurück. Discovery listet Gruppenfunktionen.
- **MongoDB:** Gruppenfunktionen gefiltert, Create explizit abgelehnt. Operations.Shutdown protokolliert nur, wie bei PostgreSQL.
- **Entscheidung:** Persistente Gruppen für 1.0 implementieren oder bei beiden ausschließen? Reguläre Stream-Abos bleiben im Kern.
- [ ] **BR01-A** Discovery und direkte RPCs am öffentlichen Server vergleichen. Nicht implementierte Methoden nie anbieten und direkt mit UNIMPLEMENTED ablehnen. Bei unterstützten Methoden die Wirkung nach Neustart belegen.

Belege: [server-features.controller.ts:99](../src/server-features/server-features.controller.ts#L99), [persistent-subscriptions.controller.ts:39](../src/persistent-subscriptions/persistent-subscriptions.controller.ts#L39), [persistent-subscriptions.controller.ts:175](../src/persistent-subscriptions/persistent-subscriptions.controller.ts#L175), [operations.controller.ts:88](../src/operations/operations.controller.ts#L88), [main.ts:199](../src/main.ts#L199)

### BR02 · Schreibwiederholung und Konkurrenz (P0)

- **PostgreSQL:** Im Versuch beide identischen Retries abgelehnt. Revisionskonflikt führt zum Rollback.
- **MongoDB:** Im Versuch beide Retries bestätigt. Erkennung ist an Bedingungen geknüpft und vergleicht IDs, nicht die Nutzdaten.
- **Entscheidung:** Welche Wiederholungen darf Factena bestätigen? NO_STREAM, exakte Revision, Teilbatch, geänderte Nutzdaten und ANY getrennt festlegen.
- [ ] **BR02-A** Mit zwei Prozessen beide Gewinnerreihenfolgen erzwingen. Genau ein Commit je konkurrierender Revision; bei verlorenem ACK mit gleichen IDs und bei abweichenden Daten die vereinbarte Antwort prüfen. IDs, Positionen, Revisionen und Inhalt unabhängig nachlesen.

Belege: [postgres-event-store.service.ts:210](../src/postgres/postgres-event-store.service.ts#L210), [mongodb-append-transaction.ts:219](../src/mongodb/mongodb-append-transaction.ts#L219), [mongodb-id-retry-compatibility.md:1](../doc/mongodb-id-retry-compatibility.md#L1), [mongodb-exact-contention-process.e2e-spec.ts:1](../test/mongodb/mongodb-exact-contention-process.e2e-spec.ts#L1)

### BR03 · Öffentlicher Zugriffsschutz (P0)

- **PostgreSQL:** Gesicherter öffentlicher Start nicht verfügbar.
- **MongoDB:** Nativer Sicherheitsvertrag noch nicht öffentlich aktiviert.
- [ ] **BR03-A** Mit TLS und echten Clients gültige, fehlende, falsche und widerrufene Rechte für Verwaltung, Lesen, Schreiben, Metadaten, $all und laufende Abos prüfen. Beide Ports und HTTP testen. Kein Datenabfluss, keine unerlaubte Mutation. Nur als vollständigen Modus freigeben.

Voraussetzung: BR01. Belege: [public-security-preflight.md:3](../doc/public-security-preflight.md#L3), [native-mongodb-security-contract.md:3](../doc/native-mongodb-security-contract.md#L3), [security.md:7](../website/docs/security.md#L7)

### BR04 · Streams und BatchAppend (P1)

- **PostgreSQL:** Gemeinsame Suite über Nest-Testserver.
- **MongoDB:** Gleiche Suite über separaten Nest-Testserver.
- [ ] **BR04-A** Gleiche Testnamen auf beiden produktiven Startpfaden. Fehler in der Batchmitte darf keine Teilmenge speichern; überlappende Batch-Antworten korrekt zuordnen. Grenzwerte und Abbruch ohne hängende Aufrufe prüfen.

Voraussetzung: BR02. Belege: [event-store-backend.ts:45](../src/event-store/event-store-backend.ts#L45), [streams-contract-suite.ts:37](../test/contracts/streams-contract-suite.ts#L37), [streams.e2e-spec.ts:8](../test/streams.e2e-spec.ts#L8), [mongodb-contract.e2e-spec.ts:4](../test/mongodb/mongodb-contract.e2e-spec.ts#L4), [mongodb-backend.ts:54](../test/mongodb/mongodb-backend.ts#L54)

### BR05 · Globale Ordnung und Abos (P1)

- **PostgreSQL:** Transaktionssperre vor INSERT. Sequenzlücken nach Rollback sind zulässig.
- **MongoDB:** Transaktionaler Zähler; Change Stream dient zur Benachrichtigung.
- [ ] **BR05-A** Ersten Writer vor Commit halten, zweiten starten; Commit und Rollback getrennt testen. Laufendes und wiederaufgenommenes $all sowie Stream-Abos gegen gespeicherte IDs und beide Positionsfelder vergleichen. Keine ausgelassenen Commits.

Voraussetzung: BR04. Belege: [postgres-global-order.md:3](../doc/postgres-global-order.md#L3), [postgres-event-store.service.ts:232](../src/postgres/postgres-event-store.service.ts#L232), [mongodb-append-transaction.ts:25](../src/mongodb/mongodb-append-transaction.ts#L25), [mongodb-subscription-notifier.ts:1](../src/mongodb/mongodb-subscription-notifier.ts#L1), [mongodb-all-cursor.e2e-spec.ts:1](../test/mongodb/mongodb-all-cursor.e2e-spec.ts#L1)

### BR06 · Löschen und Aufbewahrung (P1)

- **PostgreSQL:** Scavenge verwaltet aktive Läufe pro Instanz.
- **MongoDB:** Physische Bereinigung standardmäßig deaktiviert; unsicheres Opt-in ist kein Freigabenachweis.
- [ ] **BR06-A** In isolierten Datenbanken nach Freigabe: Soft Delete, Wiederanlage, Tombstone und Richtlinienwechsel gegen parallele Writes prüfen. Sichtbarkeit im Stream und in $all vor/nach physischer Bereinigung, letztes Event, Abbruch, Fehler und Wiederanlauf separat belegen.

Voraussetzung: BR02. Belege: [postgres-event-store.service.ts:654](../src/postgres/postgres-event-store.service.ts#L654), [mongodb-event-store-lifecycle.ts:49](../src/mongodb/mongodb-event-store-lifecycle.ts#L49), [mongodb-event-store.service.ts:760](../src/mongodb/mongodb-event-store.service.ts#L760), [architecture.md:92](../doc/architecture.md#L92), [scavenge-contract-suite.ts:1](../test/contracts/scavenge-contract-suite.ts#L1)

### BR07 · Grenzen und Fehlersemantik (P1)

- **PostgreSQL:** toNumber weist unsichere Ganzzahlen ab.
- **MongoDB:** safeInteger weist unsichere Werte ab. Linkauflösung bei $>-Events nicht unterstützt.
- **Entscheidung:** 64-Bit-Vollbereich oder dokumentierte sichere Teilmenge? Linkauflösung Teil des Vertrags?
- [ ] **BR07-A** Für Revision, Generation und beide Positionswerte die letzte erlaubte und erste abgelehnte Zahl prüfen; kein Runden und keine Teilwrites. Links und Filter mit wirklichen Link-Events testen. SDK-Fehler und gRPC-Status vergleichen.

Voraussetzung: BR01. Belege: [postgres-value.ts:9](../src/postgres/postgres-value.ts#L9), [mongodb-values.ts:6](../src/mongodb/mongodb-values.ts#L6), [mongodb-event-store-reader.ts:195](../src/mongodb/mongodb-event-store-reader.ts#L195), [postgres-safe-integer-limits.md:3](../doc/postgres-safe-integer-limits.md#L3)

### BR08 · Failover und Shutdown (P2)

- **PostgreSQL:** Test mit mehreren Adaptern an einer Datenbank ist kein DB-Failover.
- **MongoDB:** Spezielle Election-, Commit- und Shutdown-Tests vorhanden. Keine Mehrhostabnahme hier.
- **Entscheidung:** Zieltopologie, Replikationsgarantien und zulässige Ausfallzeit festlegen.
- [ ] **BR08-A** Auf getrennter Infrastruktur Primärwechsel vor und nach Commit, Prozessabbruch und Wiederverbindung prüfen. Alle bestätigten IDs erhalten; unklare Ergebnisse separat abgleichen. Abos ab Checkpoint vollständig; Ressourcen nach Shutdown frei.

Voraussetzung: BR05, BR06. Belege: [load-balanced-adapter.e2e-spec.ts:78](../test/load-balanced-adapter.e2e-spec.ts#L78), [mongodb-commit-flight-live.e2e-spec.ts:1](../test/mongodb/mongodb-commit-flight-live.e2e-spec.ts#L1), [mongodb-process-shutdown.e2e-spec.ts:1](../test/mongodb/mongodb-process-shutdown.e2e-spec.ts#L1)

### BR09 · Wiederherstellung (P2)

- **PostgreSQL:** Kein entsprechender PostgreSQL-Wiederherstellungsnachweis im geprüften Material.
- **MongoDB:** Experimentelles Runbook und Restore-Fixtures vorhanden.
- **Entscheidung:** Zielwerte für Datenverlust und Wiederherstellungszeit vereinbaren.
- [ ] **BR09-A** Unter Schreiblast sichern, in frischer Umgebung zurückspielen, Events, Revisionen, Indizes, ACLs und Checkpoints prüfen; danach weiterlesen und schreiben. RPO/RTO messen.

Voraussetzung: BR03, BR06. Belege: [mongodb-backup-restore-runbook.md:3](../doc/mongodb-backup-restore-runbook.md#L3), [mongodb-backup-restore.e2e-spec.ts:1](../test/mongodb/mongodb-backup-restore.e2e-spec.ts#L1), [postgres-infrastructure.service.ts:1](../src/postgres/postgres-infrastructure.service.ts#L1)

### BR10 · Betriebsdiagnose und Last (P2)

- **PostgreSQL:** Metrikpfad vorhanden; kein gleichwertiger Lastnachweis in dieser Analyse.
- **MongoDB:** Lokaler Standardlastbericht ist kein Vergleich mit gleicher Topologie.
- **Entscheidung:** Payload-Verteilung, Parallelität, Zeitbudget, Lastdauer und Grenzwerte noch offen.
- [ ] **BR10-A** Gleiche Ressourcen und Durabilität, alternierende Durchgänge gegen Referenz. 100.000 Events in ca. 1-MB-Appends auf einem und mehreren Streams; vollständiger Readback, ACK/unklar/Fehler, p95/p99, Abo-Verzug und Speicher. Bei Überlast begrenzte Warteschlangen, aussagekräftige Metriken und Erholung prüfen.

Voraussetzung: BR08. Belege: [adapter-stats.service.ts:207](../src/operations/adapter-stats.service.ts#L207), [README.md:3](../doc/benchmarks/mongodb-standard-load/README.md#L3), [architecture.md:95](../doc/architecture.md#L95), [soak-testing.md:1](../doc/soak-testing.md#L1)

## Nächster Abschluss

Zuerst BR01: Alle registrierten Methoden den tatsächlich angebotenen und implementierten Methoden gegenüberstellen. Besonders `PersistentSubscriptions.Create` sowie `Operations.Shutdown` direkt testen, nicht nur über die SDK-Erkennung. Bis zur Implementierung weder Erfolg vortäuschen noch Unterstützung melden. Der Nachweis einer ehrlichen Ablehnung ersetzt keine Umsetzung, falls die Funktion für 1.0 beschlossen wird. Parallel das Soll für BR02 festlegen, bevor das Verhalten eines Backends zum Maßstab für das andere wird.
