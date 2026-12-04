# ezf-plugin-worker

[English documentation](README.md) · [Platform-Übersicht](../README_DE.md)

`ezf-plugin-worker` ist die prozessisolierte Runtime für eine Plugin-Shared-Library. Er verwendet
ABI V2 und `PluginExecutionCore`, spricht das begrenzte `PluginIpc`-Protokoll und leitet Datenbank-
und Logging-Capabilities an den Host-Broker weiter. Der Worker stellt weder die HTTP-API des
Backends bereit noch besitzt er die Plugin-Registry.

## Entwicklungsmodus ohne OS-Sandbox

Lokale Integrationstests können den Worker ausdrücklich ohne erzwungene Sandbox starten:

```bash
ezf-plugin-worker --ipc-socket /absoluter/pfad/zu/private.sock --allow-unconfined
```

Der Host muss zusätzlich `EZF_PLUGIN_ALLOW_UNCONFINED=1` freigeben. Dieser Modus meldet
`sandbox_enforced = false` und stellt keine produktive Isolationsgrenze dar.

## Erzwungene Plattformprofile

Der Worker richtet die Sandbox vor dem Laden von Plugin-Code ein, meldet aktive bzw. fehlende
Kontrollen über `SandboxReady` und beendet sich bei einem Setup-Fehler, statt still auf ungeschützte
Ausführung zurückzufallen.

### Linux (`x86_64`, `aarch64`)

- `DomainPlugin`: Landlock-Allowlist für schreibgeschützte Dateisystempfade, privates beschreibbares
  Plugin-Temp-Verzeichnis, seccomp-Einschränkungen für direkte Netzwerkzugriffe, Prozesserzeugung,
  Privileg-/Capability-Änderungen und Cross-Process-Signale, `no_new_privs`, Capability-Prüfung,
  FD-Bereinigung und `RLIMIT`-Grenzen. Datenbankzugriffe müssen über den Host-Capability-Broker
  laufen.
- `DataSourcePlugin`: dieselben Dateisystem-/Prozess-Einschränkungen sowie Landlock-Allowlist für
  TCP-Zielports. Die IP-basierte Egress-Allowlist und Einschränkungen für Nicht-TCP-Verkehr müssen
  durch Firewall, Container oder Netzwerk-Namespace des Deployments erzwungen werden. Der Worker
  prüft nur, ob der Betreiber diese Anforderung bestätigt hat; die Firewall-Regeln kann er nicht
  verifizieren. Für TCP-Portregeln benötigt DataSource Landlock ABI 4 oder neuer.

Der Worker muss als Nicht-Root-Benutzer und mit leeren Linux-Capability-Sets laufen.

### macOS (M1: nur `DomainPlugin`)

Der Worker aktiviert vor dem Laden der Plugin-Shared-Library ein Default-Deny-Seatbelt-/SBPL-Profil
prozessintern über `sandbox_init()`. Lesender Dateizugriff ist auf macOS-Runtime-Verzeichnisse, das
konfigurierte Plugin-Verzeichnis und explizit konfigurierte Read-/Library-Pfade begrenzt.
Schreibzugriff besteht nur auf das private Temp-Verzeichnis. Für die Auflösung seines absoluten
Pfads erhält Seatbelt auf den Pfad-Referenzverzeichnissen ausschließlich Metadaten-/Existenzzugriff
(`path-ancestors`), jedoch keinen Dateiinhalt- oder Verzeichnislisten-Zugriff. Netzwerkoperationen,
Prozessausführung und Prozesserzeugung werden verweigert. Zusätzlich schließt der Worker geerbte
Dateideskriptoren und setzt `RLIMIT_CORE=0`, `RLIMIT_NOFILE=128` sowie `RLIMIT_FSIZE=64 MiB`.

`DataSourcePlugin` wird unter macOS in M1 bewusst abgelehnt: Seatbelt stellt nicht dieselbe
Landlock-Allowlist für TCP-Zielports bereit. Die separate macOS-Egress-Policy ist Teil von M2.
Drittanbieter-Dynamic-Libraries müssen über `ProcessExecutorConfig.sandbox.library_paths` bzw.
`EZF_PLUGIN_SANDBOX_LIBRARY_PATHS` freigegeben werden; der Host übergibt diese Pfade unter macOS
über `DYLD_LIBRARY_PATH`.

**Kompatibilitätshinweis:** Apple kennzeichnet `sandbox_init()` als veraltet und veröffentlicht
SBPL nicht als stabile Drittanbieter-Policy-Sprache. Bei Fehlern beim Kompilieren oder Aktivieren
des Profils bricht der Worker geschlossen ab. Die Implementierung muss dennoch gegen jede
unterstützte macOS-Version und Architektur getestet werden.

CPU-/Speichergrenzen und eine Gesamtquote für Temp-Speicher bleiben auf beiden Plattformen
externe Kontrollen. `RLIMIT_FSIZE` begrenzt jede einzelne Datei, nicht den gesamten Temp-Speicher.
Der Worker legt keine dedizierte UID an und ändert die aktuelle Identität nicht.

## Host-Konfiguration

Der Process-Modus wird ausdrücklich aktiviert. Wenn Domain- und DataSource-Plugins gemeinsam
geladen werden, ist eine Profilzuordnung pro Plugin zu verwenden. Die Schlüssel müssen dem
kanonischen absoluten Pfad der Shared Library entsprechen:

```bash
export EZF_PLUGIN_EXECUTOR=process
export EZF_PLUGIN_WORKER_PATH=/absoluter/pfad/zu/ezf-plugin-worker
export EZF_PLUGIN_SANDBOX_PROFILES='{"/opt/ezf/plugins/VariantFilter/libvariant_filter.so":"domain_plugin","/opt/ezf/plugins/MolgenDB/libmolgendb.so":"data_source_plugin"}'
```

Für eine Domain-only-Entwicklungs-/Staging-Installation kann statt der Map
`EZF_PLUGIN_SANDBOX_PROFILE=domain_plugin` verwendet werden. `EZF_PLUGIN_ALLOW_UNCONFINED=1` ist
auf lokale Entwicklung zu beschränken.

Der Datei- und Bibliothekszugriff des Workers muss ausdrücklich konfiguriert werden:

- `EZF_PLUGIN_SANDBOX_READ_PATHS`: durch das Betriebssystem getrennte Liste konkreter
  Konfigurationsdateien oder eng begrenzter Verzeichnisse. Pfade werden schreibgeschützt
  freigegeben und erhalten nicht automatisch Rechte zum Laden dynamischer Bibliotheken. `/`,
  `/proc`, `/sys`, `/dev`, `/run` sowie breite `/etc`, `/home`, `/root`, `/var` und `/tmp`-Wurzeln
  werden abgelehnt.
- `EZF_PLUGIN_SANDBOX_LIBRARY_PATHS`: Liste vertrauenswürdiger dynamischer Bibliotheksverzeichnisse,
  die nicht für Gruppe oder Welt beschreibbar sein dürfen. Nur diese Pfade werden zum Aufbau von
  `LD_LIBRARY_PATH` (Linux) bzw. `DYLD_LIBRARY_PATH` (macOS) verwendet; geerbte Loader-Overrides
  werden nicht übernommen.
- `EZF_PLUGIN_WORKER_ENV_ALLOWLIST`: kommaseparierte Liste explizit zu übergebender
  Umgebungsvariablen. Loader-Overrides, `EZF_PLUGIN_*`, `PATH`, `HOME`, `TMPDIR`, `TMP`, `TEMP`
  und `RUSTFLAGS` sind verboten. Secret-/datenbankähnliche Namen werden für Domain-Plugins ebenfalls
  abgelehnt. Der Host setzt `HOME` und `TMPDIR` auf das private Temp-Verzeichnis. DataSource-Secrets
  sollen nur für dieses Profil und nur bei betrieblicher Notwendigkeit freigegeben werden.

Für DataSource-Plugins:

```bash
export EZF_PLUGIN_DATASOURCE_EGRESS_POLICY=externally-enforced
export EZF_PLUGIN_DATASOURCE_ALLOWED_TCP_PORTS=1433
```

Die TCP-Portliste wird durch Landlock (ABI 4+) erzwungen, stellt aber keine IP-Allowlist dar.
Firewall- oder Container-Regeln müssen sämtlichen erlaubten Netzwerkverkehr auf das Datenbankziel
und benötigte DNS-Resolver beschränken. Der Host protokolliert diese Kontrolle als
deploymentverwaltet. Wenn sich die Egress-Policy nicht garantieren lässt, sollte die DataSource in
einem separaten Container/Service oder über einen DB-Broker betrieben werden.

## Ressourcen- und Isolationsgrenzen

Beide Plattformimplementierungen setzen `RLIMIT_CORE=0`, `RLIMIT_NOFILE=128` und
`RLIMIT_FSIZE=64 MiB` (jeweils nur, wenn dadurch keine bereits strengere Grenze gelockert wird) und
schließen geerbte Dateideskriptoren bis auf Standardkanäle und IPC-Verbindungen. Linux aktiviert
zusätzlich `PR_SET_DUMPABLE=0` und `PR_SET_NO_NEW_PRIVS=1` und prüft leere Linux-Capability-Sets.
macOS verwendet Seatbelt als OS-Policy-Grenze; ein direktes Äquivalent für diese Linux-`prctl`- und
Capability-Kontrollen existiert dort nicht.

Der Worker richtet keine cgroups ein, erzeugt keinen User-Namespace, ändert nicht die UID, mountet
kein privates Dateisystem und setzt kein Gesamtlimit für temporären Speicher. Diese Kontrollen
müssen extern bereitgestellt werden und bleiben in `SandboxReady.missing_features` sichtbar.
Landlock/seccomp und Seatbelt sind Defense-in-Depth und keine vollständige virtuelle Maschine. Die
generische SQL-Policy des Host-Capability-Brokers bleibt eine separate Autorisierungsgrenze.

## Integrationstests

Aus dem Root des `EZF-Plugin-Platform`-Workspaces:

```bash
cargo test -p PluginWorker --test process_integration -- --test-threads=1
cargo test -p PluginHost --test dynamic_library_loader -- --test-threads=1
```

Der Linux-Integrationstest prüft entweder, dass Netzwerk-, Datei-, Prozess-, Signal- und
Capability-Operationen blockiert und private Temp-Schreibzugriffe erlaubt werden, oder dass der
Worker bei fehlender Kernel-Funktion geschlossen abbricht. Der macOS-Integrationstest muss
zusätzlich gesperrte Netzwerk-/Prozessoperationen, Dateisystem-Allowlist, dynamisches Laden des
Plugins, IPC-Kanal und private Temp-Schreibzugriffe auf jeder unterstützten macOS-Version und
Architektur prüfen.
