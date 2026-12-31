# modbus_data_platform

A **simulated factory** (a pump, a motor and a chiller) speaks Modbus over RS-232. The readings are translated to
OPC UA, stored in a versioned data lake (lakeFS), cleaned and verified by quality *gates*, aggregated into business
KPIs and used by ML models that predict failures. Everything runs on two zero-cost Kubernetes clusters — a laptop
(local) and a free Oracle Cloud VM (production) — delivered via GitOps from the
[platform](https://github.com/elwarrior100/platform) repository.

The core idea is **Write-Audit-Publish**: nothing reaches the lake's `main` without passing a gate, and what is
published to the business is a gold *release* with tag and manifest, with rollback in under a second. G2 (silver),
G3 (gold), the releases and the ML models are **enforced by lakeFS** (hooks); G1 (bronze) is enforced only by the
writer. The hooks protect against mistakes and writes outside the pipeline, not against a holder of the lakeFS admin
key. Today that key is held by the writer, Airflow tasks, the read-only ops jobs on Oracle and the GC; the collector
does not have it ([ADR-030](docs/adr/030-identidades-no-lakefs.md), option A accepted on 10-12; per-component
identities deferred).

## Status (2026-12-23)

| Phase | What | Status |
|---|---|---|
| 0–2 | Foundations; Modbus RS-232 simulator; OPC UA gateway | ✅ |
| 3 | Ingestion (collector, durable spool, writer) and bronze with gate G1 | ✅ |
| 4 | Hourly silver in Airflow (idempotent, backfill = incremental) | ✅ |
| 5 | Gate G2, lakeFS hooks, OpenMetadata (catalog, OPC UA → dashboard lineage, glossary) | ✅ |
| 6 | Gold, gate G3, releases with tag + manifest + `LATEST_STABLE` (rollback in 0.33 s) | ✅ |
| 7 | Grafana *live* (p95 2.1 s on Oracle), quality dashboard, executive Superset (business questions answered with clicks, without ad-hoc SQL) | ✅ completed on 13-12: week of memory monitoring on Oracle (peak 69.9% RAM, average 47.9%) |
| 8 | Time-series ML: T1 failure in 6 h, T2 temperature, T4 wear (beat the baseline); live validation | 🟡 running for ~1 month |
| 9 | Hardening: backups, restore drills, from-scratch rebuild in 1 h 37 min (≤ 2 h, drilled on the local cluster), this README | ✅ software and data; ⬜ new Oracle VM not drilled (would leave the free tier), no Loki |
| 10 | Own interface (instead of Grafana), in the `industrial-ui` repository (ADR-029) | ✅ completed on 20-12: DoD measured on Oracle (p95 3.29 s, 57 MiB, 0 differences vs Superset) |

The full plan, with the *Definition of Done* of each phase, is in [docs/PLAN.md](docs/PLAN.md); each technical
choice with real alternatives has an ADR in [docs/adr/](docs/adr/).

## Architecture

```mermaid
flowchart LR
  subgraph OT["OT (pod ot-edge)"]
    SIM["Modbus simulator<br/>pump · motor · chiller<br/>variable load, random failures"]
    GW["Gateway<br/>Modbus RTU → OPC UA"]
    SIM -- "RS-232 (virtual serial pair)" --> GW
  end
  subgraph ING["Ingestion"]
    COL["Collector<br/>OPC UA subscriptions"]
    SPOOL[("Spool<br/>PostgreSQL")]
    WR["Writer<br/>batches + gate G1"]
    COL --> SPOOL --> WR
  end
  subgraph LAKE["lakeFS + SeaweedFS (S3)"]
    BR["bronze"] --> SV["silver<br/>gate G2"] --> GD["gold<br/>gate G3 + releases"]
  end
  subgraph OUT["Consumption"]
    PG[("Postgres serving<br/>gold.* · ml.* · quality.*")]
    SUP["Superset<br/>KPIs + predictions"]
    GRA["Grafana<br/>live + quality"]
    OM["OpenMetadata<br/>catalog and lineage"]
  end
  GW -- "OPC UA" --> COL
  WR -- "commit per batch" --> BR
  SPOOL -. "trigger: live path" .-> GRA
  GD --> PG --> SUP
  PG --> GRA
  GD -. "catalog_sync" .-> OM
  ML["ml_hourly<br/>provisional gold → approved models"] --> PG
  SV --> ML
```

- **Airflow** runs the silver hourly (`silver_hourly`, :25), the gold once a day (`gold_daily`, 02:40, with the
  release and the copy to Postgres), the ML inference (`ml_hourly`, :40) and the catalog sync (`catalog_sync`,
  03:05).
- **Gates:** G1 in the writer (batch by batch), G2 on the silver (completeness, validity, freshness, stuck
  sensors), G3 on the gold (reconciliation with the silver, plausible KPIs, drift). The lakeFS hooks refuse any
  merge of silver or gold without the corresponding gate's attestation
  ([docs/gates-contract.md](docs/gates-contract.md)); bronze has no hook (G1 runs in the writer before the merge,
  and nothing in lakeFS enforces it).
- **Zero cost:** everything fits in Oracle's *Always Free* (2 OCPU, 12 GB); a cost guard shuts the VM down when
  spend reaches €1 in the month.

## Repository structure

| Directory | Contents |
|---|---|
| `ot/simulator/` | the Modbus simulator (per-asset physics, weekly plan, scenarios, `GET /truth`) |
| `ot/gateway/` | the Modbus RTU → OPC UA gateway (addressing, units, communication status) |
| `ingest/` | the OPC UA collector, the PostgreSQL spool, the writer to bronze and gate G1 |
| `pipelines/src/silver/`, `gold/` | bronze → silver (G2) and silver → gold (G3), releases, catalog, BI Postgres |
| `pipelines/src/ml/` | point-in-time features, labels, baselines, models, inference, live validation, leakage audit |
| `pipelines/dags/` | the Airflow DAGs (read directly from git, pinned to a commit by the platform) |
| `pipelines/tools/` | the simulated-history generator for ML (`ml_history.py`) |
| `quality/` | the lakeFS Lua hooks and the installer |
| `tests/phaseN/` | the end-to-end tests of each phase (against a real cluster) |
| `docs/` | the PLAN, the ADRs, the contracts (bronze, silver, gates), the Modbus register map and the guides with images |

The images (`ot-edge`, `ingest`, `pipelines`) are built by CI on `main` and published to GHCR; the
[platform](https://github.com/elwarrior100/platform) chooses which commit runs in each environment.

## Demo (local cluster)

Requires the platform's local cluster running (platform README, "Bootstrap: local cluster from zero").

1. **Start the VM** (and always stop it this way, never by closing the Mac):
   ```bash
   cd ../platform && ./scripts/vm-start.sh
   ```
2. **Open the interfaces:** Grafana at <http://grafana.localhost> (the "Modbus · Live" and quality dashboards),
   Superset at <http://superset.localhost> ("Fábrica — KPIs executivos", with the ML failure risk), Airflow at
   <http://airflow.localhost>, lakeFS at <http://lakefs.localhost>. `../platform/scripts/ui.sh` opens tunnels when
   needed; the passwords are in the vault (`../platform/scripts/vault-get.sh`).
3. **Watch the live path:** in Grafana, readings arrive ~2 s after the simulator produces them.
4. **Inject a failure with precursors** (a 3 h drift on the pump, which accelerates at the end and ends in a
   fault):
   ```bash
   kubectl -n ot port-forward svc/ot-edge 18080:8080 &
   curl -s -X POST localhost:18080/scenarios -H 'Content-Type: application/json' \
     -d '{"asset": "PUMP-01", "kind": "drift", "duration_s": 10800, "params": {"shape": 3, "hold_s": 1800}}'
   curl -s localhost:18080/truth          # truth log: what was injected and when
   ```
5. **Follow along:**
   - Grafana *live*: the bearing's vibration and temperature rise;
   - hourly, `ml_hourly` writes the failure risk for the next 6 h — in Superset, the chart
     "Risco de avaria nas próximas 6 h" should cross the threshold before the failure (the model warns, on
     average, ~3.8 h ahead);
   - when the ramp ends, the pump enters `FAULT`: it is a failure in the day's gold (availability, MTBF, MTTR);
   - the next day, `gold_daily` cuts the release, and `ml.validation` counts whether the failure was caught in
     time.
6. **See a gate refuse:** a 15 min communication failure makes G2 refuse the hour (fewer than 80% of minutes with
   data) — that hour's silver never reaches `main`:
   ```bash
   curl -s -X POST localhost:18080/scenarios -H 'Content-Type: application/json' \
     -d '{"asset": "*", "kind": "comms_gap", "duration_s": 900}'
   ```
   The result appears in Grafana's quality dashboard and in OpenMetadata (G2-01 history).
7. **Roll back a release** (`LATEST_STABLE` goes back to the previous approved release; Superset changes in the
   same instant):
   ```bash
   cd pipelines && uv run python -m gold.release rollback     # with the cluster's LAKEFS_* variables
   ```

## Development

Each package has its tests and runs with [uv](https://docs.astral.sh/uv/):
```bash
cd ot/simulator && uv run pytest -q
cd ot/gateway && uv run pytest -q
cd ingest && uv run pytest -q
cd pipelines && uv run pytest -q        # tests requiring a real lakeFS skip when credentials are absent
```
CI runs the four test suites on every push to `main` and `test`, on every pull request and on manual dispatch (plus
the `integration` job, with a real lakeFS, SeaweedFS and TimescaleDB). On pushes and pull requests it also builds,
smokes and scans (Trivy) the images; only pushes to `main` publish them to GHCR.

## Further reading

- [docs/PLAN.md](docs/PLAN.md) — the plan and the status of each phase.
- [docs/diario.md](docs/diario.md) — the chronological log of what was done (measurements, incidents).
- [docs/adr/README.md](docs/adr/README.md) — the index of the decisions (ADRs) and the status of each one.
- [docs/adr/](docs/adr/) — the decisions: ingestion (006), silver (007), gates (008), gold and releases (019),
  dashboard (026), ML (027), rebuild drill (028), among others.
- [docs/GUIA.md](docs/GUIA.md) and the per-phase guides — explanations with images (`docs/img-*.svg`).
- [docs/register-map.md](docs/register-map.md), [docs/opcua-address-space.md](docs/opcua-address-space.md),
  [docs/bronze-contract.md](docs/bronze-contract.md), [docs/silver-contract.md](docs/silver-contract.md),
  [docs/gates-contract.md](docs/gates-contract.md) — the contracts between the pieces.
- The [platform](https://github.com/elwarrior100/platform) repository — the clusters, GitOps, secrets, backups and
  the operations runbook.
