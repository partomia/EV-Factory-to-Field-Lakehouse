# EV Factory-to-Field Lakehouse

Synthetic EV battery factory-to-field lakehouse on Cloudera (CDE, Impala, CAI, Data Visualization).

| Topic | Where |
|---|---|
| Build plan and milestones | [PLAN.md](PLAN.md) |
| CAI model selection, gate and deployment | [README_CAI.md](README_CAI.md) |
| CAI demo notebook (train → gate → production) | [notebooks/cai_demo.ipynb](notebooks/cai_demo.ipynb) |
| CAI notebook: X-ray and film images through Spark, where the rule stops | [notebooks/xray_images_demo.ipynb](notebooks/xray_images_demo.ipynb) |
| Quality workbench (Streamlit on CAI) | subdomain `evx-workbench` on the federal CAI workspace |
| Vision & documents workbench (images, EDR) | subdomain `evx-vision` — `app/launch_vision_app.py` |
| Dashboards (Factory, Traceability, Fleet) | `dataviz/build_dashboard.py` |
| Sync CAI project from git | `python ci/setup_cai.py --run evx-uc01-00-sync-code` |
| M1 walkthrough on CAI | `python ci/setup_cai.py --run evx-walkthrough-check` → `outputs/walkthrough.log` |
| M1 presenter runbook | [docs/DEMO_RUNBOOK.md](docs/DEMO_RUNBOOK.md) |
| X-ray and film images through Spark, shortcomings, enhancement plan | [docs/XRAY_IMAGES_SPARK.md](docs/XRAY_IMAGES_SPARK.md) |
| Start / stop the live demo | `python scripts/platform_ctl.py status` then `start` or `stop` |
| M1 walkthrough check (Impala + CDV) | `.venv/bin/python scripts/m1_walkthrough_check.py` — [results](docs/M1_WALKTHROUGH_RESULTS.md) |

**Status (2026-11-30):** live on the closed window through 2026-11-10. Both CAI apps and `evx-uc01-service` are
up, NiFi `EVX - Alert Router` is running (hold processor stopped) and the six streaming jobs are running from their
checkpoints (restarted after a shared Kafka outage on 2026-11-26); the telemetry producer replayed 2026-11-06. The
nightly schedule is armed but does not fire: its window ended 2026-11-09 23:30 UTC. Recon with M2 built passes for
2026-11-06 through 2026-11-10. The vision workbench reads image bytes with IDBroker credentials fetched by
Kerberos (SPNEGO) from the CAI session's ticket: IDBroker accepts only `Negotiate`, so basic auth and the Knox
token path gave HTTP 401. A failed read shows its cause on the page. Stop with `platform_ctl.py stop`.

Data is synthetic. Do not present it as a customer's production data.
