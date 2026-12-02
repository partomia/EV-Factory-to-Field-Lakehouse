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

**Status (2026-12-01):** stopped. Both CAI apps are stopped, `evx-uc01-service` is not deployed, NiFi
`EVX - Alert Router` is stopped, the nightly schedule is paused and the six streaming jobs are not running; data,
Kafka topics and checkpoints are kept. Before the stop the demo ran on the closed window through 2026-11-10, recon
with M2 built passed for 2026-11-06 through 2026-11-10, and the vision workbench rendered X-ray and film images
with IDBroker credentials fetched by Kerberos (SPNEGO) from the CAI session's ticket. Start with
`platform_ctl.py start`; the streams resume from their checkpoints.

Data is synthetic. Do not present it as a customer's production data.
