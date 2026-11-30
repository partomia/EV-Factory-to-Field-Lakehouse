# X-ray and film images in the Spark layer

How a cell X-ray or an electrode film image travels from the landing zone to the gold layer and the
Vision workbench with Spark alone (Cloudera Data Engineering jobs, Iceberg tables): what that gives you, where it
stops, and what to build next. The model is the OGX drone video document
([`docs/DRONE_VIDEO_SPARK.md`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/docs/DRONE_VIDEO_SPARK.md)),
which already has the CAI image layer that this project does not; that part is the learning reference for the
enhancement plan at the end.

The Spark jobs need only PySpark and the Python standard library (no numpy, Pillow or OpenCV on the executors).
Unlike OGX, EVX decodes the pixels in that constraint: the QC images are small 8-bit grayscale PNGs, and
`extract/png.py` reads them with `zlib` and `struct`.

Counts below are from the live tables on 2026-11-30 (history 2026-02-09 .. 2026-11-10). Data is synthetic.

The notebook [`notebooks/xray_images_demo.ipynb`](../notebooks/xray_images_demo.ipynb) walks the same path live on
CAI: the same queries, the same decode and measurement on real images, and the stress test of Step 8.

## What lands

| Source | Files | When | Contract |
|---|---|---|---|
| `landing/qc_xray/<date>/<cell_id>.png` | 128 x 128 cell cross-section: jelly-roll rings, can wall, sensor speckle, and a saturated square at the can edge when the electrode overhangs | every graded REJECT cell plus a 1 % random sample (`cell.image_sample_rate`) | `contracts/objects/png.json`: PNG signature, chunk CRCs, IHDR 8-bit grayscale, IDAT inflates to the IHDR size, IEND present, at least 100 bytes |
| `landing/qc_film/<date>/<segment>.png` | 160 x 64 electrode film: bright near-vertical streaks, a saturated 20 x 20 coating-defect patch above score 0.6 | every film FAIL plus a 5x sample | same contract |
| QC verdict rows (MES export and `evx.factory.qc`) | `cell_id`, verdict, defect code, score, vendor `bbox`, `image_ref` | every inspection, imaged or not | `contracts/sources/cell_qc_inspection.json` |

The verdict row is the image's sidecar: it names the cell, carries the inspection station's own judgement and
points to the PNG through `image_ref`. Images come from `generators/factory.py` (`xray_png`, `film_png`), drawn
from each cell's planted overhang (`config/lakehouse.json` `cell.xray_overhang_threshold` 1.0,
`xray_fail_rate` 0.9 %, `subthreshold_overhang_rate` 0.3 %).

| | X-ray | Film |
|---|---:|---:|
| QC verdict rows in gold | 1,047,990 | 9,900 |
| PNGs landed and catalogued | 40,220 | 617 |
| VALID in bronze | 40,218 | 617 |
| QUARANTINED (`PNG_TRUNCATED`) | 2 | 0 |
| measured in silver | 40,218 | 617 |

Planted faults the pipeline must catch:

- **Corrupt X-ray PNG** (fault 3, `corrupt_xray_png` on 2026-10-12 and 2026-11-08): the file is cut to a third of
  its bytes. Bronze quarantines it; the verdict row is kept and gold marks it `image_status = MISSING`.
- **Sub-threshold overhang** (planted cause, 0.3 % of cells): overhang between 0.86 and 0.99 of the threshold.
  The station passes the cell, but the overhang is drawn in the image, so the pixels show what the verdict hides.

## The Spark pipeline, stage by stage

The nightly Airflow DAG (`cde/dags/evx_dag.py`) runs land, bronze, extract, silver, master, gold, use cases,
recon and freshness for one business date. The images touch these stages:

```
landing/qc_xray|qc_film/<date>/*.png  (+ _manifest.json with sha256)
   │  ingest_bronze.py          binaryFile: fingerprint + validate on the executors, store by hash, catalogue
   ▼
raw/png/<sha256>.png  +  bronze.doc_object   (+ bronze.quarantine)
   │  extract_unstructured.py   binaryFile + mapPartitions: decode pixels, measure
   ▼
silver.qc_image_metric   (status EXTRACTED | FAILED)
   │  build_gold.py             latest measurement per cell and inspection, joined to the verdict row
   ▼
gold.fact_qc_inspection  (verdict, score, vendor bbox, overhang_px, overhang_box, image_status)
   │  sql/semantic/22_media_xray.sql      + genealogy + vehicle + pack risk
   ▼
semantic.media_xray  ──►  Vision workbench (Cell X-ray viewer)          recon.py ──► ref.recon_result
```

Databases are `rsingh_evx_{bronze,silver,master,gold,features,semantic,ref}`; every table is Iceberg.

### 1. Bronze: validate, fingerprint, store (`cde/jobs/ingest_bronze.py`)

- **Read on the executors.** `binaryFile` with `*.{png,pdf,jdx,edr}`; `mapPartitions(_fingerprint)` computes the
  sha256 and runs `extract/objects.validate` next to the bytes. Only the facts go to the driver.
- **Validate.** `extract/png.png_decode` walks the chunks, checks every CRC, inflates IDAT and reverses the
  filters. A short read is `PNG_TRUNCATED`, anything else `PNG_UNDECODABLE`, under 100 bytes `TOO_SMALL`.
  Bytes that do not match the day's `_manifest.json` are `SHA_MISMATCH`.
- **Deduplicate.** The sha256 is the identity: bytes seen before are `DUPLICATE`, linked with `duplicate_of`, and
  not stored again.
- **Store.** New valid bytes are copied once to `raw/png/<sha256>.png`. Pixels never go into Iceberg; the tables
  hold `raw_path`. The Vision workbench reads that path (with IDBroker credentials, see `app/media.py`).
- **Catalogue and quarantine.** One `bronze.doc_object` row per file (VALID, DUPLICATE or QUARANTINED, with
  `reject_reason` and the decode facts: width, height). Failures also go to `bronze.quarantine` as
  `object:<reason>`. The day's partition is replaced in one Iceberg commit; `ref.load_audit` records STARTED,
  COMMITTED, COMPLETED.

### 2. Extract: pixels to measurements (`cde/jobs/extract_unstructured.py`)

- Catalogued VALID / DUPLICATE rows are joined on the path to a second `binaryFile` read and processed with
  `rdd.mapPartitions(_extract)`. A failure is a row with `status = FAILED` and its reason, never a failed batch.
- **X-ray** (`extract/metrics.xray_metrics`): right of the can wall (x >= 96) a row counts when it holds a run of at
  least four saturated pixels (>= 245); three such rows make a blob. The wall arc and the speckle reach the same
  gray level only as isolated pixels, so they do not. Output: `mean_gray`, `edge_bright_px`, `overhang_px` (blob
  rows) and `overhang_box` (`x0,y0,x1,y1`).
- **Film** (`extract/metrics.film_metrics`): a column where at least 60 % of rows are bright (>= 190) is a streak;
  60 or more saturated pixels in the 20 x 20 patch window is `defect_patch`.
- **Output.** `silver.qc_image_metric`, one row per image: doc_id, source, file name, status, error,
  `image_kind` (XRAY / FILM), `subject_id` (cell or segment), the measurements, business date. The job fails
  only if the catalogued count differs from the count read from landing (an object lost between stages).

### 3. Gold: the measurement beside the verdict (`cde/jobs/build_gold.py`)

`gold.fact_qc_inspection` keeps every verdict row and left-joins the latest EXTRACTED measurement for the same
cell and inspection. `image_status` says what is behind the row:

| image_status | Meaning | X-ray | Film |
|---|---|---:|---:|
| `NONE` | no image was taken (not flagged, not sampled) | 1,007,770 | 9,283 |
| `MISSING` | an image was referenced but has no measurement (fault 3) | 2 | 0 |
| `MEASURED` | pixels measured | 40,218 | 617 |

### 4. Semantic view, workbench and model

- `semantic.media_xray` (`sql/semantic/22_media_xray.sql`) adds genealogy: cell → `bridge_genealogy` → pack →
  `dim_vehicle` → `dash_pack_risk`. 40,220 images, 9,669 reach a VIN, 1,682 sit on the champion's WORKLIST.
- The Vision workbench (`app/vision_app.py`, `usecases/uc01_pack_risk/media_page.py`) lists FAIL first, loads the
  bytes from `raw_path` and draws `overhang_box` on the image; film shows streaks and the patch flag.
- The champion `pack_risk_eol` (`usecases/uc01_pack_risk/build_features.py`) uses `n_xray_fail`, `overhang_mean`,
  `overhang_max` and `film_score_max`, taken from the verdict row's `score`, not from the pixel measurements.

### 5. Reconciliation (`cde/jobs/recon.py`, `config/expected_recon.json`)

- Bronze decode failures are counted per date from `bronze.quarantine`; fault 3 is expected there
  (layer `bronze`, entity `doc_object`), so the two truncated PNGs are EXPLAINED, not a failure.
- `silver.qc_image_metric` rows with `status = FAILED` are counted per date (none so far).

### What you can ask the lakehouse with Spark (or Impala) alone

```sql
-- 1. Do the pixels agree with the station? Every FAIL has a blob; 112 PASS images have one too.
SELECT verdict, CASE WHEN overhang_px > 0 THEN 'blob' ELSE 'no blob' END AS pixels, count(*)
FROM rsingh_evx_gold.fact_qc_inspection
WHERE inspection = 'XRAY' AND image_status = 'MEASURED'
GROUP BY 1, 2 ORDER BY 1, 2;
--  FAIL  blob      9,371
--  PASS  blob        112   <- all 112 have score 0.86-0.99: the planted sub-threshold overhang
--  PASS  no blob  30,735

-- 2. Does the extracted box match the vendor's? 9,483 of 9,483.
SELECT count(*), sum(CASE WHEN bbox = overhang_box THEN 1 ELSE 0 END)
FROM rsingh_evx_gold.fact_qc_inspection
WHERE inspection = 'XRAY' AND image_status = 'MEASURED' AND overhang_px > 0;

-- 3. Sub-threshold cells that reached a vehicle: a containment list the verdicts alone do not give
--    (35 cells in 35 vehicles, 27 of them already on the champion's WORKLIST)
SELECT m.cell_id, m.score, m.pack_serial, m.vin, m.`decision`, m.pack_risk_score
FROM rsingh_evx_semantic.media_xray m
JOIN rsingh_evx_gold.fact_qc_inspection q ON q.cell_id = m.cell_id AND q.inspection = 'XRAY'
WHERE q.verdict = 'PASS' AND q.overhang_px > 0 AND m.vin IS NOT NULL
ORDER BY m.score DESC;

-- 4. Film: verdict against the measured patch (106 FAIL with patch, 511 PASS without)
SELECT verdict, defect_patch, count(*) FROM rsingh_evx_gold.fact_qc_inspection
WHERE inspection = 'FILM' AND image_status = 'MEASURED' GROUP BY 1, 2;

-- 5. Images that never made it, and why
SELECT CAST(_business_date AS STRING), source, reject_reason, count(*)
FROM rsingh_evx_bronze.doc_object WHERE ingest_status = 'QUARANTINED' GROUP BY 1, 2, 3;
```

### Why this works well in Spark

- **Bytes stay in object storage.** Executors read and decode the PNGs where they lie; Iceberg holds paths and
  measurements.
- **Content addressing.** `raw/png/<sha256>.png`: a resent image is stored once and linked many times.
- **Pixels without libraries.** A 128 x 128 grayscale decode in pure Python is fast enough on executors, so the
  overhang is measured, not trusted from the station.
- **Idempotent dates.** Every stage replaces one business date in one commit; reruns never duplicate.
- **Lineage and controls.** `ref.load_audit`, `ref.transform_log`, `bronze.quarantine`, FAILED rows in silver,
  and recon with an expected-faults file.
- **Joined to the rest.** The same genealogy links an image to its pack, vehicle, field events and risk score.

## Where Spark alone stops (shortcomings)

| # | Limit | Why | Effect today |
|---|---|---|---|
| S1 | **Rule-based measurement only** | fixed thresholds (gray >= 245, run of 4, x >= 96) tuned to the generator | works because the synthetic overhang is a saturated square at a known place; a real X-ray (noise, rotation, varying exposure) would break it |
| S2 | **No image quality check** | no contrast, sharpness, exposure or saturation measurement | a dark, blurred or over-exposed capture is measured as if it were good; OGX rejects such frames as `NA` before scoring |
| S3 | **The pixel finding does not reach the model** | features use the verdict `score`, not `overhang_px` | the 112 sub-threshold cells the pixels catch add nothing to `pack_risk_eol` beyond the score that already encodes them; with real data the pixel measure would be the independent signal |
| S4 | **No sub-threshold surfacing** | no view, dashboard tile or workbench filter for PASS-with-blob | query 3 above exists only in this document |
| S5 | **No image model, no out-of-distribution check** | no numpy / Pillow / scikit-learn in the Spark layer, no image classifier in CAI | nothing says "this image is unlike anything seen before" |
| S6 | **No learning loop** | no labels, no image drift, no retraining for images | engineers cannot correct the rule; a new defect shape stays invisible |
| S7 | **Driver-side raw copy** | bronze fingerprints on the executors but copies new bytes to `raw/` from the driver (thread pool) | fine for about 150 images a day, a bottleneck at camera-line volume |
| S8 | **8-bit grayscale PNG only** | the decoder supports that IHDR only | 16-bit DICOM / TIFF from a real CT or X-ray station needs a library |
| S9 | **No explicit image recon row** | the extract job fails on a count mismatch, but recon has no "every VALID image produced a measurement" row like OGX `extract:avi:drone` | the control exists but is not visible in `ref.recon_result` |
| S10 | **EDR replay is the extremes** | silver keeps buffer min / max, not the 10 Hz series; the workbench shows a dict | no time-series replay (planned M2); the nearest thing to video in EVX |
| S11 | **No video** | no video source in the generator; `generators/formats.mjpeg_avi` is unused (copied from OGX) | nothing like the drone keyframe pipeline |

## What OGX already does that EVX can reuse

OGX solved S2, S5, S6 and S11 for drone frames. These are the files to adapt (OGX repo, `main`):

| EVX gap | OGX reference | What to take |
|---|---|---|
| S2 image quality | [`guardrails/input_checks.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/guardrails/input_checks.py) `frame_checks`, [`config/guardrails.yaml`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/config/guardrails.yaml), [`docs/GUARDRAILS.md`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/docs/GUARDRAILS.md) | size, brightness, contrast, sharpness (mean gradient), glare; each check returns `{guardrail, passed, value, limit, reason}`. For grayscale X-ray the HSV checks reduce to gray mean, std, gradient and saturated fraction, which can also run in pure Python inside `extract/metrics.py` |
| S2 test data | [`features/degrade.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/features/degrade.py) | blur, glare and low-light degraders: plant unfit X-rays in the generator as a new fault |
| S5 image model | [`features/feature_logic.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/features/feature_logic.py), [`train/train_validate.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/train/train_validate.py), [`gate/kpi_gate.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/gate/kpi_gate.py) | versioned, hash-guarded features; candidates on out-of-fold metrics; KPI gate. EVX already has the equivalents for tabular data in `mlcore/` (gate, hashlock, registry, split) |
| S5 OOD | `input_checks.ood_stats` / `ood_check` | standardised distance to training features, limit at the 0.995 quantile, stored with the model |
| S5 serving | [`serve/predict.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/serve/predict.py), [`serve/deploy_champion.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/serve/deploy_champion.py) | score by sha256 or base64 image behind the guardrails |
| S6 learning loop | [`monitor/drift.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/monitor/drift.py), [`features/labels.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/features/labels.py), [`ci/retrain_trigger.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/ci/retrain_trigger.py), [`docs/MLOPS.md`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/docs/MLOPS.md) | PSI drift to `ref.model_drift`, engineer labels, retrain on drift / 20 labels / 30 days |
| S11 video | [`extract/video_keyframes.py`](https://github.com/partomia/O-G-Asset-Integrity-Lakehouse/blob/main/extract/video_keyframes.py), OGX `cde/jobs/ingest_bronze.py` and `extract_unstructured.py` | MJPEG AVI keyframes in pure Python, `silver.video_keyframe`, frames stored by hash |

One learning from OGX to keep: its endpoint looks frames up in the committed library by sha256, a shortcut a real
deployment must replace with `raw/frames/<sha256>.jpg`. EVX already reads `raw_path` from the workbench, so it
should not take that shortcut.

## Enhancement plan and time estimates

Estimates are working time for one engineer who knows this repo, including tests, the CAI or CDE deploy, a
`docs/PROJECT_LOG.md` entry and a live check. Cluster time is extra where history has to be re-extracted
(40,835 images; extract run 992 took 1,570 s for 270 dates, so about 30-45 minutes at today's smaller job size).

| # | Enhancement | Closes | Work | Fits in one hour? |
|---|---|---|---|---|
| E1 | **Sub-threshold watch list**: `semantic.media_xray_subthreshold` view (query 3), a "PASS with overhang" filter on the Cell X-ray viewer, a line in the demo runbook | S4 | about 1 h | **yes** |
| E2 | **Image recon row**: recon check "VALID PNGs = measured rows" per date, expected row for fault 3 | S9 | 1-2 h + one recon run | borderline |
| E3 | **EDR replay chart**: the workbench loads the dump by `raw_path` (same IDBroker path as images) and plots the 10 Hz buffer with `extract/edr.parse` | S10 | 2-3 h | no |
| E4 | **Pixel quality checks in Spark**: gray mean, contrast, gradient sharpness and saturated fraction in `xray_metrics` / `film_metrics`; `quality_status` in silver and gold; thresholds in config; degraded-image fault in the generator (port `degrade.py`); expected recon row | S2 | 1 day + regenerate and re-extract history | no |
| E5 | **Pixel features in the champion**: add `overhang_px` features, retrain, gate, re-register, redeploy `evx-uc01-service` | S3 | 0.5-1 day | no |
| E6 | **CAI X-ray classifier with OOD**: grayscale feature logic from OGX, three candidates, gate on `mlcore`, registry, batch scores into `gold.fact_image_score`, workbench band and guardrail results | S1, S5 | 3-4 days | no |
| E7 | **Learning loop**: labels from the workbench, image PSI drift job, retrain trigger | S6 | 2-3 days (after E6) | no |
| E8 | **Executor-side raw copy** in bronze | S7 | 0.5 day | no |
| E9 | **A video source**: EOL or weld camera MJPEG clip per pack with `mjpeg_avi`, contract, keyframe extract, `silver.video_keyframe`, genealogy link, recon, workbench page | S11 | 2-3 days | no |

**Answer to "can it be done in an hour":** only E1. E1-E3 together are about half a day. The full OGX-level image
layer (E4-E7) is about 1.5-2 weeks, and E9 adds 2-3 days.

A caution for E6: the synthetic images are clean enough that the rule already agrees with the station on 100 %
of rows, so a classifier would score near-perfect and prove little. E6 is worth doing only together with E4's
degraded and varied images (noise, rotation, exposure), so that the model has something to learn that the rule
cannot.

Suggested order for the demo track: E1 (now), E3 and E2 (next half day), then E4 → E5 → E6 → E7 as a planned
milestone.
