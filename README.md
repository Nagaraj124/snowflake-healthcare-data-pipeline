# Healthcare Data Engineering Pipeline with Snowflake

An end-to-end, hands-on healthcare analytics portfolio project built entirely in **Snowflake**. It uses public **Synthea synthetic healthcare data** and a Bronze, Silver, Gold (medallion) design to demonstrate CSV ingestion, SQL transformations, change data capture with Streams, incremental processing with Tasks, and analytical reporting.

> **Scope:** This is a learning and portfolio implementation, not a production deployment. It does not require Databricks, AWS S3, or another external processing service.

## Architecture

```text
Synthea CSV files (patients, providers, encounters, conditions)
                           |
                    Snowsight upload
                           v
       STAGE_LAYER.HEALTHCARE_INTERNAL_STAGE
                           |
                        COPY INTO
                           v
             BRONZE_LAYER.*_RAW
                |                 |
         PATIENTS_STREAM    ENCOUNTERS_BRONZE_STREAM
                |                 |
       LOAD_PATIENT_SILVER   SILVER_LAYER.LOAD_SILVER_LAYER
                |                 |
                v                 v
      SILVER_LAYER.PATIENTS_CLEAN  SILVER_LAYER.ENCOUNTERS_CLEAN
                                        |
                                SILVER_ENCOUNTER_STREAM
                                        |
                              GOLD_LAYER.LOAD_GOLD_LAYER
                                        |
                                        v
                           GOLD_LAYER.PROVIDER_PERFORMANCE

Additional Gold tables built with SQL:
  GOLD_LAYER.MONTHLY_SALES
  GOLD_LAYER.TOP_CONDITIONS
```

**Important:** The encounter-to-Gold flow uses separate conditional tasks, not an `AFTER LOAD_PATIENT_SILVER` dependency. The earlier dependency was identified as incorrect and removed in the final worksheet. The provided task definitions have no explicit `SCHEDULE`; validate their scheduling/execution behavior in your Snowflake account before claiming unattended automation.

## Technology stack

- **Snowflake**: database, X-Small virtual warehouse, internal stage, SQL
- **Snowsight**: CSV upload and worksheet execution
- **Snowflake Streams**: tracking table changes for incremental processing
- **Snowflake Tasks**: running conditional `MERGE` and `INSERT` statements
- **Synthea**: publicly available synthetic healthcare dataset

## Dataset

Download the sample CSV ZIP from [Synthea](https://synthea.org/) and extract the CSV folder.

| File | Bronze table | Purpose |
| --- | --- | --- |
| `patients.csv` | `BRONZE_LAYER.PATIENTS_RAW` | Patient demographic and healthcare expense data |
| `providers.csv` | `BRONZE_LAYER.PROVIDERS_RAW` | Provider and organization information |
| `encounters.csv` | `BRONZE_LAYER.ENCOUNTERS_RAW` | Encounter details and claim costs |
| `conditions.csv` | `BRONZE_LAYER.CONDITIONS_RAW` | Conditions linked to patients and encounters |

The worksheet also demonstrates subsequent loads using `encounters1.csv` and **`Encounters2.csv`**. These are incremental test files, not part of the four-file initial list; their contents and availability must be supplied separately. File-name capitalization matters when referencing staged paths.

## Database objects

**Database:** `HEALTHCARE_DB`  
**Warehouse:** `HEALTHCARE_WH` (`XSMALL`, auto-suspend 60 seconds, auto-resume enabled)

| Schema | Objects |
| --- | --- |
| `STAGE_LAYER` | `HEALTHCARE_INTERNAL_STAGE`, `CSV_FF`, `CSV_INFER_FF` |
| `BRONZE_LAYER` | `PATIENTS_RAW`, `PROVIDERS_RAW`, `ENCOUNTERS_RAW`, `CONDITIONS_RAW`, `PATIENTS_STREAM`, `ENCOUNTERS_STREAM`, `ENCOUNTERS_BRONZE_STREAM`, `LOAD_PATIENT_SILVER` (created while Bronze was active) |
| `SILVER_LAYER` | `PATIENTS_CLEAN`, `ENCOUNTERS_CLEAN`, `LOAD_SILVER_LAYER` |
| `GOLD_LAYER` | `MONTHLY_SALES`, `PROVIDER_PERFORMANCE`, `TOP_CONDITIONS`, `LOAD_GOLD_LAYER` |

**Stream location note:** The worksheet creates `SILVER_ENCOUNTER_STREAM` with an unqualified name while the active schema is Bronze. Later statements refer to `SILVER_LAYER.SILVER_ENCOUNTER_STREAM`. Check the actual stream schema and adjust the deployment separately if necessary. This README does not alter the original SQL.

## Implementation walkthrough

### 1. Set up Snowflake

Create `HEALTHCARE_DB`, `HEALTHCARE_WH`, and the four schemas. Create the internal stage in `STAGE_LAYER`.

### 2. Upload and inspect CSV files

Use Snowsight to upload the four CSV files to the internal stage. Verify with:

```sql
LIST @HEALTHCARE_DB.STAGE_LAYER.HEALTHCARE_INTERNAL_STAGE;
```

The worksheet uses `CSV_FF` for loading and `CSV_INFER_FF` with `INFER_SCHEMA` to inspect CSV headers and inferred types.

### 3. Load Bronze tables

Create raw tables and load each staged CSV with `COPY INTO`. Example:

```sql
COPY INTO HEALTHCARE_DB.BRONZE_LAYER.ENCOUNTERS_RAW
FROM @HEALTHCARE_DB.STAGE_LAYER.HEALTHCARE_INTERNAL_STAGE/encounters.csv
FILE_FORMAT = (FORMAT_NAME = CSV_FF);
```

### 4. Build Silver tables

- `PATIENTS_CLEAN`: selects patient attributes, calculates an approximate age using year difference, and filters null IDs.
- `ENCOUNTERS_CLEAN`: retains encounter identifiers, patient/provider references, claim amounts, and calculated patient responsibility; filters nonpositive claim costs.

### 5. Build Gold analytics

| Gold table | Business question |
| --- | --- |
| `MONTHLY_SALES` | How many billed encounters and how much claim cost occurred each month? |
| `PROVIDER_PERFORMANCE` | How many encounters and how much total claim cost are associated with each provider? |
| `TOP_CONDITIONS` | Which condition descriptions appear most often? |

> `TOTAL_REVENUE` in `PROVIDER_PERFORMANCE` is the worksheet's name for the **sum of claim costs**. It should not be interpreted as verified collected revenue.

### 6. Add incremental processing

- Bronze patient stream feeds `LOAD_PATIENT_SILVER`.
- `ENCOUNTERS_BRONZE_STREAM` feeds `SILVER_LAYER.LOAD_SILVER_LAYER`, which inserts encounter IDs not already in `ENCOUNTERS_CLEAN`.
- The Silver encounter stream feeds `GOLD_LAYER.LOAD_GOLD_LAYER`, which adds new insert-batch totals to provider aggregates.

The additive Gold `MERGE` assumes **insert-only changes** and can be inaccurate for updates, deletes, replays, or duplicated records. This is a demonstration of incremental aggregation, not a general-purpose CDC reconciliation solution.

### 7. Validate and monitor

The original worksheet records the following counts from one test:

| Table | Before | After |
| --- | ---: | ---: |
| `BRONZE_LAYER.ENCOUNTERS_RAW` | 53,352 | 53,354 |
| `SILVER_LAYER.ENCOUNTERS_CLEAN` | 53,349 | 53,351 |
| `GOLD_LAYER.PROVIDER_PERFORMANCE` | 1,104 | 1,106 |

These are **observed worksheet values**, not guaranteed results for a fresh dataset or run. The Gold count is the number of provider groups, not the total number of encounters.

Monitor the Gold task with:

```sql
SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME, ERROR_MESSAGE
FROM TABLE(
    HEALTHCARE_DB.INFORMATION_SCHEMA.TASK_HISTORY(
        TASK_NAME => 'LOAD_GOLD_LAYER',
        RESULT_LIMIT => 100
    )
)
ORDER BY SCHEDULED_TIME DESC
LIMIT 10;
```

## Repository contents

```text
README.md
Healthcare_Snowflake_Project_Worksheet.txt
```

The worksheet contains the full learning sequence, including initial SQL, validation queries, troubleshooting, corrected task logic, and historical attempts. Keep it as an **implementation journal**, not as a script to run blindly from top to bottom.

## Lessons learned and limitations

1. **Task dependencies must reflect real data dependencies.** Provider performance depends on cleaned encounters, not the patient Silver task.
2. **A Gold stream sees changes to its source Silver table, not Bronze loads directly.** A Bronze-to-Silver step is needed first.
3. **Creating a stream does not capture changes made before its creation.** Plan the stream creation point before incremental test loads.
4. **Re-running `COPY INTO` with `FORCE = TRUE` can duplicate data.** Use it deliberately for testing.
5. **Initial SQL and later corrective steps are both retained.** For example, the initial Silver encounter query includes `START_TIME`, while a later `ALTER TABLE` attempts to add it again. Reconcile such historical steps before building a fresh, rerunnable deployment script.
6. **Some SQL names depend on the active schema.** Fully qualified references are safer for task and stream operations.
7. **Conditional tasks need a valid execution mechanism.** Verify task definitions and history, including scheduling, before assuming end-to-end automation.

## Skills demonstrated

Snowflake SQL, internal stages, file formats, `COPY INTO`, schema inference, Bronze/Silver/Gold modeling, data cleansing, `MERGE`, Streams, Tasks, incremental loads, SQL aggregations, and task-history troubleshooting.

## Data attribution

Dataset: [Synthea](https://synthea.org/), a synthetic patient data generator. No real patient records are required for this project.

---

**Project status:** Hands-on implementation completed and tested in the original worksheet; production hardening and a clean, rerunnable deployment script remain future improvements.
