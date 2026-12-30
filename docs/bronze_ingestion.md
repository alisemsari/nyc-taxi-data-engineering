# Bronze Layer - Ingestion

## 1. Overview

The Bronze layer is the raw data layer of the Medallion Architecture. Its purpose is to store source data with minimal transformations while preserving the original information.

The data source is the official NYC Taxi & Limousine Commission (TLC) Yellow Taxi trip record dataset.

**Source:** https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

The source files are provided in Parquet format and are stored in Delta format in the Bronze layer.

The ingestion process also adds technical metadata to improve data traceability.

## 2. Storage Architecture

The Bronze data is stored in Unity Catalog using a three-level namespace:

- **Catalog: `nyc_taxi_dev`**
  - Groups the data objects belonging to the development environment of the project.

- **Schema: `bronze`**
  - Organizes the tables belonging to the Bronze layer.

- **Table: `yellow_taxi`**
  - Stores the ingested Yellow Taxi trip records in Delta format.

**Fully qualified table name:**

`nyc_taxi_dev.bronze.yellow_taxi`

### 2.1 Ingestion Log Table

The ingestion process uses a second Delta table to track file processing:

`nyc_taxi_dev.bronze.ingestion_log`

This table stores ingestion metadata and does not contain taxi trip records.

## 3. Ingestion Process

The ingestion process is designed to load new Parquet files incrementally into the Bronze Delta table.

It consists of the following steps:

1. Source file discovery.
2. Ingestion log verification.
3. Duplicate ingestion prevention.
4. File reading and metadata enrichment.
5. Data writing into the Bronze table.
6. Ingestion status logging.
7. Source file archiving.

### 3.1 Source File Discovery

The pipeline uses `dbutils.fs.ls()` to list the files available in the source directory.

The source directory is:

`/Volumes/nyc_taxi_dev/raw/taxi_source/yellow_taxi/`

The returned file information includes the file name, path and size.

### 3.2 Ingestion Log Verification

The pipeline reads the `ingestion_log` table to identify files that have already been processed successfully.

Only records with the status `SUCCESS` are considered successfully ingested.

### 3.3 Duplicate Ingestion Prevention

The pipeline creates a Python list called `existing_files`, containing the names of files previously ingested successfully.

Before processing a file, the pipeline checks whether its name already exists in this list.

- If the file has already been processed successfully, it is skipped.
- If the file is new or has only failed previous attempts, it can be processed.

This mechanism prevents the same successfully processed file from being ingested again, based on its file name.

### 3.4 File Reading and Metadata Enrichment

Each new file is read individually using Spark.

The source data is provided in Parquet format.

A technical column called `source_file_path` is added using `withColumn()` and `lit()`.

This column stores the original source path for every record.

It improves data lineage and makes it easier to identify the source file of a record.

### 3.5 Data Writing into the Bronze Table

The DataFrame is written into the Bronze Delta table using:

- **Delta format:** provides transactional table storage.
- **Append mode:** adds new records without replacing existing records.

The pipeline counts the records before writing them and stores this number in the ingestion log.

### 3.6 Ingestion Status Logging

The pipeline uses a `try/except` block to handle processing errors.

- `SUCCESS`: the file was successfully written into the Bronze table.
- `FAILED`: an error occurred during processing.

For each attempt, the pipeline records the result in `ingestion_log`.

This provides an ingestion history and helps identify failed files.

### 3.7 Source File Archiving

After a successful ingestion and successful logging of the result, the source file is moved to the archive directory using `dbutils.fs.mv()`.

Archive directory:

`/Volumes/nyc_taxi_dev/raw/taxi_source/archive/`

This keeps the source directory organized and separates processed files from files waiting to be ingested.

## 4. Technical Components

| Component | Purpose |
|---|---|
| `dbutils.fs.ls()` | Lists files in the source directory. |
| `spark.read` | Reads Parquet files using Spark. |
| `withColumn()` | Adds a new column to a DataFrame. |
| `lit()` | Creates a constant Spark column. |
| `col()` | References a DataFrame column in expressions and filters. |
| `count()` | Counts records or matching log entries. |
| `collect()` | Retrieves selected rows from Spark to the Python driver. |
| `StructType` and `StructField` | Define the schema of the ingestion log DataFrame. |
| `try/except` | Handles processing errors. |
| `append` | Adds data without replacing existing table records. |
| `saveAsTable()` | Writes data into a Unity Catalog table. |
| `dbutils.fs.mv()` | Moves successfully processed files to the archive. |

## 5. Ingestion Log Structure

The `ingestion_log` table contains the following columns:

| Column | Description |
|---|---|
| `file_name` | Name of the source file. |
| `file_path` | Original path of the source file. |
| `file_size` | File size in bytes. |
| `ingestion_status` | Processing result: SUCCESS or FAILED. |
| `rows_ingested` | Number of records read from the file. |
| `begin_timestamp` | Processing start time. |
| `end_timestamp` | Processing end time. |
| `error_message` | Error details when processing fails. |
| `attempt_number` | Number of the processing attempt. |

The log table keeps a history of ingestion attempts. A failed file can therefore be retried during a later execution.

## 6. Schema Evolution

The Bronze table initially contained only the columns provided by the source dataset.

A technical column, `source_file_path`, was subsequently added to improve data traceability.

The table schema was updated explicitly using the SQL `ALTER TABLE ... ADD COLUMNS` command.

This approach allows the schema to evolve in a controlled manner.

Existing records have `NULL` values in this new column because their source paths were not recorded during the initial ingestion.

Newly ingested records receive the source file path.

## 7. Data Storage and Organization

The project separates source files, processed files and Delta tables:

- **Source directory:** contains files waiting to be ingested.
- **Archive directory:** contains successfully processed source files.
- **Bronze Delta table:** stores the ingested taxi trip records.
- **Ingestion log table:** stores file processing metadata and attempt history.

This separation improves data organization and traceability.

## 8. Current Limitations

The current ingestion implementation is a manually developed incremental ingestion process. It is suitable for learning and demonstrating the core concepts of file ingestion.

Some limitations remain:

- Duplicate prevention is based on file names, not file content or checksums.
- Files with the same name but different content may be incorrectly considered already ingested.
- Writing to the Bronze table, writing to the log table and moving files are separate operations. They are not part of one atomic transaction.
- If the Bronze write succeeds but the log write fails, a later retry could insert duplicate records.
- Files skipped because they are already marked `SUCCESS` remain in the source directory.

These limitations can be addressed in future improvements.

## 9. Future Improvements

Possible improvements include:

- Implementing stronger file identification using checksums.
- Improving failure recovery and retry management.
- Handling files already ingested but still present in the source directory.
- Exploring Databricks Auto Loader for automated incremental file discovery.
- Implementing pipeline orchestration using Databricks Jobs.

