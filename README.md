# Blueberry


## Overview

This repository demonstrates production-grade **Temporal Feature Engineering, Distributed Point-in-Time (ASOF) Joins, and Data Leakage Prevention in Apache Spark (PySpark)**.
Building ML feature pipelines on event streams introduces two major engineering challenges: preventing look-ahead bias and avoiding quadratic O(N ^ M) memory explosions when joining asynchronous time-series tables. Using real-world **NYC Taxi & Limousine Commission (TLC) trip records**, this project implements a leakage-free feature store pipeline validated by automated perturbation testing.

## Key Engineering Highlights


1. **Leakage-Free Lag & Rolling Window Features**

    <br>• **Strict Temporal Boundaries**: Implemented both event-based windows and time-based sliding windows using Unix timestamps. Setting the upper bound strictly to -1 guarantees zero leakage from concurrent or current events.
    <br>• **Handling Overlapping Events & Anomalies**: Filtered corrupted trip durations and guarded calculations with explicit completion checks so ongoing rides never leak future outcomes.
    <br>• **Catalyst Window Optimization**: Aligned partitioning keys across multiple window definitions, allowing Spark's Catalyst Optimizer to execute a single network Exchange and Sort pass.

2. **Scalable Point-in-Time Join — O(N + M) Complexity**

    <br>• **The Problem**: Joining trip events with asynchronous 15-minute dynamic surge pricing logs (~790K records across 265 zones) via inequality conditions triggers a massive Cartesian product (N × M) and cluster OOM errors.
    <br>• **The Solution**: Replaced the inequality join with a linear-time Union + Forward Fill pattern. By assigning deterministic tie-breaking priority, each ride accurately retrieves the latest known surge multiplier prior to pickup in a single pass.

3. **Automated Data Leakage Perturbation Test**

   <br>• Implemented a deterministic **Future Perturbation Test**: historical features are computed on raw data, after which all future records beyond a cutoff timestamp are artificially corrupted.
   <br>• Verified via symmetric difference that zero historical rows change, proving strict temporal isolation.

## Tech Stack

   <br> • Distributed Computing: Apache Spark 3.5.10 (PySpark DataFrame & Window API)
   <br> • Infrastructure: Docker Compose (Standalone cluster: spark-master, spark-worker, spark-client)
   <br> • Dependency Management: Python 3.14, uv (pyproject.toml & uv.lock)

## Project Structure

## Quick Start

1. Install local dependencies (optional, for IDE support):
```bash
uv sync
```
2. Prepare the dataset:
Download a monthly Yellow Taxi .parquet file from the NYC TLC Trip Record Data portal and place it inside the data/raw/ directory.
3. Start the Spark cluster: 
```bash
docker compose up -d
```
4. Run the pipeline and leakage verification test:
```bash
docker exec -it spark-client /opt/spark/bin/spark-submit /opt/spark/src/blueberry/main.py
```
5. Monitor execution:
Open http://localhost:8080 for the Spark Master UI and http://localhost:4040 during job execution to inspect physical plans and stage metrics.

### Licenses & Data Attribution

    • Dataset Attribution: Trip records are provided by the NYC Taxi and Limousine Commission (TLC) under NYC Open Data / Public Domain terms.