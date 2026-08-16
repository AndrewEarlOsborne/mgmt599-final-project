# MGMGT 599 Final Project -- Group 11

## Project
This project is a low-latency data pipeline for enabling broadcast analytics to serve up-to-date stats to analysts, braodcast announcers, and customer visuals. This is enabled by leveraging the Google Cloud Suite to build high volume, managed pipelines for each action in the data's lifecycle. 

This repository includes key setup and running emmulation files.

## Setup Files
The two setup files allow for programmatic creation of the cloud components. This allows the components to be deleted, and recreated or restarted more effectively than with the cloud UI. It also allows more interrogable things like component names, paths, and is more easy to debug by using resources like guides and examples. Both scripts should be run from within a gcloud-enabled environment. For this project, both were deployed using the GCP web console.

*setup_and_run.sh* - This file is the bulk of the setup, and builds components sequentially as the data would run through them. This includes the pub-sub ingress, dataflow pipeline, cloud sql components, s3, and linking logic and components.

*beam_pipe.py* - The dataflow job defenition, built from the python apache beam SDK. The build pipeline reads raw play-by-play JSON from the Pub/Sub topic nfl-broadcast-stream, validates each record against programatic rules, and saves off data into invalid data buckets, or into valid data buckests and sql schema storage. This includes the logic for migrating each observation into a star schema, which can be leveraged by the SQL Cloud Queries for efficient and effective analytics generation.

## Broadcast Emulation
Broadcast emulation allows the pipeline to receive data in small updates over time, emulating how data would hit the ingestion during a real broadcast. There are two scripts to assist with this.

**producer.py** - Inserts csv-sourced rows from the NFLSavant data directly into the ingest point.
*producer_with_errors.py* - Inserts csv-sourced rows from the NFLSavant data directly into the ingest point. Intentionally malforms some rows to test the validation stage of data pipeline.

Both scripts are intended to be run inside a cloud environment

## Cloud Architecture

![Architecture Diagram](./architecture_diagram.jpeg)


**Ingestion**: Pub/Sub topic that receives play-by-play events from a producer script replaying nflsavant.com data, emulating a live broadcast feed.

**Raw storage**: A Cloud Storage subscription on the topic lands every message as-is in a raw bucket prefix, giving an unprocessed record of everything ingested.

**Streaming processing**: A streaming Dataflow (Apache Beam) job reads the topic, windows events into 5-second batches, and validates each record's fields.

**Curated storage**: Valid and invalid records are split and written to separate curated bucket prefixes as the durable output of the stream.

**Star schema warehouse**: In that streaming job, valid records are shaped into a small star schema and upserted into Cloud SQL, writing dimensions and facts to a relational DB.

**Querying/Analytics**: Cloud SQL Postgres is queried directly for live analytics, rather than routing through a separate batch/BI layer.

## Intepreting Results
The clear benefit of this pipeline can be seen in the low latency and high throughput of this pipeline. The key deliverable here is to enable further analytics, and we can see that those analytics, in the form of SQL results, are updated and avaliable after updates to the data pipeline.