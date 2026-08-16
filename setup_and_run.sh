#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID=group-11-final-project-504915
REGION=us-east1
BUCKET=group-11-project-nfl-analytics
TOPIC=nfl-broadcast-stream
SUBSCRIPTION=nfl-broadcast-stream-sub

gcloud config set project "${PROJECT_ID}"

gcloud services enable pubsub.googleapis.com dataflow.googleapis.com

gcloud storage buckets create "gs://${BUCKET}" --location="${REGION}" 2>/dev/null || true

# Soft-delete on the staging/temp bucket is a known cause of Dataflow's
# "Unable to open file: .../pipeline.pb" job-start failure.
gcloud storage buckets update "gs://${BUCKET}" --soft-delete-duration=0s >/dev/null

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com" \
  --role="roles/storage.objectCreator" >/dev/null

# Dataflow's controller/worker service account (default: Compute Engine default SA)
# needs read/write on the staging and temp paths to stage and re-read pipeline.pb.
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/storage.objectAdmin" >/dev/null

# The Dataflow service agent (control plane, distinct from the worker SA above)
# reads the staged pipeline.pb right after job creation and needs bucket access too.
# `services identity create` forces synchronous provisioning of that service
# account -- on a brand-new project it may not exist yet just from `services
# enable`, which would make the IAM binding below fail.
gcloud beta services identity create --service=dataflow.googleapis.com \
  --project="${PROJECT_ID}" >/dev/null
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:service-${PROJECT_NUMBER}@dataflow-service-producer-prod.iam.gserviceaccount.com" \
  --role="roles/storage.objectAdmin" >/dev/null

# This project does not grant the Compute Engine default SA project-level
# Editor, so Dataflow's preflight IAM validation fails on its worker/shuffle
# and Pub/Sub APIs unless these are granted explicitly.
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/dataflow.worker" >/dev/null
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/pubsub.editor" >/dev/null

gcloud pubsub topics create "${TOPIC}" 2>/dev/null || true

gcloud pubsub subscriptions create "${SUBSCRIPTION}" \
  --topic="${TOPIC}" \
  --cloud-storage-bucket="${BUCKET}" \
  --cloud-storage-file-prefix="raw/" \
  --cloud-storage-file-suffix=".json" \
  --cloud-storage-output-format=text \
  --cloud-storage-max-duration=60s \
  2>/dev/null || true

gcloud services enable sqladmin.googleapis.com

DB_INSTANCE=nfl-plays-db
DB_NAME=nfl
DB_PASSWORD="password"  # not-secure-on-purpose: throwaway class-project instance, matches beam_pipe.py

gcloud sql instances create "${DB_INSTANCE}" \
  --database-version=POSTGRES_15 \
  --tier=db-f1-micro \
  --region="${REGION}" \
  --root-password="${DB_PASSWORD}" \
  2>/dev/null || true

gcloud sql databases create "${DB_NAME}" --instance="${DB_INSTANCE}" 2>/dev/null || true

# The Dataflow worker SA connects to Cloud SQL directly (Cloud SQL Connector,
# no proxy/VPC needed) as part of the same streaming job -- not a separate
# batch/cron step.
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/cloudsql.client" >/dev/null

python3 -m pip install --quiet "apache-beam[gcp]" "cloud-sql-python-connector[pg8000]" pg8000

python3 beam_pipe.py
