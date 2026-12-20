-- Disposable PG18 fixture: sqlx-publication.sql already dropped the activation constraint.
BEGIN;
SET LOCAL ROLE catalogue_owner;
INSERT INTO rakyatdata.dataset (dataset_id,publisher,source_url,license,cadence,evidence_date,enabled)
VALUES ('event_dataset','Synthetic publisher','https://example.invalid/event','CC-BY-4.0','daily',DATE '2026-01-01',true);
INSERT INTO rakyatdata.source (dataset_id,source_id,access_url,source_type,cadence,evidence_date,config_revision)
VALUES ('event_dataset','event_source','https://example.invalid/event-source','parquet','daily',DATE '2026-01-01','v1');
INSERT INTO rakyatdata.ingestion_job (job_id,dataset_id,source_id,partition_key,scheduled_at,state,next_attempt_at,attempt_count,lease_owner,lease_until,fence)
SELECT job_id,'event_dataset','event_source',job_id,now(),'leased',now(),1,'worker-a',now()+interval '1 day',1
FROM (VALUES ('event-1'),('event-2'),('event-3'),('event-4')) AS jobs(job_id);
INSERT INTO rakyatdata.ingestion_run (dataset_id,run_id,job_id,attempt,captured_fence,source_config_revision,started_at,outcome)
SELECT dataset_id,'run-'||job_id,job_id,1,1,'v1',now(),'running'
FROM rakyatdata.ingestion_job WHERE dataset_id = 'event_dataset';
COMMIT;
