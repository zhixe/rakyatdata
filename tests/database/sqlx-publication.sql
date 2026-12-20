-- Disposable PG18 fixture only. The production migration remains unchanged.
BEGIN;
SET LOCAL ROLE catalogue_owner;
-- LOUD TEST-ONLY EXCEPTION: E2 needs enabled synthetic datasets.
ALTER TABLE rakyatdata.dataset DROP CONSTRAINT dataset_activation_blocked;
INSERT INTO rakyatdata.dataset (dataset_id,publisher,source_url,license,cadence,evidence_date,enabled) VALUES
 ('publication_dataset','Synthetic publisher','https://example.invalid/publication','CC-BY-4.0','daily',DATE '2026-01-01',true),
 ('concurrent_dataset','Synthetic publisher','https://example.invalid/concurrent','CC-BY-4.0','daily',DATE '2026-01-01',true),
 ('verified_storage_dataset','Synthetic publisher','https://example.invalid/verified-storage','CC0-1.0','daily',DATE '2026-12-10',true),
 ('blood_donations','Ministry of Health Malaysia and National Blood Centre','https://data.gov.my/data-catalogue/blood_donations','CC-BY-4.0','daily',DATE '2026-12-18',true);
INSERT INTO rakyatdata.source (dataset_id,source_id,access_url,source_type,cadence,evidence_date,config_revision) VALUES
 ('publication_dataset','publication_source','https://example.invalid/private','parquet','daily',DATE '2026-01-01','v1'),
 ('publication_dataset','changed_source','https://example.invalid/changed','parquet','daily',DATE '2026-01-01','v2'),
 ('synthetic_dataset','disabled_source','https://example.invalid/disabled','parquet','daily',DATE '2026-01-01','v1'),
 ('concurrent_dataset','concurrent_source','https://example.invalid/concurrent-private','parquet','daily',DATE '2026-01-01','v1'),
 ('verified_storage_dataset','verified_storage_source','https://example.invalid/verified-storage-source','parquet','daily',DATE '2026-12-10','v1'),
 ('blood_donations','moh_pdn_blood_donations','https://example.invalid/blood-donations-source','parquet','daily',DATE '2026-12-18','v1');
-- The writer cannot insert lifecycle rows; each case therefore receives a leased job/run.
INSERT INTO rakyatdata.ingestion_job (job_id,dataset_id,source_id,partition_key,scheduled_at,state,next_attempt_at,attempt_count,lease_owner,lease_until,fence)
SELECT job_id,dataset_id,source_id,job_id,now(),state,now(),1,
 CASE WHEN state='leased' THEN 'worker-a' END, CASE WHEN state='leased' THEN now()+lease_age END,CASE WHEN job_id='fence-advanced' THEN 2 ELSE 1 END
FROM (VALUES
 ('chain-1','publication_dataset','publication_source','leased',interval '1 day'),('chain-2','publication_dataset','publication_source','leased',interval '1 day'),
 ('chain-3','publication_dataset','publication_source','leased',interval '1 day'),('chain-4','publication_dataset','publication_source','leased',interval '1 day'),
 ('stale','publication_dataset','publication_source','leased',interval '1 day'),('wrong-fence','publication_dataset','publication_source','leased',interval '1 day'),
 ('fence-advanced','publication_dataset','publication_source','leased',interval '1 day'),('wrong-owner','publication_dataset','publication_source','leased',interval '1 day'),('expired','publication_dataset','publication_source','leased',interval '-1 minute'),
 ('not-leased','publication_dataset','publication_source','queued',interval '0'),('disabled','synthetic_dataset','disabled_source','leased',interval '1 day'),
 ('source-revision','publication_dataset','changed_source','leased',interval '1 day'),('blob-conflict','publication_dataset','publication_source','leased',interval '1 day'),
 ('version-conflict','publication_dataset','publication_source','leased',interval '1 day'),('reject-failed','publication_dataset','publication_source','leased',interval '1 day'),
 ('reject-quarantined','publication_dataset','publication_source','leased',interval '1 day'),('concurrent-1','concurrent_dataset','concurrent_source','leased',interval '1 day'),
 ('concurrent-2','concurrent_dataset','concurrent_source','leased',interval '1 day'),
 ('verified-storage-1','verified_storage_dataset','verified_storage_source','leased',interval '1 day')
) AS fixture(job_id,dataset_id,source_id,state,lease_age);
INSERT INTO rakyatdata.ingestion_job (job_id,dataset_id,source_id,partition_key,scheduled_at,state,next_attempt_at,attempt_count,lease_owner,lease_until,fence)
SELECT job_id,'blood_donations','moh_pdn_blood_donations','national',now()+schedule_offset,
       'leased',now(),1,'worker-a',now()+interval '1 day',1
FROM (VALUES ('blood-donations-1',interval '0 seconds'),('blood-donations-2',interval '1 second'))
  AS fixture(job_id,schedule_offset);
INSERT INTO rakyatdata.ingestion_run (dataset_id,run_id,job_id,attempt,captured_fence,source_config_revision,started_at,outcome)
SELECT dataset_id,'run-'||job_id,job_id,1,1,'v1',now(),'running' FROM rakyatdata.ingestion_job
WHERE job_id IN ('chain-1','chain-2','chain-3','chain-4','stale','wrong-fence','fence-advanced','wrong-owner','expired','not-leased','disabled','source-revision','blob-conflict','version-conflict','reject-failed','reject-quarantined','concurrent-1','concurrent-2','verified-storage-1','blood-donations-1','blood-donations-2');
COMMIT;
