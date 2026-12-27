-- Earlier workers counted successful claims too. Keep active leases and scheduled
-- retry times unchanged, and start counting consecutive failures on the next run.
UPDATE clip_upload_jobs
SET attempts = 0
WHERE attempts > 0 AND state IN ('CREATING', 'UPLOADING', 'VERIFYING', 'STORED', 'ABORTING');
