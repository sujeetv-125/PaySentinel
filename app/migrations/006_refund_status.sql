-- A refund can fail after it has been counted. It is kept and marked, so that it
-- is never counted again.
ALTER TABLE refunds ADD COLUMN status TEXT NOT NULL DEFAULT 'processed'
    CHECK (status IN ('processed', 'failed'));
