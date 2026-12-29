-- A pending refund can succeed or fail later, and that webhook can be lost too.
-- The reconciler re-checks these payments until the refund settles.
ALTER TABLE payments ADD COLUMN refund_pending BOOLEAN NOT NULL DEFAULT false;
