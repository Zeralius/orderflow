-- Chosen by the client and repeated with every retry, so that a lost answer doesn't lead to a second order.
-- Orders without a key are allowed: NULLs don't collide in a unique constraint.
ALTER TABLE orders ADD COLUMN idempotency_key VARCHAR(100);

ALTER TABLE orders ADD CONSTRAINT uq_orders_customer_idempotency_key UNIQUE (customer_id, idempotency_key);
