-- Bonus Phase 9: store multi-stop batch sequence on orders when 2 orders share a route.

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS batch_group_id UUID NULL,
    ADD COLUMN IF NOT EXISTS batch_stops JSONB NULL;

CREATE INDEX IF NOT EXISTS orders_batch_group_idx
    ON orders (batch_group_id)
    WHERE batch_group_id IS NOT NULL;
