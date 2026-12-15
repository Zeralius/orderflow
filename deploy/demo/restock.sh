#!/usr/bin/env bash
# Puts the demo catalogue back to its starting stock, so visitors never find the shop sold out.
# Orders and payments stay; only the stock levels are reset. Meant for a nightly cron job:
#
#   0 4 * * * /opt/orderflow/deploy/demo/restock.sh >> /var/log/orderflow-restock.log 2>&1
#
# The numbers match the Flyway seed in inventory-service (V3__demo_products.sql).
set -euo pipefail
cd "$(dirname "$0")/../.."

docker compose -f compose.yaml -f deploy/demo/compose.demo.yaml --env-file deploy/demo/.env \
  --profile apps exec -T postgres psql -U orderflow -d inventory -v ON_ERROR_STOP=1 -q <<'SQL'
UPDATE products p
SET available_quantity = seed.quantity, version = p.version + 1
FROM (VALUES
    ('BOOK-JAVA25',    100),
    ('MUG-COFFEE',     250),
    ('KEYBOARD-MECH',   25),
    ('HEADSET-PRO',     10),
    ('LAPTOP-STAND',    40),
    ('LIMITED-POSTER',   1)
) AS seed (sku, quantity)
WHERE p.sku = seed.sku;
SQL
echo "$(date -Is) stock reset"
