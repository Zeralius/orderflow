# A public demo on one server

This runs the whole OrderFlow system on one small Linux server, with HTTPS, so a reviewer can open a
link and place orders. Everything it needs is in [`deploy/demo`](../deploy/demo):

| File | What it does |
|---|---|
| `compose.demo.yaml` | An override for `compose.yaml`: Caddy in front, passwords from `.env`, Keycloak in production mode behind `/auth`, memory limits on every container, every other port on `127.0.0.1` only, images from GHCR |
| `Caddyfile` | HTTPS with a Let's Encrypt certificate, and which path goes where |
| `compose.behind-proxy.yaml`, `Caddyfile.behind-proxy` | For a server where Traefik or nginx already has ports 80 and 443, see below |
| `.env.example` | The settings and passwords; copy it to `.env` |
| `setup.sh` | Pulls (or builds) the images, starts everything, sets up Keycloak, runs the three demo orders as a smoke test. Safe to run again to update |
| `demo.sh` | Places the three demo orders (confirmed, out of stock, payment declined) against any address |
| `restock.sh` | Resets the stock levels, for a nightly cron job, so the shop never runs out |
| `postgres/02-keycloak.sql` | Creates Keycloak's own database |

The workflow [`images.yml`](../.github/workflows/images.yml) builds the five service images for
`linux/amd64` and `linux/arm64` and publishes them to `ghcr.io/zeralius/orderflow-<service>` on every
push to `main`.

## What is public and what isn't

Public, on `https://<your host>`:

- `/swagger-ui.html` (the front page redirects there): the API documentation. "Authorize" logs in
  through Keycloak as `alice`, `bob` or `carol` (password = name).
- `/api/...`: the API, through the gateway, which checks the token and limits the request rate.
- `/auth/...`: Keycloak's login pages and token endpoint, nothing else. `/auth/admin` answers 404.
- `/grafana/`: the dashboard, read-only for visitors.
- `/mail/`: Mailpit, the order emails the demo sent. These are fake addresses, nothing leaves the server.

Private, only through an SSH tunnel: Jaeger, Prometheus, Kafka UI, Keycloak's admin console, the
database and the services' own ports. Every one of them listens on `127.0.0.1` only. For example:

```bash
ssh -L 16686:localhost:16686 -L 8180:localhost:8180 you@your-server
# then http://localhost:16686 (Jaeger) and http://localhost:8180/auth/admin (Keycloak)
```

The demo user `admin` gets its own password from `.env`, so visitors can't use the admin-only
payment switch. `alice`, `bob` and `carol` keep their public passwords on purpose.

## Cost

The stack needs about 4 vCPU and 6 GB of RAM. In a load test with 40 dashboard visitors and constant
orders it used about 4 GB. The memory limits add up to about 7 GB, but the containers never reach them
all at once.

| Option | Size | Price (December 2026) | Notes |
|---|---|---|---|
| Hetzner Cloud CX33 | 4 vCPU (x86), 8 GB, 80 GB | about €8.50 a month, plus about €0.50 for the IPv4 address | The cheapest fit. Prices went up on 15 June 2026. Sometimes sold out in a location: try another one |
| Hetzner Cloud CAX21 | 4 vCPU (ARM), 8 GB, 80 GB | about €10.50 a month, plus IPv4 | Works the same: the images are built for ARM too |
| Oracle Cloud Always Free | Ampere A1, up to 2 OCPU and 12 GB | €0 | Free, but needs a credit card to sign up, ARM capacity is often unavailable, and Oracle may reclaim idle instances |

Hetzner bills by the hour, so a demo that runs only for a few weeks of job applications costs a few
euros. A domain costs about €1 to €15 a year; a subdomain of a domain you already own costs nothing.

## Your steps

1. **Get a server.** Ubuntu 24.04 LTS, one of the sizes above, with your SSH key. In the provider's
   firewall, open only ports 22, 80 and 443 (TCP), and 443 UDP for HTTP/3.
2. **Point a hostname at it.** An `A` record such as `orderflow.yourdomain.de` to the server's IPv4
   address (and `AAAA` for IPv6, if it has one). Wait until `dig +short orderflow.yourdomain.de`
   shows the address.
3. **Install Docker** (the official convenience script, or the apt repository):
   ```bash
   curl -fsSL https://get.docker.com | sh
   ```
4. **Make the images public, once.** After the `images` workflow has run on `main` for the first time
   (merge this branch, or run it by hand under Actions), open each of the five packages under
   github.com/Zeralius → Packages → Package settings → Change visibility → Public. Without this the
   server can't pull them. If you'd rather not publish images, skip this and use `setup.sh --build`
   in step 6: it builds everything on the server, which takes about 10 minutes.
5. **Clone and configure:**
   ```bash
   git clone https://github.com/Zeralius/orderflow.git /opt/orderflow
   cd /opt/orderflow
   cp deploy/demo/.env.example deploy/demo/.env
   nano deploy/demo/.env   # DEMO_HOST, ACME_EMAIL, and four long random passwords
   ```
   `openssl rand -base64 24` makes a good password. `.env` is in `.gitignore`.
6. **Start it:**
   ```bash
   deploy/demo/setup.sh
   ```
   The first start takes a few minutes (Keycloak imports the realm, Caddy gets the certificate). At
   the end it places the three demo orders and prints the links.
7. **Reset the stock every night:**
   ```bash
   (crontab -l 2>/dev/null; echo '0 4 * * * /opt/orderflow/deploy/demo/restock.sh >> /var/log/orderflow-restock.log 2>&1') | crontab -
   ```
8. **Put the link in the README** (the "Public demo" section) and on your CV.

To update later: `git pull && deploy/demo/setup.sh`. To stop: `docker compose -f compose.yaml -f
deploy/demo/compose.demo.yaml --env-file deploy/demo/.env --profile apps down` (add `-v` to delete
the data too).

## Behind another reverse proxy

If Traefik or nginx already answers on ports 80 and 443, set these two lines in `.env`:

```bash
DEMO_COMPOSE_EXTRA=deploy/demo/compose.behind-proxy.yaml
PROXY_IP=192.0.2.10   # the address the proxy's requests come from
```

Caddy then listens on port 80 with plain HTTP, and the other proxy holds the certificate and sends
the hostname's traffic there. It has to set `X-Forwarded-For` and `X-Forwarded-Proto` itself and drop
the ones visitors send, which Traefik does by default. `PROXY_IP` is the only address trusted for them.

## Try it on your own machine first

With `DEMO_HOST=localhost` in `.env`, the same setup runs on a laptop with Docker Desktop. Caddy then
uses its own certificate authority instead of Let's Encrypt, so the browser warns about the
certificate and `curl` needs `-k`. `setup.sh` handles that for its smoke test.

## Things to know

- **Kafka keeps no volume.** A restart of the Kafka container empties the topics. The outbox tables
  in PostgreSQL still hold anything that wasn't sent, so no order is lost, but the Kafka UI starts
  empty.
- **Keycloak runs in production mode** (`start`, not `start-dev`) on its own PostgreSQL database,
  behind Caddy with `X-Forwarded` headers, at the path `/auth`. Tokens carry
  `https://<host>/auth/realms/orderflow` as their issuer, and the services check exactly that.
- **Memory:** each Java service is capped at 512 MB with a 224 MB heap and SerialGC. That is slow to
  warm up but steady. Watch it with `docker stats`.
- **Abuse:** the gateway limits the request rate per user and per address. Visitors can only place
  orders in a fake shop; no email leaves the server and no payment is real.
