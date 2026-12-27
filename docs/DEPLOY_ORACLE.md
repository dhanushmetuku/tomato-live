# Deploying Tomato Live on Oracle Cloud Always Free

Two Oracle Cloud Always Free deployment topologies are supported — both run 24/7 at **\$0/month** with automatic HTTPS and **no** publicly exposed database or Redis ports.

- **Topology A (recommended when capacity is available):** Single `VM.Standard.A1.Flex` ARM64 VM (all-in-one, no CPU steal).
- **Topology B (fallback when `A1.Flex` is out of capacity):** Two `VM.Standard.E2.1.Micro` VMs split across one private VCN — `api` + `caddy` on VM 1, `postgres` + `redis` + `worker` on VM 2, communicating over private VCN IPs only with a Redis password.

## Prerequisites (Both Topologies)

Install Docker Engine + Compose plugin on each Ubuntu 24.04 VM:

```bash
sudo apt update && sudo apt upgrade -y
sudo apt install -y ca-certificates curl gnupg git iptables-persistent
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo usermod -aG docker "$USER"
newgrp docker
```

Generate strong secrets (never commit `.env`):

```bash
python3 -c "import secrets; print('POSTGRES_PASSWORD=' + secrets.token_hex(16)); print('REDIS_PASSWORD=' + secrets.token_hex(16)); print('JWT_SECRET=' + secrets.token_urlsafe(32))"
```

---

## Topology A — Single `VM.Standard.A1.Flex` ARM64 (All-in-One)

All images (`python:3.12-slim`, `postgres:16-alpine`, `redis:7-alpine`, `caddy:2-alpine`) publish native `linux/arm64` manifests — no emulation is needed.

### 1. Create the VM
- **Image:** Ubuntu 24.04 Minimal or Standard (`aarch64`)
- **Shape:** `VM.Standard.A1.Flex` (Always Free) — **2 OCPUs, 12 GB RAM** (or 1 OCPU / 6 GB RAM)
- **Boot volume:** 50 GB
- **Networking:** Public IPv4 address (`YOUR_VM_IP`)

### 2. Firewall (Ports 80 and 443 only)
- **OCI Security List Ingress:** `0.0.0.0/0` -> TCP `80`, TCP `443`, UDP `443` (optional HTTP/3). Do **not** open `5432`, `6379`, or `8000`.
- **Ubuntu `iptables`:**
  ```bash
  sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
  sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
  sudo iptables -I INPUT 6 -m state --state NEW -p udp --dport 443 -j ACCEPT
  sudo netfilter-persistent save
  ```

### 3. Clone, Configure `.env`, and Start
```bash
git clone https://github.com/dhanushmetuku/tomato-live.git
cd tomato-live
cp .env.example .env
chmod 600 .env
```

Set in `.env`:
- `APP_ENV=production`
- `PUBLIC_DOMAIN=YOUR_VM_IP.sslip.io`
- `POSTGRES_PASSWORD=<generated value>`
- `JWT_SECRET=<generated value>`
- `EVAL_ENABLED=true`
- `PAYMENT_WEBHOOK_SECRET=<value required by the problem brief>`
- `SEED_DEMO=true` and `DEMO_CUSTOMER_PASSWORD`, `DEMO_RESTAURANT_PASSWORD`, `DEMO_RIDER_PASSWORD`
- Optional: `ADMIN_EMAIL`, `ADMIN_PASSWORD`, `LLM_API_KEY` (leave `LLM_API_KEY` blank for template mode)

Start with the A1 override ([docker-compose.a1.yml](../docker-compose.a1.yml) raises Postgres `shared_buffers=512MB`, `max_connections=80`, Redis `512mb`, API pool `20`, worker pool `10`):

```bash
docker compose -f docker-compose.prod.yml -f docker-compose.a1.yml up --build -d
docker compose -f docker-compose.prod.yml -f docker-compose.a1.yml ps
```

---

## Topology B — Two `VM.Standard.E2.1.Micro` VMs (Private VCN Split)

Splits TLS/HTTP work away from PostgreSQL/Redis/worker so neither micro VM runs all 5 containers on one burstable core. **No database or Redis ports are ever exposed publicly.**

```text
Internet (HTTPS :443)
   │
   ▼
VM 1: tomato-api-edge (10.0.0.10)        VM 2: tomato-data-worker (10.0.0.20)
  caddy + api  ──── private VCN ────►      postgres (:5432, SCRAM-SHA-256)
  (ports 80/443 only)  10.0.0.10/32        redis    (:6379, requirepass)
                                           worker   (writes worker:heartbeat)
```

*(Note: even split across two VMs, `VM.Standard.E2.1.Micro` has a burstable 1/8 OCPU baseline; under sustained load it can still experience hypervisor CPU steal. Use Topology A whenever `A1.Flex` capacity is available.)*

### 1. Create Both VMs in the Same VCN Subnet
- **Image:** Ubuntu 24.04 (`x86_64`) on both VMs
- **Shape:** `VM.Standard.E2.1.Micro` (Always Free includes 2)
- Add a 2 GB swap file on each VM:
  ```bash
  sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile
  sudo mkswap /swapfile && sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
  ```
- Note the private VCN IPs (examples below):
  - `API_PRIVATE_IP=10.0.0.10` (VM 1, assign Public IPv4 `API_PUBLIC_IP`)
  - `DATA_PRIVATE_IP=10.0.0.20` (VM 2; public IP only needed if you SSH directly without a bastion — lock SSH `22` to your IP and never open `5432`/`6379` to `0.0.0.0/0`)

### 2. Firewall Rules (Strict Private-IP Allowlist)

**OCI Security List (or per-VM NSGs):**
- **VM 1 (`tomato-api-edge`):**
  - Ingress `0.0.0.0/0` -> TCP `80`, TCP `443`, UDP `443`
  - Ingress `YOUR_IP/32` -> TCP `22`
  - Do **not** open `5432`, `6379`, or `8000`.
- **VM 2 (`tomato-data-worker`):**
  - Ingress **`API_PRIVATE_IP/32`** (e.g. `10.0.0.10/32`) -> TCP `5432` (PostgreSQL)
  - Ingress **`API_PRIVATE_IP/32`** (e.g. `10.0.0.10/32`) -> TCP `6379` (Redis)
  - Ingress `YOUR_IP/32` -> TCP `22` (or jump through VM 1)
  - **Never** allow `0.0.0.0/0` on `5432` or `6379`.

**Ubuntu `iptables`:**
- On **VM 1**:
  ```bash
  sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
  sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
  sudo iptables -I INPUT 6 -m state --state NEW -p udp --dport 443 -j ACCEPT
  sudo netfilter-persistent save
  ```
- On **VM 2** (replace `10.0.0.10` with your real `API_PRIVATE_IP`):
  ```bash
  sudo iptables -I INPUT 6 -m state --state NEW -s 10.0.0.10/32 -p tcp --dport 5432 -j ACCEPT
  sudo iptables -I INPUT 6 -m state --state NEW -s 10.0.0.10/32 -p tcp --dport 6379 -j ACCEPT
  sudo netfilter-persistent save
  ```

### 3. Shared `.env` Values (Same Secrets on Both VMs)
Clone the repo on **both** VMs and create `chmod 600 .env` with matching credentials:
- `APP_ENV=production`
- `DATA_PRIVATE_IP=10.0.0.20` (exact private IP of VM 2)
- `POSTGRES_DB=tomato`
- `POSTGRES_USER=tomato`
- `POSTGRES_PASSWORD=<generated value>` (URL-safe hex only so it needs no percent-encoding in `DATABASE_URL`/`REDIS_URL`)
- `REDIS_PASSWORD=<generated value>` (URL-safe hex only)
- `JWT_SECRET=<generated value>`
- `EVAL_ENABLED=true`
- `PAYMENT_WEBHOOK_SECRET=<value required by the problem brief>`
- `SEED_DEMO=true` and `DEMO_CUSTOMER_PASSWORD`, `DEMO_RESTAURANT_PASSWORD`, `DEMO_RIDER_PASSWORD`
- VM 1 only also requires `PUBLIC_DOMAIN=API_PUBLIC_IP.sslip.io`

### 4. Start VM 2 First (`postgres`, `redis`, `migrate`, `worker`)
[docker-compose.data.yml](../docker-compose.data.yml) binds `5432` and `6379` **exclusively** to `${DATA_PRIVATE_IP}` (never `0.0.0.0`), enforces `scram-sha-256` on Postgres, enforces `--requirepass` on Redis, and limits pools to `15` on worker (`15 + 15 = 30 <= max_connections=40`):

```bash
docker compose -f docker-compose.data.yml up --build -d
docker compose -f docker-compose.data.yml ps
```

Confirm `migrate` exited `0` and `worker` logs `worker_heartbeat` with `"heartbeat_written": true`.

### 5. Start VM 1 (`api`, `caddy`)
[docker-compose.edge.yml](../docker-compose.edge.yml) connects strictly to `DATA_PRIVATE_IP:5432` and `DATA_PRIVATE_IP:6379` with Redis password authentication:

```bash
docker compose -f docker-compose.edge.yml up --build -d
docker compose -f docker-compose.edge.yml ps
```

### 6. Confirm No Public DB/Redis Ports
From your laptop (outside the VCN), verify neither `5432` nor `6379` accepts connections on either VM's public IP:

```bash
nc -zv -w 3 API_PUBLIC_IP 5432 6379
nc -zv -w 3 DATA_PUBLIC_IP 5432 6379
```

Both commands should time out or be refused.

---

## Verify Live HTTPS & Run `scripts/simulate.py` With DB Invariant Sampling

Check endpoints (replace `DOMAIN` with `YOUR_VM_IP.sslip.io` or `API_PUBLIC_IP.sslip.io`):
- `https://DOMAIN/` -> `307` redirect to `/docs`
- `https://DOMAIN/docs` -> `200`
- `https://DOMAIN/healthz` -> `200 {"status":"ok","checks":{"postgres":"ok","redis":"ok","worker":"ok"}}`

`scripts/simulate.py` **fails if `db_invariant_samples == 0`**. Open an SSH tunnel to PostgreSQL so the simulator samples invariants live every 2 seconds without opening port `5432` publicly:

```bash
# Topology A (single VM):
ssh -N -L 15432:127.0.0.1:5432 -i ssh-key.key ubuntu@YOUR_VM_IP

# Topology B (two VMs, forwarding through VM 1 to VM 2 private IP):
ssh -N -L 15432:10.0.0.20:5432 -i ssh-key.key ubuntu@API_PUBLIC_IP
```

In a second terminal (pass `PAYMENT_WEBHOOK_SECRET` and `DATABASE_URL` via env only, never commit them):

```bash
export PAYMENT_WEBHOOK_SECRET="<brief test secret>"
export DATABASE_URL="postgresql://tomato:<POSTGRES_PASSWORD>@127.0.0.1:15432/tomato"
python -m scripts.simulate --base-url https://DOMAIN --load
```
