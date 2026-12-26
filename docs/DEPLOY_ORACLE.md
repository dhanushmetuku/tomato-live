# Deploying Tomato Live on Oracle Cloud Always Free

Runs the full stack (`api`, `worker`, `postgres:16-alpine`, `redis:7-alpine`, `caddy:2-alpine`) 24/7 at **\$0/month** with automatic HTTPS and **no** publicly exposed database/Redis ports.

## 1. Create the Always Free VM

1. Sign up / log in to Oracle Cloud Infrastructure (OCI).
2. Go to **Compute -> Instances -> Create Instance**:
   - **Image:** Ubuntu 24.04 Minimal or Standard (aarch64)
   - **Shape:** `VM.Standard.A1.Flex` (Always Free) — **2 OCPUs, 12 GB RAM**
   - **Boot volume:** 50 GB (default Always Free allocation)
   - **SSH key:** Save the private key locally (`ssh-key.key`)
   - **Networking:** Assign a **Public IPv4 address**
3. Copy the VM's **Public IP** (example below uses `YOUR_VM_IP`).

> If your home region temporarily says "Out of host capacity" for `A1.Flex`, try another Availability Domain, or use `VM.Standard.E2.1.Micro` (1 GB RAM) with a 2 GB swap file (`sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile && echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab`).

## 2. Open Ports 80 and 443 (Both Firewall Layers)

### A. OCI VCN Security List
Go to **Instance -> Primary VNIC -> Subnet -> Default Security List -> Add Ingress Rules**:
- Source CIDR: `0.0.0.0/0`, Protocol: `TCP`, Destination Port Range: `80`
- Source CIDR: `0.0.0.0/0`, Protocol: `TCP`, Destination Port Range: `443`
- Source CIDR: `0.0.0.0/0`, Protocol: `UDP`, Destination Port Range: `443` (optional, HTTP/3)

Do **not** open `5432`, `6379`, or `8000`.

### B. Ubuntu OS Firewall (Oracle images block 80/443 in `iptables` by default)
SSH into the VM:

```bash
ssh -i ssh-key.key ubuntu@YOUR_VM_IP
```

Allow HTTP and HTTPS before the default `REJECT` rule and persist:

```bash
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
sudo iptables -I INPUT 6 -m state --state NEW -p udp --dport 443 -j ACCEPT
sudo netfilter-persistent save
```

*(If `netfilter-persistent` is not installed yet: `sudo apt install -y iptables-persistent && sudo netfilter-persistent save`.)*

## 3. Install Docker Engine & Compose Plugin

```bash
sudo apt update && sudo apt upgrade -y
sudo apt install -y ca-certificates curl gnupg git
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo usermod -aG docker "$USER"
newgrp docker
```

## 4. Clone Repo & Create `.env`

```bash
git clone https://github.com/dhanushmetuku/tomato-live.git
cd tomato-live
cp .env.example .env
```

Generate strong random secrets on the VM (never commit `.env`):

```bash
python3 -c "import secrets; print('POSTGRES_PASSWORD=' + secrets.token_hex(16)); print('JWT_SECRET=' + secrets.token_urlsafe(32))"
```

Edit `.env` (`nano .env`) and set:
- `APP_ENV=production`
- `PUBLIC_DOMAIN=YOUR_VM_IP.sslip.io` (automatic free HTTPS via Let's Encrypt — replace `YOUR_VM_IP` with dots intact, e.g. `129.154.10.20.sslip.io`)
- `POSTGRES_PASSWORD=<generated value>`
- `JWT_SECRET=<generated value>`
- `EVAL_ENABLED=true`
- `PAYMENT_WEBHOOK_SECRET=<value required by the problem brief>`
- `SEED_DEMO=true` and passwords for `DEMO_CUSTOMER_PASSWORD`, `DEMO_RESTAURANT_PASSWORD`, `DEMO_RIDER_PASSWORD`
- Optional: `ADMIN_EMAIL` / `ADMIN_PASSWORD` and `LLM_API_KEY` (leave `LLM_API_KEY` blank for deterministic template mode)

## 5. Start Production Stack

```bash
docker compose -f docker-compose.prod.yml up --build -d
docker compose -f docker-compose.prod.yml ps
```

Check logs if Caddy is still issuing the TLS certificate (~10–20 s):

```bash
docker compose -f docker-compose.prod.yml logs --tail=30 caddy api worker
```

## 6. Verify Live HTTPS & Load Test

Open in an incognito window:
- `https://YOUR_VM_IP.sslip.io/` (redirects to `/docs`)
- `https://YOUR_VM_IP.sslip.io/docs`
- `https://YOUR_VM_IP.sslip.io/healthz` -> `{"status":"ok","checks":{"postgres":"ok","redis":"ok"}}`

Run the simulator against your live URL:

```bash
docker compose -f docker-compose.prod.yml run --rm api \
  python -m scripts.simulate --base-url https://YOUR_VM_IP.sslip.io --load
```

*(Note: verify `PAYMENT_WEBHOOK_SECRET` is passed via `.env` / environment; `api` already has `env_file: .env`.)*

Once verified, update the **Live URL** section in `README.md` with `https://YOUR_VM_IP.sslip.io` and submit!
