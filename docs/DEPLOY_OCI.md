# Deploying to Oracle Cloud (Always Free)

Step-by-step: provision an **VM.Standard.A1.Flex** (Ampere, arm64) instance on OCI's
Always Free tier, lock down its network, and deploy the compose stack over SSH.

Why A1.Flex: the Always Free tier grants up to **4 OCPUs + 24 GB RAM** of Ampere A1 —
genuinely free forever, and arm64, which is exactly what the Dockerfile builds natively
(same architecture as an Apple Silicon Mac, so what you tested locally is what runs there).

---

## 1. Create the instance

1. Sign up / sign in at <https://cloud.oracle.com>. Note your **home region** — Always Free
   A1 capacity is per-region and sometimes scarce; if instance creation fails with
   "out of capacity", retry later or script the retry (search "OCI A1 capacity retry").
2. **Compute → Instances → Create instance.**
3. Name: `job-orchestrator`.
4. **Image and shape**:
   - Shape: click *Change shape* → *Ampere* → **VM.Standard.A1.Flex**.
     Give it **2 OCPUs / 12 GB** (leaves free-tier headroom) or the full 4/24.
   - Image: *Change image* → **Ubuntu 24.04** (the **aarch64** build is selected
     automatically for A1).
5. **Networking**: accept the default new VCN + public subnet, and make sure
   **"Assign a public IPv4 address" is checked**.
6. **SSH keys**: upload your public key (`~/.ssh/id_ed25519.pub`), or generate one first
   with `ssh-keygen -t ed25519`.
7. Create, wait for state **Running**, and note the **public IP** (call it `$VM_IP`).

## 2. Open the right ports — and only those

Two firewalls stand between the internet and the app: OCI's **security list** (cloud level)
and **iptables inside the VM** (Oracle's Ubuntu images ship with a restrictive ruleset —
forgetting this second one is the classic "security list is open but nothing connects").

### 2a. OCI security list

**Networking → Virtual cloud networks → (your VCN) → Security Lists → Default Security
List → Add Ingress Rules:**

| Source CIDR | Protocol | Dest. port | Purpose |
|---|---|---|---|
| `0.0.0.0/0` | TCP | 22 | SSH (already present by default) |
| `0.0.0.0/0` | TCP | 8080 | job submission API |
| `<your-ip>/32` preferably, else `0.0.0.0/0` | TCP | 3000 | Grafana |

**Deliberately absent: 6379 (Redis) and 9090 (Prometheus).** Redis has no `ports:` mapping
in the compose file at all — it exists only on the Docker-internal network, so even a
misconfigured security list could not expose it. Prometheus binds to `127.0.0.1` only;
reach it via SSH tunnel: `ssh -L 9090:localhost:9090 ubuntu@$VM_IP`, then open
<http://localhost:9090>.

### 2b. In-VM iptables (the gotcha)

After SSH-ing in (step 4), open the same app ports in the VM's own firewall:

```bash
sudo iptables -I INPUT 5 -p tcp --dport 8080 -j ACCEPT
sudo iptables -I INPUT 5 -p tcp --dport 3000 -j ACCEPT
sudo netfilter-persistent save
```

## 3. Install Docker on the VM

```bash
ssh ubuntu@$VM_IP
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker ubuntu
exit    # re-login so the group change takes effect
```

## 4. Ship the project and deploy

From your machine, in the project directory:

```bash
rsync -avz --exclude target --exclude .git --exclude .claude ./ ubuntu@$VM_IP:~/job-orchestrator/
```

On the VM:

```bash
ssh ubuntu@$VM_IP
cd ~/job-orchestrator

# Production posture for Grafana BEFORE first start: no anonymous access, real password.
cat > .env <<'EOF'
GRAFANA_ANONYMOUS=false
GRAFANA_ADMIN_PASSWORD=pick-something-strong-here
EOF

docker compose up -d --build     # first build takes a few minutes on 2 OCPUs
docker compose ps                # everything should reach Up / healthy
```

## 5. Smoke-test from your machine

```bash
curl -s -X POST http://$VM_IP:8080/jobs -H 'Content-Type: application/json' \
  -d '{"type":"smoke","payload":{"hello":"cloud"},"targetService":"smoke-svc"}'
# take the "id" from the response:
curl -s http://$VM_IP:8080/jobs/<id>          # → COMPLETED within a second or two
```

Open **http://$VM_IP:3000** → log in (admin / your `.env` password) → *Job Orchestrator*
dashboard: the smoke job should already be on the state-transition panels.

Run the load test against it (from your machine, see `loadtest/k6/`):

```bash
k6 run -e BASE_URL=http://$VM_IP:8080 -e SCENARIO=burst loadtest/k6/load-test.js
```

## 6. Day-2 basics

```bash
docker compose logs -f worker-1            # follow a worker's dispatch log
docker compose exec redis redis-cli        # inspect queues from inside the network
docker compose pull && docker compose up -d --build    # redeploy after changes (rsync first)
```

Notes / honest limits:
- This is a single-VM deployment: fine for a portfolio system with real observability,
  not HA. The A1 free tier can host it all comfortably.
- Compose restarts containers on crash but not on VM reboot unless you add
  `restart: unless-stopped` to services (worth adding once stable).
- Keep the OS patched (`sudo apt update && sudo apt upgrade`) — the VM is internet-facing.
