# HelioFlock v2.1 — Biomimetic Cross-Cloud AI & Clean-Energy Router

**Live Platform:** https://helioflock.onrender.com

HelioFlock routes flexible AI training, fine-tuning, and batch workloads like migrating birds toward regions with lower GPU prices, cold outside air (near-zero cooling water), live renewable grids, and curtailed behind-the-meter power.

## What Makes HelioFlock Different
1. **24/7 Live Earth & Grid Telemetry:** Combines Open-Meteo, MET Norway (`api.met.no`), and the official UK National Grid Carbon Intensity API across 9 global hubs.
2. **Data-Gravity Preflight Guardrail:** Prevents AWS/GCP egress-fee traps by checking dataset transfer costs vs. compute savings before migration.
3. **Compliance Region Pinning:** Lock workloads inside `EU` (GDPR), `NA`, `APAC`, or `Global`.
4. **Net-ROI Migration Guardrail:** Only migrates mid-run when `(Gross Savings - Transfer/Boot Overhead) > $0`.
5. **Stranded-Energy Clearinghouse:** Lets solar, wind, and hydro sites list surplus MW directly into the compute router.
6. **Transparent Audit Formulas & Verified Receipts:** Exports auditable JSON receipts (`$ saved`, `L freshwater saved`, `kg CO₂ avoided`) and tracks a 15% performance billing ledger in PostgreSQL.

## Quickstart (Connect Any PyTorch / Python Job)
1. Open https://helioflock.onrender.com and click **+ Get Free API Key & CLI**.
2. Download `cli.py` and wrap your training script:
   ```bash
   pip install httpx
   python cli.py --server https://helioflock.onrender.com --key YOUR_API_KEY run \
     --name my-lora-job --gpus 8 --steps 20 --checkpoint-dir ./checkpoints \
     -- python train.py
