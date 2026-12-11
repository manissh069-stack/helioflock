# HelioFlock — Biomimetic Cross-Cloud Compute & Clean-Energy Router

**Live Demo:** https://helioflock.onrender.com

HelioFlock routes heavy AI training, batch inference, and rendering workloads like migrating birds toward regions with surplus solar/wind energy, low GPU prices, and cold outside air—cutting compute costs by 35–50% while saving freshwater and avoiding CO₂ emissions.

## Biomimicry Architecture
- **Migratory Birds:** Automatically shifts workloads across global hubs toward abundant cheap energy.
- **Plant Stomata:** Scales compute up during renewable surpluses and closes/migrates away during heatwaves.
- **Zero-Egress Checkpointing:** Syncs checkpoints via Cloudflare R2 / local vault so jobs pause and resume seamlessly mid-run.

## 30-Second Quickstart
1. Open https://helioflock.onrender.com and click **+ Get Free API Key & CLI**.
2. Download `cli.py` and run any Python/AI workload:
   ```bash
   pip install httpx
   python cli.py --server https://helioflock.onrender.com --key YOUR_API_KEY run --name my-model --gpus 8 --steps 20 -- python train.py