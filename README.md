# HelioFlock v3.0 — Cloud GPU Cost Optimizer, IdleGuard & Clean-Grid Router

**Live Tool (No Signup Required):** https://helioflock.onrender.com

HelioFlock helps AI engineers stop overpaying 40–80% on cloud GPUs and idle pods.

## What v3.0 Does in 5 Seconds
1. **Zero-Login GPU Cost & VRAM Optimizer:** Pick your model size (`7B`–`120B+`), workload (`QLoRA`, `LoRA BF16`, `Batch Inference`, `Full Fine-Tune`), dataset source, and hours → instantly ranks optimal GPU setups by **$/GB VRAM/hr** against an H100 SXM baseline.
2. **1-Line `IdleGuard` Auto-Stopper (`guard.py`):** Open-source, zero-signup watchdog that monitors `nvidia-smi` inside any pod and stops RunPod/cloud instances automatically if all GPUs sit `<5%` utilized overnight.
   ```bash
   curl -sL https://helioflock.onrender.com/download/guard.py -o guard.py
   python3 guard.py --idle-mins 15 --hourly-rate 2.09
