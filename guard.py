"""
HelioFlock IdleGuard — Zero-Signup Idle GPU Auto-Stopper
Stops RunPod / cloud pods automatically if training finishes or crashes overnight.

Usage inside any GPU pod:
  curl -sL https://helioflock.onrender.com/download/guard.py -o guard.py
  python3 guard.py --idle-mins 15 --hourly-rate 2.09
"""
import argparse
import os
import shutil
import subprocess
import time
import urllib.request
import json


def get_max_gpu_util() -> int:
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=utilization.gpu", "--format=csv,noheader,nounits"],
            text=True,
            timeout=5,
        )
        vals = [int(line.strip()) for line in out.strip().splitlines() if line.strip().isdigit()]
        return max(vals) if vals else 0
    except Exception:
        return -1


def send_webhook(url: str, msg: str):
    if not url:
        return
    try:
        data = json.dumps({"content": msg, "text": msg}).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=5)
    except Exception:
        pass


def stop_pod(dry_run: bool, webhook: str, hourly_rate: float):
    saved_est = round(hourly_rate * 8, 2)
    msg = f"[HelioFlock IdleGuard] GPU stayed idle. Auto-stopping pod now (~${saved_est} saved overnight)."
    print(msg, flush=True)
    send_webhook(webhook, msg)
    if dry_run:
        print("[Dry-Run] Skipping actual shutdown command.", flush=True)
        return

    pod_id = os.getenv("RUNPOD_POD_ID", "").strip()
    if pod_id and shutil.which("runpodctl"):
        subprocess.run(["runpodctl", "stop", "pod", pod_id], check=False)
    else:
        subprocess.run(["sudo", "shutdown", "-h", "now"], check=False)


def main():
    parser = argparse.ArgumentParser(description="Stop idle GPU pods automatically")
    parser.add_argument("--idle-mins", type=int, default=15, help="Minutes below threshold before stopping")
    parser.add_argument("--threshold", type=int, default=5, help="GPU utilization % considered idle")
    parser.add_argument("--hourly-rate", type=float, default=1.0, help="GPU $/hr for savings estimate")
    parser.add_argument("--webhook", default="", help="Optional Discord/Slack webhook URL")
    parser.add_argument("--dry-run", action="store_true", help="Test without actually shutting down")
    args = parser.parse_args()

    print(f"[IdleGuard] Watching GPUs (idle < {args.threshold}% for {args.idle_mins}m)...", flush=True)
    idle_seconds = 0
    poll_interval = 30

    while True:
        util = get_max_gpu_util()
        if util < 0:
            print("[IdleGuard] nvidia-smi not found — waiting...", flush=True)
        elif util < args.threshold:
            idle_seconds += poll_interval
            print(f"[IdleGuard] GPU util {util}% | Idle {idle_seconds // 60}m/{args.idle_mins}m", flush=True)
            if idle_seconds >= args.idle_mins * 60:
                stop_pod(args.dry_run, args.webhook, args.hourly_rate)
                break
        else:
            if idle_seconds > 0:
                print(f"[IdleGuard] GPU active ({util}%) — resetting idle timer.", flush=True)
            idle_seconds = 0
        time.sleep(poll_interval)


if __name__ == "__main__":
    main()