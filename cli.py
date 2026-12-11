"""
HelioFlock Customer CLI
Usage example:
  python cli.py --server http://127.0.0.1:8000 --key hf_demo_key_123 run --name my-llm --gpus 8 --steps 12 -- python sample_train.py --checkpoint-dir ./workspaces/cli_test --total-steps 12
"""
import argparse
import subprocess
import sys
import time
import httpx


def main():
    parser = argparse.ArgumentParser(description="HelioFlock Customer Runner CLI")
    parser.add_argument("--server", default="http://127.0.0.1:8000", help="HelioFlock Control Plane URL")
    parser.add_argument("--key", required=True, help="Customer API Key (e.g. hf_demo_key_123)")

    sub = parser.add_subparsers(dest="cmd", required=True)
    run_p = sub.add_parser("run", help="Route & monitor a training command")
    run_p.add_argument("--name", required=True)
    run_p.add_argument("--gpus", type=int, default=8)
    run_p.add_argument("--steps", type=int, default=20)
    run_p.add_argument("command", nargs=argparse.REMAINDER)

    args = parser.parse_args()
    if args.cmd == "run":
        cmd = args.command
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        if not cmd:
            print("Error: Provide a command after --, e.g. -- python my_train.py")
            sys.exit(1)

        with httpx.Client(timeout=10.0) as client:
            res = client.post(
                f"{args.server}/api/external/register",
                headers={"X-API-Key": args.key},
                json={"name": args.name, "gpus": args.gpus, "total_steps": args.steps},
            )
            res.raise_for_status()
            data = res.json()
            job_id = data["job"]["job_id"]
            hub = data["target_hub"]

        print(f"[HelioFlock] Job #{job_id} routed to: {hub['name']} (${hub['gpu_price_usd_hr']}/hr | {hub['temp_c']}°C)")
        proc = subprocess.Popen(cmd)

        step = 0
        while proc.poll() is None:
            time.sleep(3)
            step = min(args.steps, step + 1)
            try:
                with httpx.Client(timeout=5.0) as client:
                    hb = client.post(
                        f"{args.server}/api/external/{job_id}/heartbeat",
                        headers={"X-API-Key": args.key},
                        json={"current_step": step, "log": f"External worker heartbeat step {step}/{args.steps}"},
                    ).json()
                    if hb.get("migrate_to"):
                        new_hub = hb["migrate_to"]
                        print(
                            f"[HelioFlock] MIGRATION ADVISORY -> Move checkpoint to "
                            f"{new_hub['name']} (Score {new_hub['flock_score']})"
                        )
            except Exception:
                pass

        with httpx.Client(timeout=5.0) as client:
            client.post(
                f"{args.server}/api/external/{job_id}/complete",
                headers={"X-API-Key": args.key},
            )
        print(f"[HelioFlock] Finished with exit code {proc.returncode}. View verified savings on dashboard.")


if __name__ == "__main__":
    main()