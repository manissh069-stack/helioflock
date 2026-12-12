import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field, asdict
from typing import Dict, List

from cloud_vault import sync_checkpoint
from db import init_db, load_all_jobs, mask_key, save_job
from engine import (
    BASELINE_CO2_KG_PER_KWH,
    BASELINE_PRICE_HR,
    BASELINE_WATER_L_PER_KWH,
    GPU_POWER_KW,
    HubScore,
    calculate_net_migration_roi,
    evaluate_all_hubs,
)

WORKSPACE_DIR = os.path.abspath("workspaces")
os.makedirs(WORKSPACE_DIR, exist_ok=True)
MAX_CONCURRENT_SANDBOX_JOBS = 2


@dataclass
class JobRecord:
    job_id: str
    name: str
    gpus: int
    total_steps: int
    current_step: int = 0
    status: str = "QUEUED"
    auto_migrate: bool = True
    region_scope: str = "ALL"
    is_sandbox: bool = True
    runpod_pod_id: str = ""
    current_hub_id: str = ""
    current_hub_name: str = ""
    current_hub_score: float = 0.0
    money_saved_usd: float = 0.0
    water_saved_liters: float = 0.0
    co2_avoided_kg: float = 0.0
    logs: List[str] = field(default_factory=list)
    migration_history: List[dict] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    api_key: str = "hf_demo_key_123"

    def to_dict(self) -> dict:
        return asdict(self)

    def to_public_dict(self) -> dict:
        d = asdict(self)
        d["api_key"] = mask_key(d.get("api_key", ""))
        return d


class JobManager:
    def __init__(self):
        init_db()
        self.jobs: Dict[str, JobRecord] = {}
        self.processes: Dict[str, subprocess.Popen] = {}
        for d in load_all_jobs():
            if d["status"] in ("RUNNING", "MIGRATING"):
                d["status"] = "INTERRUPTED"
            self.jobs[d["job_id"]] = JobRecord(**d)

    def active_sandbox_count(self) -> int:
        return sum(1 for jid, proc in self.processes.items() if proc.poll() is None)

    def _job_ckpt_dir(self, job_id: str) -> str:
        return os.path.join(WORKSPACE_DIR, job_id)

    def _append_log(self, job: JobRecord, line: str):
        ts = time.strftime("%H:%M:%S")
        job.logs.append(f"[{ts}] {line}")
        if len(job.logs) > 80:
            job.logs = job.logs[-80:]

    def _sync_to_zero_egress_vault(self, job: JobRecord):
        src = os.path.join(self._job_ckpt_dir(job.job_id), "checkpoint.json")
        if os.path.exists(src):
            location = sync_checkpoint(job.job_id, src)
            self._append_log(job, f"Checkpoint synced -> {location}")

    def _read_progress(self, job: JobRecord):
        ckpt = os.path.join(self._job_ckpt_dir(job.job_id), "checkpoint.json")
        if os.path.exists(ckpt):
            try:
                with open(ckpt, "r") as f:
                    data = json.load(f)
                new_step = int(data.get("step", job.current_step))
                if new_step > job.current_step:
                    delta_steps = new_step - job.current_step
                    job.current_step = new_step
                    self._accumulate_savings(job, delta_steps * 0.5)
            except Exception:
                pass

    def _accumulate_savings(self, job: JobRecord, simulated_hours: float):
        hub = getattr(job, "_active_hub_obj", None)
        price_hr = hub.gpu_price_usd_hr if hub else 2.05
        water_l = hub.water_liters_per_kwh if hub else 0.12
        clean_pct = hub.effective_clean_pct if hub else 92.0

        gpu_hours = job.gpus * simulated_hours
        kwh = gpu_hours * GPU_POWER_KW

        saved_usd = max(0.0, (BASELINE_PRICE_HR - price_hr) * gpu_hours)
        saved_water = max(0.0, (BASELINE_WATER_L_PER_KWH - water_l) * kwh)
        saved_co2 = max(0.0, (BASELINE_CO2_KG_PER_KWH * (clean_pct / 100.0)) * kwh)

        job.money_saved_usd = round(job.money_saved_usd + saved_usd, 2)
        job.water_saved_liters = round(job.water_saved_liters + saved_water, 1)
        job.co2_avoided_kg = round(job.co2_avoided_kg + saved_co2, 2)

    async def launch_job(
        self,
        name: str,
        gpus: int,
        total_steps: int,
        auto_migrate: bool = True,
        region_scope: str = "ALL",
        api_key: str = "hf_demo_key_123",
    ) -> JobRecord:
        if self.active_sandbox_count() >= MAX_CONCURRENT_SANDBOX_JOBS:
            raise RuntimeError(f"Sandbox limit reached ({MAX_CONCURRENT_SANDBOX_JOBS} concurrent runs). Use CLI or RunPod BYOC.")

        hubs = await evaluate_all_hubs(region_scope)
        best = hubs[0]

        job_id = str(uuid.uuid4())[:8]
        job = JobRecord(
            job_id=job_id,
            name=name,
            gpus=gpus,
            total_steps=total_steps,
            auto_migrate=auto_migrate,
            region_scope=region_scope.upper(),
            is_sandbox=True,
            current_hub_id=best.hub_id,
            current_hub_name=best.name,
            current_hub_score=best.flock_score,
            api_key=api_key,
        )
        job._active_hub_obj = best
        self.jobs[job_id] = job
        self._append_log(job, f"Sandbox [{job.region_scope}] selected: {best.name} (Score {best.flock_score}, ${best.gpu_price_usd_hr}/hr)")
        self._start_worker(job, best)
        save_job(job.to_dict(), job.api_key)
        return job

    def _start_worker(self, job: JobRecord, hub: HubScore):
        ckpt_dir = self._job_ckpt_dir(job.job_id)
        os.makedirs(ckpt_dir, exist_ok=True)
        pause_flag = os.path.join(ckpt_dir, "pause.flag")
        if os.path.exists(pause_flag):
            os.remove(pause_flag)

        cmd = [
            sys.executable,
            os.path.abspath("sample_train.py"),
            "--checkpoint-dir", ckpt_dir,
            "--total-steps", str(job.total_steps),
            "--hub", hub.name,
        ]
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.processes[job.job_id] = proc
        job.status = "RUNNING"
        asyncio.create_task(self._stream_logs(job, proc))

    async def _stream_logs(self, job: JobRecord, proc: subprocess.Popen):
        loop = asyncio.get_running_loop()
        while True:
            line = await loop.run_in_executor(None, proc.stdout.readline)
            if not line:
                break
            self._append_log(job, line.strip())
            self._read_progress(job)

        rc = await loop.run_in_executor(None, proc.wait)
        self._read_progress(job)
        if job.status != "MIGRATING":
            if job.current_step >= job.total_steps:
                job.status = "COMPLETED"
                self._sync_to_zero_egress_vault(job)
                self._append_log(job, f"Job completed! Saved ${job.money_saved_usd} | {job.water_saved_liters}L water")
            elif rc != 0:
                job.status = "FAILED"
            save_job(job.to_dict(), job.api_key)

    async def migrate_job(self, job_id: str, target_hub: HubScore, reason: str):
        job = self.jobs.get(job_id)
        if not job or job.status != "RUNNING":
            return

        old_hub_name = job.current_hub_name
        old_hub_id = job.current_hub_id
        job.status = "MIGRATING"
        self._append_log(job, f"MIGRATING: {reason} -> {old_hub_name} to {target_hub.name}")

        pause_flag = os.path.join(self._job_ckpt_dir(job_id), "pause.flag")
        with open(pause_flag, "w") as f:
            f.write("migrate")

        proc = self.processes.get(job_id)
        if proc:
            for _ in range(25):
                if proc.poll() is not None:
                    break
                await asyncio.sleep(0.2)
            if proc.poll() is None:
                proc.terminate()

        self._read_progress(job)
        self._sync_to_zero_egress_vault(job)

        job.migration_history.append({
            "timestamp": time.strftime("%H:%M:%S"),
            "from_hub_id": old_hub_id,
            "from_hub": old_hub_name,
            "to_hub_id": target_hub.hub_id,
            "to_hub": target_hub.name,
            "step": job.current_step,
            "reason": reason,
        })
        job.current_hub_id = target_hub.hub_id
        job.current_hub_name = target_hub.name
        job.current_hub_score = target_hub.flock_score
        job._active_hub_obj = target_hub

        self._start_worker(job, target_hub)
        save_job(job.to_dict(), job.api_key)

    async def monitor_loop(self):
        while True:
            await asyncio.sleep(6)
            running_jobs = [j for j in self.jobs.values() if j.status == "RUNNING" and j.auto_migrate and j.job_id in self.processes]
            if not running_jobs:
                continue
            try:
                for job in running_jobs:
                    hubs = await evaluate_all_hubs(job.region_scope)
                    hub_map = {h.hub_id: h for h in hubs}
                    best = hubs[0]
                    current = hub_map.get(job.current_hub_id)
                    if not current:
                        continue
                    job.current_hub_score = current.flock_score
                    job._active_hub_obj = current

                    remaining_hours = max(1.0, (job.total_steps - job.current_step) * 0.5)
                    roi = calculate_net_migration_roi(current, best, job.gpus, remaining_hours)

                    if best.hub_id != current.hub_id and (best.flock_score - current.flock_score) >= 6.0 and roi["worth_migrating"]:
                        reason = (
                            f"{best.name} scored {best.flock_score} vs {current.name} ({current.flock_score}) | "
                            f"Net ROI +${roi['net_gain_usd']}"
                        )
                        await self.migrate_job(job.job_id, best, reason)
            except Exception:
                pass


job_manager = JobManager()