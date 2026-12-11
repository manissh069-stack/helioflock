import asyncio
import time
import uuid
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from db import create_customer_key, get_billing_ledger, init_db, save_job, verify_api_key
from engine import RUNTIME_CONFIG, evaluate_all_hubs
from runner import JobRecord, job_manager

app = FastAPI(title="HelioFlock OS", version="1.1.0")
init_db()


class LaunchJobRequest(BaseModel):
    name: str = Field("vision-model-v1", min_length=1, max_length=60)
    gpus: int = Field(8, ge=1, le=512)
    total_steps: int = Field(24, ge=4, le=200)
    auto_migrate: bool = True


class SimulateRequest(BaseModel):
    scenario: str


class SettingsRequest(BaseModel):
    electricity_maps_token: str = ""


class CreateKeyRequest(BaseModel):
    customer_name: str = Field(..., min_length=2, max_length=80)
    email: str = ""


class ExternalRegisterRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=60)
    gpus: int = Field(8, ge=1, le=512)
    total_steps: int = Field(20, ge=1, le=5000)


class HeartbeatRequest(BaseModel):
    current_step: int
    log: str = ""


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(job_manager.monitor_loop())


@app.get("/")
async def serve_ui():
    return FileResponse("static/index.html")


@app.get("/download/cli.py")
async def download_cli():
    return FileResponse("cli.py", media_type="text/x-python", filename="cli.py")


@app.get("/api/radar")
async def get_radar():
    hubs = await evaluate_all_hubs()
    return {
        "active_simulation": RUNTIME_CONFIG["active_simulation"],
        "has_electricity_maps": bool(RUNTIME_CONFIG["electricity_maps_token"]),
        "winner": hubs[0].to_dict(),
        "hubs": [h.to_dict() for h in hubs],
    }


@app.get("/api/jobs")
async def list_jobs():
    jobs = sorted(job_manager.jobs.values(), key=lambda j: j.created_at, reverse=True)
    totals = {
        "total_money_saved": round(sum(j.money_saved_usd for j in jobs), 2),
        "total_water_saved": round(sum(j.water_saved_liters for j in jobs), 1),
        "total_co2_avoided": round(sum(j.co2_avoided_kg for j in jobs), 2),
        "total_migrations": sum(len(j.migration_history) for j in jobs),
    }
    return {"totals": totals, "jobs": [j.to_dict() for j in jobs[:15]]}


@app.post("/api/jobs")
async def create_job(req: LaunchJobRequest):
    job = await job_manager.launch_job(
        name=req.name,
        gpus=req.gpus,
        total_steps=req.total_steps,
        auto_migrate=req.auto_migrate,
    )
    return {"job": job.to_dict()}


@app.post("/api/jobs/{job_id}/migrate")
async def force_migrate(job_id: str):
    job = job_manager.jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    hubs = await evaluate_all_hubs()
    target = hubs[0] if hubs[0].hub_id != job.current_hub_id else hubs[1]
    await job_manager.migrate_job(job_id, target, "Manual flock migration triggered by operator")
    return {"job": job.to_dict()}


@app.post("/api/simulate")
async def set_simulation(req: SimulateRequest):
    allowed = {"none", "texas_solar_surge", "nordic_price_spike", "global_heatwave"}
    if req.scenario not in allowed:
        raise HTTPException(status_code=400, detail="Invalid simulation scenario")
    RUNTIME_CONFIG["active_simulation"] = req.scenario
    hubs = await evaluate_all_hubs()
    return {"active_simulation": req.scenario, "winner": hubs[0].to_dict()}


@app.post("/api/settings")
async def update_settings(req: SettingsRequest):
    RUNTIME_CONFIG["electricity_maps_token"] = req.electricity_maps_token.strip()
    return {"ok": True, "has_electricity_maps": bool(RUNTIME_CONFIG["electricity_maps_token"])}


@app.post("/api/keys")
async def create_key(req: CreateKeyRequest):
    return create_customer_key(req.customer_name.strip(), req.email.strip())


@app.get("/api/ledger")
async def billing_ledger():
    return {"customers": get_billing_ledger()}


@app.post("/api/external/register")
async def register_external_job(req: ExternalRegisterRequest, x_api_key: str = Header(...)):
    customer = verify_api_key(x_api_key)
    if not customer:
        raise HTTPException(status_code=401, detail="Invalid API Key")

    hubs = await evaluate_all_hubs()
    best = hubs[0]
    job_id = str(uuid.uuid4())[:8]

    job = JobRecord(
        job_id=job_id,
        name=req.name,
        gpus=req.gpus,
        total_steps=req.total_steps,
        status="RUNNING",
        current_hub_id=best.hub_id,
        current_hub_name=best.name,
        current_hub_score=best.flock_score,
        logs=[f"[{time.strftime('%H:%M:%S')}] External CLI registered by {customer['customer_name']} -> {best.name}"],
        api_key=x_api_key,
    )
    job._active_hub_obj = best
    job_manager.jobs[job_id] = job
    save_job(job.to_dict(), x_api_key)
    return {"job": job.to_dict(), "target_hub": best.to_dict()}


@app.post("/api/external/{job_id}/heartbeat")
async def external_heartbeat(job_id: str, req: HeartbeatRequest, x_api_key: str = Header(...)):
    if not verify_api_key(x_api_key):
        raise HTTPException(status_code=401, detail="Invalid API Key")
    job = job_manager.jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    delta = max(0, req.current_step - job.current_step)
    job.current_step = req.current_step
    if delta > 0:
        job_manager._accumulate_savings(job, delta * 0.5)
    if req.log:
        job_manager._append_log(job, req.log)

    hubs = await evaluate_all_hubs()
    best = hubs[0]
    migrate_to = best.to_dict() if (best.hub_id != job.current_hub_id and (best.flock_score - job.current_hub_score) >= 6.0) else None
    save_job(job.to_dict(), x_api_key)
    return {"ok": True, "migrate_to": migrate_to}


@app.post("/api/external/{job_id}/complete")
async def external_complete(job_id: str, x_api_key: str = Header(...)):
    if not verify_api_key(x_api_key):
        raise HTTPException(status_code=401, detail="Invalid API Key")
    job = job_manager.jobs.get(job_id)
    if job:
        remaining = max(0, job.total_steps - job.current_step)
        if remaining > 0:
            job.current_step = job.total_steps
            job_manager._accumulate_savings(job, remaining * 0.5)
        job.status = "COMPLETED"
        job_manager._append_log(job, f"External job completed ({job.total_steps}/{job.total_steps} steps).")
        save_job(job.to_dict(), x_api_key)
    return {"ok": True}
