import asyncio
import hmac
import os
import time
import uuid
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from db import _is_pg, create_customer_key, get_billing_ledger, init_db, save_job, verify_api_key
from engine import RUNTIME_CONFIG, evaluate_all_hubs
from providers import deploy_runpod_pod
from runner import JobRecord, job_manager

app = FastAPI(title="HelioFlock OS", version="1.3.0")
init_db()

ADMIN_KEY = os.getenv("ADMIN_KEY", "").strip()


class LaunchJobRequest(BaseModel):
    name: str = Field("vision-model-v1", min_length=1, max_length=60)
    gpus: int = Field(8, ge=1, le=512)
    total_steps: int = Field(24, ge=4, le=200)
    auto_migrate: bool = True
    region_scope: str = "ALL"


class RunPodDeployRequest(BaseModel):
    name: str = Field("helioflock-pod", min_length=1, max_length=50)
    gpu_type_id: str = "NVIDIA GeForce RTX 4090"
    gpu_count: int = Field(1, ge=1, le=8)
    image_name: str = "runpod/pytorch:2.2.0-py3.10-cuda12.1.1-devel-ubuntu22.04"
    docker_args: str = ""
    region_scope: str = "ALL"


class SimulateRequest(BaseModel):
    scenario: str


class SettingsRequest(BaseModel):
    electricity_maps_token: str = ""
    runpod_api_key: str = ""


class CreateKeyRequest(BaseModel):
    customer_name: str = Field(..., min_length=2, max_length=80)
    email: str = ""


class ExternalRegisterRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=60)
    gpus: int = Field(8, ge=1, le=512)
    total_steps: int = Field(20, ge=1, le=5000)
    region_scope: str = "ALL"


class HeartbeatRequest(BaseModel):
    current_step: int
    log: str = ""


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(job_manager.monitor_loop())


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "version": "1.3.0",
        "database": "postgresql" if _is_pg() else "sqlite",
        "r2_configured": bool(os.getenv("R2_BUCKET_NAME")),
    }


@app.get("/")
async def serve_ui():
    return FileResponse("static/index.html")


@app.get("/download/cli.py")
async def download_cli():
    return FileResponse("cli.py", media_type="text/x-python", filename="cli.py")


@app.get("/api/radar")
async def get_radar(region: str = Query("ALL")):
    hubs = await evaluate_all_hubs(region)
    return {
        "region_scope": region.upper(),
        "active_simulation": RUNTIME_CONFIG["active_simulation"],
        "has_electricity_maps": bool(RUNTIME_CONFIG["electricity_maps_token"]),
        "has_runpod_feed": bool(RUNTIME_CONFIG["runpod_api_key"]),
        "database": "PostgreSQL" if _is_pg() else "SQLite",
        "r2_enabled": bool(os.getenv("R2_BUCKET_NAME")),
        "winner": hubs[0].to_dict(),
        "hubs": [h.to_dict() for h in hubs],
    }


@app.get("/api/price-spread")
async def price_spread_proof():
    """Shows real regional compute + water + carbon spread for investors & advisors."""
    hubs = await evaluate_all_hubs("ALL")
    cheapest = min(hubs, key=lambda h: h.gpu_price_usd_hr)
    priciest = max(hubs, key=lambda h: h.gpu_price_usd_hr)
    return {
        "max_regional_spread_pct": round(((priciest.gpu_price_usd_hr - cheapest.gpu_price_usd_hr) / priciest.gpu_price_usd_hr) * 100, 1),
        "cheapest_hub": {"name": cheapest.name, "price_hr": cheapest.gpu_price_usd_hr, "water_l_kwh": cheapest.water_liters_per_kwh},
        "most_expensive_hub": {"name": priciest.name, "price_hr": priciest.gpu_price_usd_hr, "water_l_kwh": priciest.water_liters_per_kwh},
        "source": hubs[0].data_source,
    }


@app.get("/api/jobs")
async def list_jobs(api_key: str = Query("")):
    all_jobs = sorted(job_manager.jobs.values(), key=lambda j: j.created_at, reverse=True)
    key = api_key.strip()
    if key:
        if not verify_api_key(key):
            raise HTTPException(status_code=401, detail="Invalid Workspace API Key")
        visible = [j for j in all_jobs if j.api_key == key]
    else:
        # Public feed only exposes sandbox/demo jobs; private customer keys stay isolated
        visible = [j for j in all_jobs if j.api_key == "hf_demo_key_123"]

    totals = {
        "total_money_saved": round(sum(j.money_saved_usd for j in all_jobs), 2),
        "total_water_saved": round(sum(j.water_saved_liters for j in all_jobs), 1),
        "total_co2_avoided": round(sum(j.co2_avoided_kg for j in all_jobs), 2),
        "total_migrations": sum(len(j.migration_history) for j in all_jobs),
    }
    return {"workspace_isolated": bool(key), "totals": totals, "jobs": [j.to_public_dict() for j in visible[:15]]}


@app.get("/api/jobs/{job_id}/certificate")
async def export_certificate(job_id: str):
    job = job_manager.jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    cert = {
        "certificate_type": "HelioFlock Verified Compute & Environmental Impact Receipt",
        "job_id": job.job_id,
        "job_name": job.name,
        "region_scope": job.region_scope,
        "status": job.status,
        "gpus": job.gpus,
        "steps_completed": f"{job.current_step}/{job.total_steps}",
        "final_hub": job.current_hub_name,
        "verified_savings": {
            "money_saved_usd": job.money_saved_usd,
            "freshwater_saved_liters": job.water_saved_liters,
            "co2_avoided_kg": job.co2_avoided_kg,
        },
        "migrations": job.migration_history,
        "issued_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    return JSONResponse(
        content=cert,
        headers={"Content-Disposition": f'attachment; filename="helioflock-receipt-{job_id}.json"'},
    )


@app.post("/api/jobs")
async def create_job(req: LaunchJobRequest):
    try:
        job = await job_manager.launch_job(
            name=req.name,
            gpus=req.gpus,
            total_steps=req.total_steps,
            auto_migrate=req.auto_migrate,
            region_scope=req.region_scope,
        )
        return {"job": job.to_public_dict()}
    except RuntimeError as e:
        raise HTTPException(status_code=429, detail=str(e))


@app.post("/api/cloud/deploy-runpod")
async def launch_real_runpod(
    req: RunPodDeployRequest,
    x_api_key: str = Header(...),
    x_runpod_key: str = Header(...),
):
    customer = verify_api_key(x_api_key)
    if not customer:
        raise HTTPException(status_code=401, detail="Invalid HelioFlock API Key")

    hubs = await evaluate_all_hubs(req.region_scope)
    best = hubs[0]

    try:
        pod = await deploy_runpod_pod(
            customer_runpod_key=x_runpod_key,
            pod_name=req.name,
            gpu_type_id=req.gpu_type_id,
            gpu_count=req.gpu_count,
            image_name=req.image_name,
            docker_args=req.docker_args,
            env_vars={"HELIOFLOCK_TARGET_HUB": best.hub_id, "HELIOFLOCK_CLEAN_PCT": best.effective_clean_pct},
        )
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"RunPod deployment failed: {e}")

    job_id = str(uuid.uuid4())[:8]
    job = JobRecord(
        job_id=job_id,
        name=f"{req.name} (RunPod:{pod['id']})",
        gpus=req.gpu_count,
        total_steps=100,
        status="RUNNING",
        region_scope=req.region_scope.upper(),
        current_hub_id=best.hub_id,
        current_hub_name=f"{best.name} [RunPod Live]",
        current_hub_score=best.flock_score,
        logs=[f"[{time.strftime('%H:%M:%S')}] Real RunPod Pod {pod['id']} deployed (${pod.get('costPerHr')}/hr) by {customer['customer_name']}"],
        api_key=x_api_key,
    )
    job._active_hub_obj = best
    job_manager.jobs[job_id] = job
    save_job(job.to_dict(), x_api_key)
    return {"pod": pod, "target_hub": best.to_dict(), "job": job.to_public_dict()}


@app.post("/api/jobs/{job_id}/migrate")
async def force_migrate(job_id: str):
    job = job_manager.jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    hubs = await evaluate_all_hubs(job.region_scope)
    if len(hubs) < 2:
        raise HTTPException(status_code=400, detail="Only 1 hub in selected region")
    target = hubs[0] if hubs[0].hub_id != job.current_hub_id else hubs[1]
    await job_manager.migrate_job(job_id, target, "Manual flock migration triggered by operator")
    return {"job": job.to_public_dict()}


@app.post("/api/simulate")
async def set_simulation(req: SimulateRequest):
    allowed = {"none", "texas_solar_surge", "nordic_price_spike", "global_heatwave"}
    if req.scenario not in allowed:
        raise HTTPException(status_code=400, detail="Invalid simulation scenario")
    RUNTIME_CONFIG["active_simulation"] = req.scenario
    hubs = await evaluate_all_hubs("ALL")
    return {"active_simulation": req.scenario, "winner": hubs[0].to_dict()}


@app.post("/api/settings")
async def update_settings(req: SettingsRequest, x_admin_key: str = Header("")):
    if not ADMIN_KEY or not hmac.compare_digest(x_admin_key.strip(), ADMIN_KEY):
        raise HTTPException(status_code=403, detail="Unauthorized")
    if req.electricity_maps_token.strip():
        RUNTIME_CONFIG["electricity_maps_token"] = req.electricity_maps_token.strip()
    if req.runpod_api_key.strip():
        RUNTIME_CONFIG["runpod_api_key"] = req.runpod_api_key.strip()
    return {"ok": True}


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

    hubs = await evaluate_all_hubs(req.region_scope)
    best = hubs[0]
    job_id = str(uuid.uuid4())[:8]

    job = JobRecord(
        job_id=job_id,
        name=req.name,
        gpus=req.gpus,
        total_steps=req.total_steps,
        status="RUNNING",
        region_scope=req.region_scope.upper(),
        current_hub_id=best.hub_id,
        current_hub_name=best.name,
        current_hub_score=best.flock_score,
        logs=[f"[{time.strftime('%H:%M:%S')}] External CLI registered by {customer['customer_name']} [{req.region_scope}] -> {best.name}"],
        api_key=x_api_key,
    )
    job._active_hub_obj = best
    job_manager.jobs[job_id] = job
    save_job(job.to_dict(), x_api_key)
    return {"job": job.to_public_dict(), "target_hub": best.to_dict()}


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

    hubs = await evaluate_all_hubs(job.region_scope)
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
