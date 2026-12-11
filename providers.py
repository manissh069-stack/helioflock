import os
import time
from typing import Dict, Optional
import httpx

# 5-minute in-memory cache for live GPU prices
_PRICE_CACHE = {"ts": 0.0, "prices": {}}


async def fetch_live_gpu_market(runpod_key: str = "") -> Dict[str, float]:
    """
    Fetches live GPU pricing from RunPod GraphQL if an API key is configured
    (caches for 5 mins). Falls back cleanly to regional market benchmarks if unavailable.
    """
    now = time.time()
    if _PRICE_CACHE["prices"] and (now - _PRICE_CACHE["ts"]) < 300:
        return _PRICE_CACHE["prices"]

    key = (runpod_key or os.getenv("RUNPOD_API_KEY", "")).strip()
    if not key:
        return {}

    query = """
    query GpuTypes {
      gpuTypes {
        id
        displayName
        securePrice
        communityPrice
      }
    }
    """
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"https://api.runpod.io/graphql?api_key={key}",
                json={"query": query},
                timeout=6.0,
            )
            resp.raise_for_status()
            gpu_types = resp.json().get("data", {}).get("gpuTypes", [])
            parsed = {}
            for g in gpu_types:
                name = g.get("displayName", "")
                price = g.get("communityPrice") or g.get("securePrice")
                if price and float(price) > 0:
                    parsed[name] = round(float(price), 2)
            if parsed:
                _PRICE_CACHE["ts"] = now
                _PRICE_CACHE["prices"] = parsed
            return parsed
    except Exception:
        return {}


async def deploy_runpod_pod(
    customer_runpod_key: str,
    pod_name: str,
    gpu_type_id: str = "NVIDIA H100 80GB HBM3",
    gpu_count: int = 1,
    image_name: str = "runpod/pytorch:2.2.0-py3.10-cuda12.1.1-devel-ubuntu22.04",
    docker_args: str = "",
    env_vars: Optional[dict] = None,
) -> dict:
    """
    Launches a real GPU pod on RunPod using the customer's ephemeral API key.
    The key is NEVER stored on disk or in HelioFlock's database.
    """
    if not customer_runpod_key.strip():
        raise ValueError("Missing customer RunPod API key")

    mutation = """
    mutation DeployPod($input: PodFindAndDeployOnDemandInput!) {
      podFindAndDeployOnDemand(input: $input) {
        id
        name
        desiredStatus
        costPerHr
        machine {
          gpuDisplayName
        }
      }
    }
    """
    env_list = [{"key": k, "value": str(v)} for k, v in (env_vars or {}).items()]
    variables = {
        "input": {
            "cloudType": "ALL",
            "gpuCount": gpu_count,
            "volumeInGb": 20,
            "containerDiskInGb": 20,
            "gpuTypeId": gpu_type_id,
            "name": pod_name[:50],
            "imageName": image_name,
            "dockerArgs": docker_args,
            "env": env_list,
        }
    }

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"https://api.runpod.io/graphql?api_key={customer_runpod_key.strip()}",
            json={"query": mutation, "variables": variables},
            timeout=15.0,
        )
        resp.raise_for_status()
        body = resp.json()
        if body.get("errors"):
            msg = body["errors"][0].get("message", "RunPod API error")
            raise RuntimeError(msg)
        pod = body.get("data", {}).get("podFindAndDeployOnDemand")
        if not pod:
            raise RuntimeError("No matching GPU capacity currently available on RunPod")
        return pod