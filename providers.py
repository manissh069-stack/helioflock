import os
import time
from typing import Dict, List, Optional
import httpx

_RUNPOD_CACHE = {"ts": 0.0, "prices": {}}
_VAST_CACHE = {"ts": 0.0, "offers": []}


async def fetch_uk_grid_carbon_gco2() -> Optional[float]:
    """
    100% free, zero-API-key official UK National Grid Carbon Intensity API.
    Gives real live grid gCO2/kWh for London/UK hub 24/7!
    """
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get("https://api.carbonintensity.org.uk/intensity", timeout=5.0)
            resp.raise_for_status()
            item = resp.json()["data"][0]["intensity"]
            val = item.get("actual") or item.get("forecast")
            return float(val) if val is not None else None
    except Exception:
        return None


async def fetch_vast_live_offers() -> List[dict]:
    """
    Queries Vast.ai public marketplace offers (no API key needed) and caches 5 mins.
    Maps live RTX 4090 / A100 / H100 regional pricing to EU / NA / APAC.
    """
    now = time.time()
    if _VAST_CACHE["offers"] and (now - _VAST_CACHE["ts"]) < 300:
        return _VAST_CACHE["offers"]

    url = "https://console.vast.ai/api/v0/bundles/"
    payload = {
        "q": {
            "rentable": {"eq": True},
            "gpu_name": {"in": ["H100 SXM", "H100 PCIe", "A100 SXM4", "A100 PCIE", "RTX 4090"]},
            "reliability2": {"gte": 0.95},
            "limit": 40,
            "order": [["dph_total", "asc"]],
        }
    }
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.post(url, json=payload, headers={"User-Agent": "HelioFlock/2.0"}, timeout=6.0)
            resp.raise_for_status()
            offers = resp.json().get("offers", [])
            cleaned = []
            for o in offers:
                loc = str(o.get("geolocation", "")).upper()
                region = "NA"
                if any(c in loc for c in ("SE", "NO", "IS", "FI", "DE", "FR", "GB", "UK", "ES", "NL", "PL", "CH", "EU")):
                    region = "EU"
                elif any(c in loc for c in ("JP", "SG", "KR", "TW", "AU", "IN", "CN", "HK")):
                    region = "APAC"
                dph = float(o.get("dph_total", 0))
                if dph > 0:
                    cleaned.append({
                        "provider": "Vast.ai",
                        "gpu_name": o.get("gpu_name", "GPU"),
                        "price_hr": round(dph, 2),
                        "region": region,
                        "location": o.get("geolocation", "Unknown"),
                        "reliability": round(float(o.get("reliability2", 0.97)), 3),
                    })
            if cleaned:
                _VAST_CACHE["ts"] = now
                _VAST_CACHE["offers"] = cleaned
            return cleaned
    except Exception:
        return []


async def fetch_live_gpu_market(runpod_key: str = "") -> Dict[str, float]:
    now = time.time()
    if _RUNPOD_CACHE["prices"] and (now - _RUNPOD_CACHE["ts"]) < 300:
        return _RUNPOD_CACHE["prices"]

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
                _RUNPOD_CACHE["ts"] = now
                _RUNPOD_CACHE["prices"] = parsed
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
            raise RuntimeError(body["errors"][0].get("message", "RunPod API error"))
        pod = body.get("data", {}).get("podFindAndDeployOnDemand")
        if not pod:
            raise RuntimeError("No matching GPU capacity currently available on RunPod")
        return pod


async def terminate_runpod_pod(customer_runpod_key: str, pod_id: str) -> bool:
    """Terminates old RunPod pod immediately after checkpoint sync so customer is never double-billed."""
    if not customer_runpod_key.strip() or not pod_id.strip():
        return False

    mutation = """
    mutation TerminatePod($input: PodTerminateInput!) {
      podTerminate(input: $input)
    }
    """
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"https://api.runpod.io/graphql?api_key={customer_runpod_key.strip()}",
                json={"query": mutation, "variables": {"input": {"podId": pod_id}}},
                timeout=10.0,
            )
            resp.raise_for_status()
            return not bool(resp.json().get("errors"))
    except Exception:
        return False