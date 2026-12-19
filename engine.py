import asyncio
import os
import time
from dataclasses import dataclass, asdict
from typing import Dict, List, Optional
import httpx

from providers import fetch_live_gpu_market, fetch_uk_grid_carbon_gco2, fetch_vast_live_offers

DATA_CENTER_HUBS = [
    {
        "id": "is-reykjavik",
        "name": "Reykjavik, Iceland",
        "region": "EU",
        "energy_type": "Geothermal + Hydro",
        "provider": "GreenCompute-IS",
        "lat": 64.15,
        "lon": -21.94,
        "em_zone": "IS",
        "base_grid_clean_pct": 100.0,
        "gpu_price_usd_hr": 1.95,
        "regional_discount": 0.90,
        "spot_risk_pct": 4.0,
        "fallback_weather": {"temperature_2m": 4.0, "relative_humidity_2m": 75.0, "wind_speed_10m": 22.0, "shortwave_radiation": 90.0},
    },
    {
        "id": "se-stockholm",
        "name": "Stockholm, Sweden",
        "region": "EU",
        "energy_type": "Hydro + Wind + Nuclear",
        "provider": "NeoCloud-EU-North",
        "lat": 59.33,
        "lon": 18.07,
        "em_zone": "SE-SE3",
        "base_grid_clean_pct": 96.0,
        "gpu_price_usd_hr": 2.15,
        "regional_discount": 0.96,
        "spot_risk_pct": 6.0,
        "fallback_weather": {"temperature_2m": 7.0, "relative_humidity_2m": 70.0, "wind_speed_10m": 16.0, "shortwave_radiation": 140.0},
    },
    {
        "id": "uk-london",
        "name": "London / North Sea, UK",
        "region": "EU",
        "energy_type": "Offshore Wind (Live Grid API)",
        "provider": "UK-Grid-Compute",
        "lat": 51.51,
        "lon": -0.13,
        "em_zone": "GB",
        "base_grid_clean_pct": 74.0,
        "gpu_price_usd_hr": 2.10,
        "regional_discount": 0.94,
        "spot_risk_pct": 8.0,
        "fallback_weather": {"temperature_2m": 11.0, "relative_humidity_2m": 78.0, "wind_speed_10m": 21.0, "shortwave_radiation": 160.0},
    },
    {
        "id": "ca-montreal",
        "name": "Montreal, Canada",
        "region": "NA",
        "energy_type": "Hydroelectricity",
        "provider": "Cloud-CA-East",
        "lat": 45.50,
        "lon": -73.57,
        "em_zone": "CA-QC",
        "base_grid_clean_pct": 99.0,
        "gpu_price_usd_hr": 2.35,
        "regional_discount": 1.00,
        "spot_risk_pct": 5.0,
        "fallback_weather": {"temperature_2m": 9.0, "relative_humidity_2m": 62.0, "wind_speed_10m": 14.0, "shortwave_radiation": 210.0},
    },
    {
        "id": "us-west-texas",
        "name": "West Texas, USA",
        "region": "NA",
        "energy_type": "Wind + Solar Surplus",
        "provider": "SpotGPU-US-TX",
        "lat": 31.99,
        "lon": -102.08,
        "em_zone": "US-TEX-ERCO",
        "base_grid_clean_pct": 58.0,
        "gpu_price_usd_hr": 1.75,
        "regional_discount": 0.85,
        "spot_risk_pct": 14.0,
        "fallback_weather": {"temperature_2m": 22.0, "relative_humidity_2m": 32.0, "wind_speed_10m": 24.0, "shortwave_radiation": 620.0},
    },
    {
        "id": "es-madrid",
        "name": "Madrid, Spain",
        "region": "EU",
        "energy_type": "Solar + Wind",
        "provider": "NeoCloud-ES",
        "lat": 40.42,
        "lon": -3.70,
        "em_zone": "ES",
        "base_grid_clean_pct": 68.0,
        "gpu_price_usd_hr": 2.05,
        "regional_discount": 0.92,
        "spot_risk_pct": 11.0,
        "fallback_weather": {"temperature_2m": 19.0, "relative_humidity_2m": 45.0, "wind_speed_10m": 12.0, "shortwave_radiation": 520.0},
    },
    {
        "id": "jp-sapporo",
        "name": "Sapporo, Japan",
        "region": "APAC",
        "energy_type": "Cold-Air + Hydro/Wind",
        "provider": "NorthEdge-JP",
        "lat": 43.06,
        "lon": 141.35,
        "em_zone": "JP-HKD",
        "base_grid_clean_pct": 62.0,
        "gpu_price_usd_hr": 2.25,
        "regional_discount": 0.98,
        "spot_risk_pct": 9.0,
        "fallback_weather": {"temperature_2m": 8.0, "relative_humidity_2m": 66.0, "wind_speed_10m": 15.0, "shortwave_radiation": 180.0},
    },
    {
        "id": "us-arizona",
        "name": "Phoenix, Arizona",
        "region": "NA",
        "energy_type": "Legacy Grid (Hot)",
        "provider": "LegacyCloud-US-AZ",
        "lat": 33.45,
        "lon": -112.07,
        "em_zone": "US-SW-AZPS",
        "base_grid_clean_pct": 38.0,
        "gpu_price_usd_hr": 3.49,
        "regional_discount": 1.35,
        "spot_risk_pct": 12.0,
        "fallback_weather": {"temperature_2m": 34.0, "relative_humidity_2m": 18.0, "wind_speed_10m": 9.0, "shortwave_radiation": 750.0},
    },
    {
        "id": "sg-singapore",
        "name": "Singapore",
        "region": "APAC",
        "energy_type": "Natural Gas (Tropical)",
        "provider": "LegacyCloud-APAC",
        "lat": 1.35,
        "lon": 103.82,
        "em_zone": "SG",
        "base_grid_clean_pct": 18.0,
        "gpu_price_usd_hr": 3.30,
        "regional_discount": 1.28,
        "spot_risk_pct": 10.0,
        "fallback_weather": {"temperature_2m": 31.0, "relative_humidity_2m": 82.0, "wind_speed_10m": 8.0, "shortwave_radiation": 480.0},
    },
]

BASELINE_PRICE_HR = 3.50
BASELINE_WATER_L_PER_KWH = 1.80
BASELINE_CO2_KG_PER_KWH = 0.42
GPU_POWER_KW = 0.70

RUNTIME_CONFIG = {
    "electricity_maps_token": os.getenv("ELECTRICITY_MAPS_TOKEN", ""),
    "runpod_api_key": os.getenv("RUNPOD_API_KEY", ""),
    "active_simulation": "none",
}

STRANDED_ENERGY_OVERRIDES: Dict[str, dict] = {}
_TELEMETRY_CACHE: Dict[str, dict] = {}
_TELEMETRY_TS = 0.0
_TELEMETRY_SOURCE = "none"

GPU_CATALOG = [
    {"name": "RTX A4000", "vram_gb": 16, "price_hr": 0.25, "max_gpus": 1, "tier": "Budget"},
    {"name": "RTX 4000 Ada", "vram_gb": 20, "price_hr": 0.28, "max_gpus": 1, "tier": "Budget"},
    {"name": "RTX 3090", "vram_gb": 24, "price_hr": 0.50, "max_gpus": 2, "tier": "Value"},
    {"name": "RTX 4090", "vram_gb": 24, "price_hr": 0.89, "max_gpus": 2, "tier": "Fast 24GB"},
    {"name": "RTX PRO 4500", "vram_gb": 32, "price_hr": 0.72, "max_gpus": 4, "tier": "32GB Value"},
    {"name": "RTX 5090", "vram_gb": 32, "price_hr": 1.39, "max_gpus": 1, "tier": "Blackwell 32GB"},
    {"name": "A40", "vram_gb": 48, "price_hr": 0.59, "max_gpus": 6, "tier": "Best $/VRAM"},
    {"name": "L40S", "vram_gb": 48, "price_hr": 1.09, "max_gpus": 2, "tier": "Fast 48GB"},
    {"name": "A100 PCIe", "vram_gb": 80, "price_hr": 2.09, "max_gpus": 1, "tier": "Ampere 80GB"},
    {"name": "A100 SXM", "vram_gb": 80, "price_hr": 2.19, "max_gpus": 8, "tier": "Multi-GPU 80GB"},
    {"name": "RTX PRO 6000", "vram_gb": 96, "price_hr": 2.69, "max_gpus": 5, "tier": "96GB Sleeper"},
    {"name": "H100 PCIe", "vram_gb": 80, "price_hr": 2.89, "max_gpus": 1, "tier": "Hopper 80GB"},
    {"name": "H100 NVL", "vram_gb": 94, "price_hr": 3.19, "max_gpus": 3, "tier": "Hopper 94GB"},
    {"name": "H100 SXM", "vram_gb": 80, "price_hr": 4.39, "max_gpus": 8, "tier": "Peak FLOPS"},
    {"name": "H200 SXM", "vram_gb": 141, "price_hr": 5.29, "max_gpus": 8, "tier": "141GB HBM3e"},
    {"name": "B200", "vram_gb": 180, "price_hr": 8.99, "max_gpus": 6, "tier": "Blackwell 180GB"},
    {"name": "B300", "vram_gb": 288, "price_hr": 9.29, "max_gpus": 8, "tier": "Blackwell 288GB"},
]

VRAM_REQUIREMENTS_GB = {
    "qlora_4bit": {"7B": 14, "14B": 22, "32B": 34, "70B": 58, "120B": 110},
    "lora_bf16": {"7B": 22, "14B": 38, "32B": 76, "70B": 160, "120B": 260},
    "batch_inference": {"7B": 16, "14B": 32, "32B": 48, "70B": 88, "120B": 160},
    "full_finetune": {"7B": 128, "14B": 256, "32B": 560, "70B": 1200, "120B": 2000},
}


@dataclass
class HubScore:
    hub_id: str
    name: str
    region: str
    energy_type: str
    provider: str
    lat: float
    lon: float
    temp_c: float
    humidity_pct: float
    wind_kmh: float
    solar_wm2: float
    effective_clean_pct: float
    water_liters_per_kwh: float
    gpu_price_usd_hr: float
    spot_risk_pct: float
    flock_score: float
    decision: str
    data_source: str

    def to_dict(self) -> dict:
        return asdict(self)


async def _fetch_met_no_single(client: httpx.AsyncClient, hub: dict) -> Optional[dict]:
    url = f"https://api.met.no/weatherapi/locationforecast/2.0/compact?lat={hub['lat']}&lon={hub['lon']}"
    headers = {"User-Agent": "HelioFlock/3.0 (https://helioflock.onrender.com)"}
    try:
        resp = await client.get(url, headers=headers, timeout=6.0)
        resp.raise_for_status()
        details = resp.json()["properties"]["timeseries"][0]["data"]["instant"]["details"]
        return {
            "temperature_2m": float(details.get("air_temperature", hub["fallback_weather"]["temperature_2m"])),
            "relative_humidity_2m": float(details.get("relative_humidity", hub["fallback_weather"]["relative_humidity_2m"])),
            "wind_speed_10m": round(float(details.get("wind_speed", 3.0)) * 3.6, 1),
            "shortwave_radiation": hub["fallback_weather"]["shortwave_radiation"],
        }
    except Exception:
        return None


async def _fetch_all_weather_batch(client: httpx.AsyncClient) -> tuple[List[dict], str]:
    lats = ",".join(str(h["lat"]) for h in DATA_CENTER_HUBS)
    lons = ",".join(str(h["lon"]) for h in DATA_CENTER_HUBS)
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lats,
        "longitude": lons,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,shortwave_radiation",
    }
    try:
        resp = await client.get(url, params=params, headers={"User-Agent": "HelioFlock/3.0"}, timeout=8.0)
        resp.raise_for_status()
        payload = resp.json()
        if isinstance(payload, list) and len(payload) == len(DATA_CENTER_HUBS):
            return [item.get("current", h["fallback_weather"]) for item, h in zip(payload, DATA_CENTER_HUBS)], "Open-Meteo Live"
    except Exception:
        pass

    met_results = await asyncio.gather(*[_fetch_met_no_single(client, h) for h in DATA_CENTER_HUBS])
    if sum(1 for r in met_results if r is not None) >= 4:
        return [r if r is not None else h["fallback_weather"] for r, h in zip(met_results, DATA_CENTER_HUBS)], "MET Norway Live"

    return [h["fallback_weather"] for h in DATA_CENTER_HUBS], "Climate Baseline"


async def _fetch_grid_clean_pct(client: httpx.AsyncClient, hub: dict) -> tuple[Optional[float], Optional[str]]:
    if hub["id"] == "uk-london":
        gco2 = await fetch_uk_grid_carbon_gco2()
        if gco2 is not None:
            clean_pct = round(max(5.0, min(100.0, 100.0 - (gco2 / 4.5))), 1)
            return clean_pct, "UK National Grid API"

    token = RUNTIME_CONFIG.get("electricity_maps_token", "").strip()
    if not token:
        return None, None
    try:
        url = f"https://api.electricitymap.org/v3/power-breakdown/latest?zone={hub['em_zone']}"
        resp = await client.get(url, headers={"auth-token": token}, timeout=5.0)
        resp.raise_for_status()
        pct = resp.json().get("renewablePercentage")
        return (float(pct), "ElectricityMaps") if pct is not None else (None, None)
    except Exception:
        return None, None


def _apply_simulation(hub: dict, weather: dict, base_price: float) -> tuple[dict, float]:
    w = dict(weather)
    price = base_price
    sim = RUNTIME_CONFIG["active_simulation"]

    if sim == "texas_solar_surge" and hub["id"] == "us-west-texas":
        w["shortwave_radiation"] = 980.0
        w["wind_speed_10m"] = 36.0
        w["temperature_2m"] = 11.0
        price = 0.85
    elif sim == "nordic_price_spike" and hub["id"] in ("is-reykjavik", "se-stockholm"):
        price = 3.60
    elif sim == "global_heatwave":
        if hub["id"] in ("us-west-texas", "es-madrid", "us-arizona"):
            w["temperature_2m"] = 43.0
        if hub["id"] == "ca-montreal":
            w["temperature_2m"] = 3.0
            price = 1.15

    return w, price


def _score_hub(
    hub: dict,
    weather: dict,
    live_clean_pct: Optional[float],
    grid_source: Optional[str],
    live_h100_price: Optional[float],
    vast_region_price: Optional[float],
    weather_source: str,
) -> HubScore:
    partner_override = STRANDED_ENERGY_OVERRIDES.get(hub["id"])
    if partner_override:
        base_price = float(partner_override["discounted_gpu_price_hr"])
        price_src = f"Stranded Energy ({partner_override['partner_name']})"
    elif live_h100_price:
        base_price = round(live_h100_price * hub["regional_discount"], 2)
        price_src = "RunPod Live"
    elif vast_region_price:
        base_price = vast_region_price
        price_src = "Vast.ai Live Spot"
    else:
        base_price = hub["gpu_price_usd_hr"]
        price_src = None

    w, gpu_price = _apply_simulation(hub, weather, base_price)

    temp_c = float(w.get("temperature_2m", 15.0))
    humidity = float(w.get("relative_humidity_2m", 50.0))
    wind_kmh = float(w.get("wind_speed_10m", 10.0))
    solar_wm2 = float(w.get("shortwave_radiation", 0.0))

    if live_clean_pct is not None:
        effective_clean_pct = live_clean_pct
    else:
        solar_boost = min(25.0, (solar_wm2 / 800.0) * 25.0)
        wind_boost = min(18.0, (wind_kmh / 35.0) * 18.0)
        effective_clean_pct = min(100.0, hub["base_grid_clean_pct"] + (solar_boost + wind_boost) * 0.45)

    sources = [weather_source]
    if grid_source:
        sources.append(grid_source)
    if price_src:
        sources.append(price_src)
    source = " + ".join(sources)

    if temp_c <= 12.0:
        water_l_per_kwh = 0.08
    elif temp_c >= 30.0:
        water_l_per_kwh = 2.10
    else:
        water_l_per_kwh = 0.08 + ((temp_c - 12.0) / 18.0) * 1.90

    cost_score = max(0.0, (4.0 - gpu_price) / 3.2) * 45.0
    clean_score = (effective_clean_pct / 100.0) * 30.0
    water_score = max(0.0, (2.2 - water_l_per_kwh) / 2.2) * 25.0
    heat_penalty = 18.0 if temp_c > 33.0 else 0.0
    preemption_penalty = hub["spot_risk_pct"] * 0.25

    total_score = round(max(0.0, min(100.0, cost_score + clean_score + water_score - heat_penalty - preemption_penalty)), 1)

    if total_score >= 74:
        decision = "OPTIMAL FLOCK TARGET"
    elif total_score >= 54:
        decision = "VIABLE"
    else:
        decision = "AVOID (HEAT / COST)"

    return HubScore(
        hub_id=hub["id"],
        name=hub["name"],
        region=hub["region"],
        energy_type=hub["energy_type"],
        provider=hub["provider"],
        lat=hub["lat"],
        lon=hub["lon"],
        temp_c=round(temp_c, 1),
        humidity_pct=round(humidity, 1),
        wind_kmh=round(wind_kmh, 1),
        solar_wm2=round(solar_wm2, 1),
        effective_clean_pct=round(effective_clean_pct, 1),
        water_liters_per_kwh=round(water_l_per_kwh, 2),
        gpu_price_usd_hr=round(gpu_price, 2),
        spot_risk_pct=hub["spot_risk_pct"],
        flock_score=total_score,
        decision=decision,
        data_source=source,
    )


def calculate_net_migration_roi(
    current_hub: HubScore,
    target_hub: HubScore,
    gpus: int,
    remaining_hours: float,
    checkpoint_gb: float = 10.0,
) -> dict:
    hourly_savings = (current_hub.gpu_price_usd_hr - target_hub.gpu_price_usd_hr) * gpus
    gross_savings = hourly_savings * remaining_hours
    downtime_hours = 0.05 + (checkpoint_gb * 0.002)
    migration_overhead_usd = round(downtime_hours * target_hub.gpu_price_usd_hr * gpus, 2)
    net_gain_usd = round(gross_savings - migration_overhead_usd, 2)
    return {
        "worth_migrating": net_gain_usd > 2.0 or (target_hub.flock_score - current_hub.flock_score) >= 12.0,
        "gross_savings_usd": round(gross_savings, 2),
        "migration_overhead_usd": migration_overhead_usd,
        "net_gain_usd": net_gain_usd,
    }


def evaluate_data_gravity_preflight(
    workload_type: str,
    dataset_gb: float,
    checkpoint_gb: float,
    source_cloud: str,
    gpus: int,
    hours: float,
) -> dict:
    egress_rate = 0.09 if source_cloud.lower() in ("aws", "gcp", "azure") else 0.0
    estimated_egress_cost = round(dataset_gb * egress_rate, 2)
    estimated_gross_savings = round(gpus * hours * 1.40, 2)
    net_benefit = round(estimated_gross_savings - estimated_egress_cost, 2)

    low_data_workloads = {"lora_finetune", "batch_inference", "rlhf", "3d_render", "synthetic_data"}
    is_optimal_type = workload_type in low_data_workloads

    if estimated_egress_cost > estimated_gross_savings * 0.4 or dataset_gb > 500:
        verdict = "WARNING: HIGH DATA GRAVITY"
        advice = (
            f"Moving {dataset_gb} GB out of {source_cloud.upper()} costs ~${estimated_egress_cost} in egress fees. "
            "Sync dataset once to Cloudflare R2 ($0 egress) or keep job pinned in-cloud."
        )
        safe = False
    elif not is_optimal_type and dataset_gb > 150:
        verdict = "CAUTION: PIN REGION OR USE R2"
        advice = "Full pre-training on large static datasets should stay pinned near data storage."
        safe = False
    else:
        verdict = "MIGRATE-SAFE (OPTIMAL FIT)"
        advice = f"Ideal compute-heavy workload. Net estimated savings after transfer: +${net_benefit}."
        safe = True

    return {
        "safe_to_migrate": safe,
        "verdict": verdict,
        "advice": advice,
        "estimated_egress_cost_usd": estimated_egress_cost,
        "estimated_gross_savings_usd": estimated_gross_savings,
        "net_benefit_usd": net_benefit,
    }


async def evaluate_all_hubs(region_scope: str = "ALL") -> List[HubScore]:
    global _TELEMETRY_TS, _TELEMETRY_CACHE, _TELEMETRY_SOURCE
    now = time.time()
    is_live = _TELEMETRY_SOURCE in ("Open-Meteo Live", "MET Norway Live")
    ttl = 300 if is_live else 25

    if not _TELEMETRY_CACHE or (now - _TELEMETRY_TS) > ttl:
        async with httpx.AsyncClient() as client:
            weathers, source = await _fetch_all_weather_batch(client)
            grid_tasks = [_fetch_grid_clean_pct(client, h) for h in DATA_CENTER_HUBS]
            grids = await asyncio.gather(*grid_tasks)
        _TELEMETRY_CACHE = {
            h["id"]: {"weather": w, "grid": g[0], "grid_src": g[1]}
            for h, w, g in zip(DATA_CENTER_HUBS, weathers, grids)
        }
        _TELEMETRY_TS = now
        _TELEMETRY_SOURCE = source

    market, vast_offers = await asyncio.gather(
        fetch_live_gpu_market(RUNTIME_CONFIG.get("runpod_api_key", "")),
        fetch_vast_live_offers(),
    )

    live_h100 = next((p for n, p in market.items() if "H100" in n), None)

    vast_by_region: Dict[str, float] = {}
    for o in vast_offers:
        if "H100" in o["gpu_name"]:
            r = o["region"]
            if r not in vast_by_region or o["price_hr"] < vast_by_region[r]:
                vast_by_region[r] = o["price_hr"]

    scope = (region_scope or "ALL").upper()
    filtered_hubs = [h for h in DATA_CENTER_HUBS if scope == "ALL" or h["region"] == scope] or DATA_CENTER_HUBS

    scored = [
        _score_hub(
            h,
            _TELEMETRY_CACHE[h["id"]]["weather"],
            _TELEMETRY_CACHE[h["id"]]["grid"],
            _TELEMETRY_CACHE[h["id"]]["grid_src"],
            live_h100,
            vast_by_region.get(h["region"]),
            _TELEMETRY_SOURCE,
        )
        for h in filtered_hubs
    ]
    return sorted(scored, key=lambda x: x.flock_score, reverse=True)


async def recommend_gpu_setup(
    model_size: str,
    task_type: str,
    dataset_gb: float,
    source_cloud: str,
    hours: float,
    region_scope: str = "ALL",
) -> dict:
    vram_needed = VRAM_REQUIREMENTS_GB.get(task_type, VRAM_REQUIREMENTS_GB["qlora_4bit"]).get(model_size, 34)

    candidates = []
    for gpu in GPU_CATALOG:
        for count in (1, 2, 4, 8):
            if count > gpu["max_gpus"]:
                continue
            total_vram = gpu["vram_gb"] * count
            if total_vram >= vram_needed:
                total_hr = round(gpu["price_hr"] * count, 2)
                total_job_cost = round(total_hr * hours, 2)
                candidates.append({
                    "label": f"{count}x {gpu['name']}",
                    "gpu_count": count,
                    "gpu_name": gpu["name"],
                    "total_vram_gb": total_vram,
                    "price_hr": total_hr,
                    "total_job_cost_usd": total_job_cost,
                    "cost_per_gb_hr": round(total_hr / total_vram, 4),
                    "tier": gpu["tier"],
                })
                break

    candidates.sort(key=lambda c: c["price_hr"])
    top_picks = candidates[:4]

    h100_count = max(1, (vram_needed + 79) // 80)
    naive_hr = round(min(8, h100_count) * 4.39, 2)
    naive_total = round(naive_hr * hours, 2)

    best_pick = top_picks[0] if top_picks else None
    savings_usd = round(max(0.0, naive_total - best_pick["total_job_cost_usd"]), 2) if best_pick else 0.0
    savings_pct = round((savings_usd / naive_total) * 100, 1) if (naive_total > 0 and best_pick) else 0.0

    hubs = await evaluate_all_hubs(region_scope)
    best_hub = hubs[0]

    egress_rate = 0.09 if source_cloud.lower() in ("aws", "gcp", "azure") else 0.0
    egress_cost = round(dataset_gb * egress_rate, 2)
    egress_warning = None
    if egress_cost > max(10.0, savings_usd * 0.4):
        egress_warning = (
            f"Data-Gravity Alert: Pulling {dataset_gb} GB out of {source_cloud.upper()} adds ~${egress_cost} egress fee. "
            "Keep data in HuggingFace/R2 ($0 egress) or stay in-cloud."
        )

    return {
        "model_size": model_size,
        "task_type": task_type,
        "vram_needed_gb": vram_needed,
        "hours": hours,
        "region_scope": region_scope.upper(),
        "top_picks": top_picks,
        "naive_h100_cost_usd": naive_total,
        "estimated_savings_usd": savings_usd,
        "savings_pct": savings_pct,
        "egress_cost_usd": egress_cost,
        "egress_warning": egress_warning,
        "recommended_clean_hub": best_hub.to_dict(),
    }