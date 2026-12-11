import asyncio
import os
from dataclasses import dataclass, asdict
from typing import Dict, List, Optional
import httpx

DATA_CENTER_HUBS = [
    {
        "id": "is-reykjavik",
        "name": "Reykjavik, Iceland",
        "energy_type": "Geothermal + Hydro",
        "provider": "GreenCompute-IS",
        "lat": 64.15,
        "lon": -21.94,
        "em_zone": "IS",
        "base_grid_clean_pct": 100.0,
        "gpu_price_usd_hr": 1.95,
    },
    {
        "id": "se-stockholm",
        "name": "Stockholm, Sweden",
        "energy_type": "Hydro + Wind + Nuclear",
        "provider": "NeoCloud-EU-North",
        "lat": 59.33,
        "lon": 18.07,
        "em_zone": "SE-SE3",
        "base_grid_clean_pct": 96.0,
        "gpu_price_usd_hr": 2.15,
    },
    {
        "id": "ca-montreal",
        "name": "Montreal, Canada",
        "energy_type": "Hydroelectricity",
        "provider": "Cloud-CA-East",
        "lat": 45.50,
        "lon": -73.57,
        "em_zone": "CA-QC",
        "base_grid_clean_pct": 99.0,
        "gpu_price_usd_hr": 2.35,
    },
    {
        "id": "us-west-texas",
        "name": "West Texas, USA",
        "energy_type": "Wind + Solar Surplus",
        "provider": "SpotGPU-US-TX",
        "lat": 31.99,
        "lon": -102.08,
        "em_zone": "US-TEX-ERCO",
        "base_grid_clean_pct": 58.0,
        "gpu_price_usd_hr": 1.75,
    },
    {
        "id": "es-madrid",
        "name": "Madrid, Spain",
        "energy_type": "Solar + Wind",
        "provider": "NeoCloud-ES",
        "lat": 40.42,
        "lon": -3.70,
        "em_zone": "ES",
        "base_grid_clean_pct": 68.0,
        "gpu_price_usd_hr": 2.05,
    },
    {
        "id": "jp-sapporo",
        "name": "Sapporo, Japan",
        "energy_type": "Cold-Air + Hydro/Wind",
        "provider": "NorthEdge-JP",
        "lat": 43.06,
        "lon": 141.35,
        "em_zone": "JP-HKD",
        "base_grid_clean_pct": 62.0,
        "gpu_price_usd_hr": 2.25,
    },
    {
        "id": "us-arizona",
        "name": "Phoenix, Arizona",
        "energy_type": "Legacy Grid (Hot)",
        "provider": "LegacyCloud-US-AZ",
        "lat": 33.45,
        "lon": -112.07,
        "em_zone": "US-SW-AZPS",
        "base_grid_clean_pct": 38.0,
        "gpu_price_usd_hr": 3.49,
    },
    {
        "id": "sg-singapore",
        "name": "Singapore",
        "energy_type": "Natural Gas (Tropical)",
        "provider": "LegacyCloud-APAC",
        "lat": 1.35,
        "lon": 103.82,
        "em_zone": "SG",
        "base_grid_clean_pct": 18.0,
        "gpu_price_usd_hr": 3.30,
    },
]

BASELINE_PRICE_HR = 3.50
BASELINE_WATER_L_PER_KWH = 1.80
BASELINE_CO2_KG_PER_KWH = 0.42
GPU_POWER_KW = 0.70

# Runtime configuration & live event simulations (for testing migration triggers)
RUNTIME_CONFIG = {
    "electricity_maps_token": os.getenv("ELECTRICITY_MAPS_TOKEN", ""),
    "active_simulation": "none",  # none | texas_solar_surge | nordic_price_spike | global_heatwave
}


@dataclass
class HubScore:
    hub_id: str
    name: str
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
    flock_score: float
    decision: str
    data_source: str

    def to_dict(self) -> dict:
        return asdict(self)


async def fetch_live_weather(client: httpx.AsyncClient, lat: float, lon: float) -> dict:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,shortwave_radiation",
    }
    try:
        resp = await client.get(url, params=params, timeout=6.0)
        resp.raise_for_status()
        return resp.json().get("current", {})
    except Exception:
        return {
            "temperature_2m": 15.0,
            "relative_humidity_2m": 50.0,
            "wind_speed_10m": 12.0,
            "shortwave_radiation": 200.0,
        }


async def fetch_grid_clean_pct(client: httpx.AsyncClient, zone: str, fallback: float) -> Optional[float]:
    token = RUNTIME_CONFIG.get("electricity_maps_token", "").strip()
    if not token:
        return None
    try:
        url = f"https://api.electricitymap.org/v3/power-breakdown/latest?zone={zone}"
        resp = await client.get(url, headers={"auth-token": token}, timeout=5.0)
        resp.raise_for_status()
        data = resp.json()
        pct = data.get("renewablePercentage")
        return float(pct) if pct is not None else None
    except Exception:
        return None


def apply_simulation(hub: dict, weather: dict) -> tuple[dict, float]:
    """Lets you test live migration reactions to sudden weather/price/grid events."""
    w = dict(weather)
    price = hub["gpu_price_usd_hr"]
    sim = RUNTIME_CONFIG["active_simulation"]

    if sim == "texas_solar_surge" and hub["id"] == "us-west-texas":
        w["shortwave_radiation"] = 980.0
        w["wind_speed_10m"] = 36.0
        w["temperature_2m"] = 11.0
        price = 0.85  # Surplus power drops spot GPU price massively!
    elif sim == "nordic_price_spike" and hub["id"] in ("is-reykjavik", "se-stockholm"):
        price = 3.60  # Sudden GPU scarcity spikes Nordic prices
    elif sim == "global_heatwave":
        if hub["id"] in ("us-west-texas", "es-madrid", "us-arizona"):
            w["temperature_2m"] = 43.0
        if hub["id"] == "ca-montreal":
            w["temperature_2m"] = 3.0
            price = 1.15

    return w, price


def score_hub(hub: dict, weather: dict, live_clean_pct: Optional[float]) -> HubScore:
    w, gpu_price = apply_simulation(hub, weather)

    temp_c = float(w.get("temperature_2m", 15.0))
    humidity = float(w.get("relative_humidity_2m", 50.0))
    wind_kmh = float(w.get("wind_speed_10m", 10.0))
    solar_wm2 = float(w.get("shortwave_radiation", 0.0))

    if live_clean_pct is not None:
        effective_clean_pct = live_clean_pct
        source = "Open-Meteo + ElectricityMaps"
    else:
        solar_boost = min(25.0, (solar_wm2 / 800.0) * 25.0)
        wind_boost = min(18.0, (wind_kmh / 35.0) * 18.0)
        effective_clean_pct = min(100.0, hub["base_grid_clean_pct"] + (solar_boost + wind_boost) * 0.45)
        source = "Open-Meteo Live"

    # Cold-air free cooling -> drastically lower water evaporation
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

    total_score = round(max(0.0, min(100.0, cost_score + clean_score + water_score - heat_penalty)), 1)

    if total_score >= 74:
        decision = "OPTIMAL FLOCK TARGET"
    elif total_score >= 54:
        decision = "VIABLE"
    else:
        decision = "AVOID (HEAT / COST)"

    return HubScore(
        hub_id=hub["id"],
        name=hub["name"],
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
        flock_score=total_score,
        decision=decision,
        data_source=source,
    )


async def evaluate_all_hubs() -> List[HubScore]:
    async with httpx.AsyncClient() as client:
        weather_tasks = [fetch_live_weather(client, h["lat"], h["lon"]) for h in DATA_CENTER_HUBS]
        grid_tasks = [fetch_grid_clean_pct(client, h["em_zone"], h["base_grid_clean_pct"]) for h in DATA_CENTER_HUBS]
        weathers, grids = await asyncio.gather(
            asyncio.gather(*weather_tasks),
            asyncio.gather(*grid_tasks),
        )
    scored = [score_hub(h, w, g) for h, w, g in zip(DATA_CENTER_HUBS, weathers, grids)]
    return sorted(scored, key=lambda x: x.flock_score, reverse=True)