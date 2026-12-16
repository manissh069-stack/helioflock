import json
import os
import secrets
import sqlite3
import time
from typing import List, Optional

SQLITE_PATH = os.getenv("HELIOFLOCK_DB", "helioflock.db")


def _get_pg_url() -> str:
    url = os.getenv("DATABASE_URL", "").strip()
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    return url


def _is_pg() -> bool:
    return bool(_get_pg_url())


def get_conn():
    if _is_pg():
        import psycopg
        from psycopg.rows import dict_row
        return psycopg.connect(_get_pg_url(), row_factory=dict_row)
    conn = sqlite3.connect(SQLITE_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _q(sql: str) -> str:
    return sql.replace("?", "%s") if _is_pg() else sql


def mask_key(raw_key: str) -> str:
    if not raw_key or len(raw_key) < 12:
        return "****"
    return f"{raw_key[:10]}****{raw_key[-4:]}"


def init_db():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS api_keys (
            api_key TEXT PRIMARY KEY,
            customer_name TEXT NOT NULL,
            email TEXT DEFAULT '',
            created_at DOUBLE PRECISION NOT NULL
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            job_id TEXT PRIMARY KEY,
            api_key TEXT NOT NULL,
            name TEXT NOT NULL,
            gpus INTEGER NOT NULL,
            total_steps INTEGER NOT NULL,
            current_step INTEGER DEFAULT 0,
            status TEXT NOT NULL,
            auto_migrate INTEGER DEFAULT 1,
            current_hub_id TEXT,
            current_hub_name TEXT,
            current_hub_score DOUBLE PRECISION DEFAULT 0.0,
            money_saved_usd DOUBLE PRECISION DEFAULT 0.0,
            water_saved_liters DOUBLE PRECISION DEFAULT 0.0,
            co2_avoided_kg DOUBLE PRECISION DEFAULT 0.0,
            logs_json TEXT DEFAULT '[]',
            migrations_json TEXT DEFAULT '[]',
            created_at DOUBLE PRECISION NOT NULL,
            is_sandbox INTEGER DEFAULT 1
        )
    """)

    try:
        if _is_pg():
            cur.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS is_sandbox INTEGER DEFAULT 1")
        else:
            cols = [r["name"] for r in cur.execute("PRAGMA table_info(jobs)").fetchall()]
            if "is_sandbox" not in cols:
                cur.execute("ALTER TABLE jobs ADD COLUMN is_sandbox INTEGER DEFAULT 1")
    except Exception:
        pass

    cur.execute("""
        CREATE TABLE IF NOT EXISTS energy_partners (
            partner_id TEXT PRIMARY KEY,
            partner_name TEXT NOT NULL,
            hub_id TEXT NOT NULL,
            megawatts_available DOUBLE PRECISION NOT NULL,
            power_cost_kwh DOUBLE PRECISION NOT NULL,
            discounted_gpu_price_hr DOUBLE PRECISION NOT NULL,
            created_at DOUBLE PRECISION NOT NULL
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS funnel_events (
            id TEXT PRIMARY KEY,
            event_name TEXT NOT NULL,
            meta TEXT DEFAULT '',
            created_at DOUBLE PRECISION NOT NULL
        )
    """)

    cur.execute(_q("SELECT api_key FROM api_keys WHERE api_key = ?"), ("hf_demo_key_123",))
    if not cur.fetchone():
        cur.execute(
            _q("INSERT INTO api_keys (api_key, customer_name, email, created_at) VALUES (?, ?, ?, ?)"),
            ("hf_demo_key_123", "Founder Demo Workspace", "demo@helioflock.io", time.time()),
        )

    conn.commit()
    conn.close()


def create_customer_key(customer_name: str, email: str = "") -> dict:
    key = "hf_live_" + secrets.token_hex(12)
    now = time.time()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        _q("INSERT INTO api_keys (api_key, customer_name, email, created_at) VALUES (?, ?, ?, ?)"),
        (key, customer_name, email, now),
    )
    conn.commit()
    conn.close()
    return {"api_key": key, "customer_name": customer_name, "email": email}


def verify_api_key(api_key: str) -> Optional[dict]:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(_q("SELECT * FROM api_keys WHERE api_key = ?"), (api_key,))
    row = cur.fetchone()
    conn.close()
    return dict(row) if row else None


def save_job(job_dict: dict, api_key: str = "hf_demo_key_123"):
    conn = get_conn()
    cur = conn.cursor()
    sql = _q("""
        INSERT INTO jobs (
            job_id, api_key, name, gpus, total_steps, current_step, status,
            auto_migrate, current_hub_id, current_hub_name, current_hub_score,
            money_saved_usd, water_saved_liters, co2_avoided_kg,
            logs_json, migrations_json, created_at, is_sandbox
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(job_id) DO UPDATE SET
            current_step = excluded.current_step,
            status = excluded.status,
            current_hub_id = excluded.current_hub_id,
            current_hub_name = excluded.current_hub_name,
            current_hub_score = excluded.current_hub_score,
            money_saved_usd = excluded.money_saved_usd,
            water_saved_liters = excluded.water_saved_liters,
            co2_avoided_kg = excluded.co2_avoided_kg,
            logs_json = excluded.logs_json,
            migrations_json = excluded.migrations_json,
            is_sandbox = excluded.is_sandbox
    """)
    cur.execute(sql, (
        job_dict["job_id"],
        api_key,
        job_dict["name"],
        job_dict["gpus"],
        job_dict["total_steps"],
        job_dict["current_step"],
        job_dict["status"],
        1 if job_dict.get("auto_migrate", True) else 0,
        job_dict.get("current_hub_id", ""),
        job_dict.get("current_hub_name", ""),
        job_dict.get("current_hub_score", 0.0),
        job_dict.get("money_saved_usd", 0.0),
        job_dict.get("water_saved_liters", 0.0),
        job_dict.get("co2_avoided_kg", 0.0),
        json.dumps(job_dict.get("logs", [])[-80:]),
        json.dumps(job_dict.get("migration_history", [])),
        job_dict.get("created_at", time.time()),
        1 if job_dict.get("is_sandbox", True) else 0,
    ))
    conn.commit()
    conn.close()


def load_all_jobs(api_key: Optional[str] = None) -> List[dict]:
    conn = get_conn()
    cur = conn.cursor()
    if api_key:
        cur.execute(_q("SELECT * FROM jobs WHERE api_key = ? ORDER BY created_at DESC LIMIT 40"), (api_key,))
    else:
        cur.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT 40")
    rows = cur.fetchall()
    conn.close()
    result = []
    for r in rows:
        d = dict(r)
        d["auto_migrate"] = bool(d["auto_migrate"])
        d["is_sandbox"] = bool(d.get("is_sandbox", 1))
        d["logs"] = json.loads(d.pop("logs_json") or "[]")
        d["migration_history"] = json.loads(d.pop("migrations_json") or "[]")
        result.append(d)
    return result


def get_billing_ledger(pilots_only: bool = False) -> List[dict]:
    conn = get_conn()
    cur = conn.cursor()
    where_clause = "WHERE j.is_sandbox = 0" if pilots_only else ""
    cur.execute(f"""
        SELECT
            a.customer_name,
            a.api_key,
            COUNT(j.job_id) AS total_jobs,
            COALESCE(SUM(j.money_saved_usd), 0) AS total_saved_usd,
            COALESCE(SUM(j.water_saved_liters), 0) AS total_water_liters,
            COALESCE(SUM(j.co2_avoided_kg), 0) AS total_co2_kg
        FROM api_keys a
        LEFT JOIN jobs j ON a.api_key = j.api_key
        {where_clause}
        GROUP BY a.api_key, a.customer_name
        ORDER BY total_saved_usd DESC
    """)
    rows = cur.fetchall()
    conn.close()
    ledger = []
    for r in rows:
        d = dict(r)
        d["api_key"] = mask_key(d["api_key"])
        d["helioflock_fee_15pct_usd"] = round(float(d["total_saved_usd"]) * 0.15, 2)
        d["total_saved_usd"] = round(float(d["total_saved_usd"]), 2)
        d["total_water_liters"] = round(float(d["total_water_liters"]), 1)
        d["total_co2_kg"] = round(float(d["total_co2_kg"]), 2)
        ledger.append(d)
    return ledger


def save_energy_partner(partner: dict):
    conn = get_conn()
    cur = conn.cursor()
    sql = _q("""
        INSERT INTO energy_partners (
            partner_id, partner_name, hub_id, megawatts_available,
            power_cost_kwh, discounted_gpu_price_hr, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(partner_id) DO UPDATE SET
            megawatts_available = excluded.megawatts_available,
            power_cost_kwh = excluded.power_cost_kwh,
            discounted_gpu_price_hr = excluded.discounted_gpu_price_hr
    """)
    cur.execute(sql, (
        partner["partner_id"],
        partner["partner_name"],
        partner["hub_id"],
        partner["megawatts_available"],
        partner["power_cost_kwh"],
        partner["discounted_gpu_price_hr"],
        partner.get("created_at", time.time()),
    ))
    conn.commit()
    conn.close()


def load_energy_partners() -> List[dict]:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT * FROM energy_partners ORDER BY created_at DESC")
    rows = cur.fetchall()
    conn.close()
    return [dict(r) for r in rows]


def track_event(event_name: str, meta: str = ""):
    try:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            _q("INSERT INTO funnel_events (id, event_name, meta, created_at) VALUES (?, ?, ?, ?)"),
            (secrets.token_hex(8), event_name, meta[:120], time.time()),
        )
        conn.commit()
        conn.close()
    except Exception:
        pass


def get_funnel_summary() -> dict:
    conn = get_conn()
    cur = conn.cursor()
    day_ago = time.time() - 86400

    cur.execute("""
        SELECT event_name, COUNT(*) AS total
        FROM funnel_events
        GROUP BY event_name
        ORDER BY total DESC
    """)
    all_time = {r["event_name"]: int(r["total"]) for r in cur.fetchall()}

    cur.execute(
        _q("SELECT event_name, COUNT(*) AS total FROM funnel_events WHERE created_at >= ? GROUP BY event_name"),
        (day_ago,),
    )
    last_24h = {r["event_name"]: int(r["total"]) for r in cur.fetchall()}

    cur.execute("SELECT COUNT(*) AS cnt FROM api_keys")
    total_keys = int(cur.fetchone()["cnt"])
    conn.close()

    return {
        "total_api_keys_created": max(0, total_keys - 1),
        "last_24h": last_24h,
        "all_time": all_time,
    }