import json
import os
import secrets
import sqlite3
import time
from typing import List, Optional

DB_PATH = os.getenv("HELIOFLOCK_DB", "helioflock.db")


def get_conn():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS api_keys (
            api_key TEXT PRIMARY KEY,
            customer_name TEXT NOT NULL,
            email TEXT DEFAULT '',
            created_at REAL NOT NULL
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
            current_hub_score REAL DEFAULT 0.0,
            money_saved_usd REAL DEFAULT 0.0,
            water_saved_liters REAL DEFAULT 0.0,
            co2_avoided_kg REAL DEFAULT 0.0,
            logs_json TEXT DEFAULT '[]',
            migrations_json TEXT DEFAULT '[]',
            created_at REAL NOT NULL
        )
    """)

    # Seed one default key for your own testing & demoing
    cur.execute("SELECT api_key FROM api_keys WHERE api_key = 'hf_demo_key_123'")
    if not cur.fetchone():
        cur.execute(
            "INSERT INTO api_keys (api_key, customer_name, email, created_at) VALUES (?, ?, ?, ?)",
            ("hf_demo_key_123", "Founder Demo Workspace", "founder@helioflock.local", time.time()),
        )

    conn.commit()
    conn.close()


def create_customer_key(customer_name: str, email: str = "") -> dict:
    key = "hf_live_" + secrets.token_hex(12)
    now = time.time()
    conn = get_conn()
    conn.execute(
        "INSERT INTO api_keys (api_key, customer_name, email, created_at) VALUES (?, ?, ?, ?)",
        (key, customer_name, email, now),
    )
    conn.commit()
    conn.close()
    return {"api_key": key, "customer_name": customer_name, "email": email}


def verify_api_key(api_key: str) -> Optional[dict]:
    conn = get_conn()
    row = conn.execute("SELECT * FROM api_keys WHERE api_key = ?", (api_key,)).fetchone()
    conn.close()
    return dict(row) if row else None


def save_job(job_dict: dict, api_key: str = "hf_demo_key_123"):
    conn = get_conn()
    conn.execute("""
        INSERT OR REPLACE INTO jobs (
            job_id, api_key, name, gpus, total_steps, current_step, status,
            auto_migrate, current_hub_id, current_hub_name, current_hub_score,
            money_saved_usd, water_saved_liters, co2_avoided_kg,
            logs_json, migrations_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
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
    ))
    conn.commit()
    conn.close()


def load_all_jobs(api_key: Optional[str] = None) -> List[dict]:
    conn = get_conn()
    if api_key:
        rows = conn.execute("SELECT * FROM jobs WHERE api_key = ? ORDER BY created_at DESC", (api_key,)).fetchall()
    else:
        rows = conn.execute("SELECT * FROM jobs ORDER BY created_at DESC").fetchall()
    conn.close()
    result = []
    for r in rows:
        d = dict(r)
        d["auto_migrate"] = bool(d["auto_migrate"])
        d["logs"] = json.loads(d.pop("logs_json") or "[]")
        d["migration_history"] = json.loads(d.pop("migrations_json") or "[]")
        result.append(d)
    return result


def get_billing_ledger() -> List[dict]:
    conn = get_conn()
    rows = conn.execute("""
        SELECT
            a.customer_name,
            a.api_key,
            COUNT(j.job_id) AS total_jobs,
            COALESCE(SUM(j.money_saved_usd), 0) AS total_saved_usd,
            COALESCE(SUM(j.water_saved_liters), 0) AS total_water_liters,
            COALESCE(SUM(j.co2_avoided_kg), 0) AS total_co2_kg
        FROM api_keys a
        LEFT JOIN jobs j ON a.api_key = j.api_key
        GROUP BY a.api_key
        ORDER BY total_saved_usd DESC
    """).fetchall()
    conn.close()
    ledger = []
    for r in rows:
        d = dict(r)
        raw_key = d["api_key"]
        d["api_key"] = f"{raw_key[:10]}****{raw_key[-4:]}" if len(raw_key) > 14 else "****"
        d["helioflock_fee_15pct_usd"] = round(d["total_saved_usd"] * 0.15, 2)
        d["total_saved_usd"] = round(d["total_saved_usd"], 2)
        d["total_water_liters"] = round(d["total_water_liters"], 1)
        d["total_co2_kg"] = round(d["total_co2_kg"], 2)
        ledger.append(d)
    return ledger