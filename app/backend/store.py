"""Chargement et agrégation des données Batch, Streaming, Delta Lake et Graphe RBAC."""

import json
import random
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path

from app.backend.config import (
    DATA_DIR,
    LAKE_DIR,
    LIVE_ORDERS_FILE,
    RBAC_THRESHOLDS,
    RESULTS_DIR,
    ROOT_DIR,
    STATE_FILE,
)
from app.backend.kafka_bridge import check_tcp, publish_to_kafka

LOCK = threading.Lock()


def load_json(path: Path, default=None):
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def load_jsonl(path: Path) -> list:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class PlatformStore:
    """Agrégateur en mémoire des données Médaillon + état opérationnel mutable."""

    def __init__(self):
        self.restaurants_raw = load_jsonl(DATA_DIR / "restaurants.json")
        self.part2 = load_json(RESULTS_DIR / "part2_rdd_results.json", {})
        self.part3 = load_json(RESULTS_DIR / "part3_sql_results.json", {})
        self.part4 = load_json(RESULTS_DIR / "part4_streaming_results.json", {})
        self.part5 = load_json(RESULTS_DIR / "part5_pipeline_results.json", {})
        self.part5_gold = load_json(RESULTS_DIR / "part5_delta_gold_verified.json", {})
        self.part6 = load_json(RESULTS_DIR / "part6_graphframes_results.json", {})
        self.vertices = load_jsonl(DATA_DIR / "graph" / "vertices.jsonl")
        self.edges = load_jsonl(DATA_DIR / "graph" / "edges.jsonl")

        self.restaurants, self.timeline = self._index_batch_orders()
        self._load_or_init_state()

    def _index_batch_orders(self):
        """Calcule les statistiques par restaurant et la chronologie horaire sur les 50 000 commandes."""
        counts = {}
        delivered = {}
        cancelled = {}
        ca_by_rest = {}
        hour_buckets = {}

        orders_path = DATA_DIR / "orders_history.jsonl"
        if orders_path.exists():
            with orders_path.open("r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    o = json.loads(line)
                    rid = o.get("restaurant_id")
                    st = o.get("status")
                    amt = float(o.get("amount_mad", 0.0))
                    hr = o.get("event_time", "")[:13]  # YYYY-MM-DDTHH
                    city = o.get("city", "Inconnue")

                    counts[rid] = counts.get(rid, 0) + 1
                    if st == "DELIVERED":
                        delivered[rid] = delivered.get(rid, 0) + 1
                        ca_by_rest[rid] = ca_by_rest.get(rid, 0.0) + amt
                    elif st == "CANCELLED":
                        cancelled[rid] = cancelled.get(rid, 0) + 1

                    if hr:
                        b = hour_buckets.setdefault(
                            hr,
                            {"slot": hr, "label": hr[11:13] + ":00", "total": 0, "delivered": 0, "cancelled": 0, "ca_mad": 0.0, "by_city": {}},
                        )
                        b["total"] += 1
                        if st == "DELIVERED":
                            b["delivered"] += 1
                            b["ca_mad"] = round(b["ca_mad"] + amt, 2)
                        elif st == "CANCELLED":
                            b["cancelled"] += 1
                        cb = b["by_city"].setdefault(city, {"total": 0, "delivered": 0, "ca_mad": 0.0})
                        cb["total"] += 1
                        if st == "DELIVERED":
                            cb["delivered"] += 1
                            cb["ca_mad"] = round(cb["ca_mad"] + amt, 2)

        enriched = []
        for r in self.restaurants_raw:
            rid = r["restaurant_id"]
            tot = counts.get(rid, 0)
            deliv = delivered.get(rid, 0)
            canc = cancelled.get(rid, 0)
            ca = round(ca_by_rest.get(rid, 0.0), 2)
            # Seuil de charge réaliste (similaire au score de tension)
            level = "HIGH" if deliv >= 140 else ("MEDIUM" if deliv >= 115 else "NORMAL")
            enriched.append({
                **r,
                "total_orders_batch": tot,
                "delivered_orders_batch": deliv,
                "cancelled_orders_batch": canc,
                "ca_total_mad": ca,
                "avg_ticket_mad": round(ca / deliv, 2) if deliv else 0.0,
                "activity_level": level,
            })

        timeline = sorted(hour_buckets.values(), key=lambda x: x["slot"])[:24]
        return enriched, timeline

    def _load_or_init_state(self):
        if STATE_FILE.exists():
            self.state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            return

        alerts = []
        for idx, a in enumerate(self.part6.get("anomalies", []), start=1):
            sev = "CRITICAL" if a["anomaly_type"] == "CROSS_TENANT_VIOLATION" else "WARNING"
            rec = (
                "Révoquer l'accès inter-tenant et isoler le jeton IAM"
                if sev == "CRITICAL"
                else (
                    "Réduire les rôles assignés à <= 3 (moindre privilège)"
                    if a["anomaly_type"] == "EXCESSIVE_ROLES_USER"
                    else "Restreindre l'accès des rôles non essentiels sur la ressource sensible"
                )
            )
            alerts.append({
                "alert_id": f"ALT-{idx:03d}",
                "tenant_id": a["tenant_id"],
                "entity_id": a["entity_id"],
                "anomaly_type": a["anomaly_type"],
                "metric_value": a["metric_value"],
                "reason": a["reason"],
                "severity": sev,
                "recommended_action": rec,
                "status": "OPEN",
                "resolved_by": None,
                "resolved_at": None,
                "resolution_note": None,
            })

        self.state = {
            "alerts": alerts,
            "live_city_deltas": {},
            "live_orders_injected": 0,
            "live_revenue_added_mad": 0.0,
            "recent_live_orders": [],
            "logs": [
                {
                    "id": "LOG-001",
                    "timestamp": "2026-12-16T17:34:35Z",
                    "kind": "PIPELINE_DELTA",
                    "actor": "Spark Structured Streaming",
                    "tenant": "ALL",
                    "summary": "Commit Delta Lake Gold v1 : 12 fenêtres KPI city/10min validées.",
                },
                {
                    "id": "LOG-002",
                    "timestamp": "2026-12-16T17:40:12Z",
                    "kind": "GRAPH_AUDIT",
                    "actor": "GraphFrames + GraphX",
                    "tenant": "T-ATLAS",
                    "summary": "Détection de 4 anomalies RBAC dont la fuite T-ATLAS:U-007 -> T-MEDINA:RES-BILLING.",
                },
            ],
        }
        self._save_state()

    def _save_state(self):
        STATE_FILE.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")

    def get_overview(self, city_filter: str = "ALL", mode: str = "CONSOLIDATED") -> dict:
        gold_rows = self.part5_gold.get("gold_rows", [])
        cities_data = []
        for c in self.part2.get("ca_panier_by_city", []):
            cname = c["city"]
            delta = self.state["live_city_deltas"].get(cname, {"orders": 0, "delivered": 0, "ca_mad": 0.0, "cancelled": 0})
            g_orders = sum(int(g["nb_commandes"]) for g in gold_rows if g["city"] == cname)
            g_deliv = sum(int(g["nb_livrees"]) for g in gold_rows if g["city"] == cname)
            g_ca = round(sum(float(g["ca_mad"]) for g in gold_rows if g["city"] == cname), 2)
            cities_data.append({
                "city": cname,
                "batch_orders": c["nb_commandes"],
                "batch_ca_mad": round(c["ca_total_mad"], 2),
                "panier_moyen_mad": c["panier_moyen_mad"],
                "gold_10m_orders": g_orders + delta["orders"],
                "gold_10m_delivered": g_deliv + delta["delivered"],
                "gold_10m_ca_mad": round(g_ca + delta["ca_mad"], 2),
                "live_delta_orders": delta["orders"],
                "live_delta_ca_mad": round(delta["ca_mad"], 2),
                "restaurants_count": sum(1 for r in self.restaurants if r["city"] == cname),
            })

        if city_filter != "ALL":
            cities_data = [c for c in cities_data if c["city"] == city_filter]

        open_alerts = [a for a in self.state["alerts"] if a["status"] == "OPEN"]
        priorities = sorted(
            [r for r in self.restaurants if city_filter == "ALL" or r["city"] == city_filter],
            key=lambda x: (-x["delivered_orders_batch"], -x["ca_total_mad"]),
        )[:6]

        gold_ca_total = round(sum(float(g["ca_mad"]) for g in gold_rows) + self.state["live_revenue_added_mad"], 2)
        batch_ca_total = round(sum(c["ca_total_mad"] for c in self.part2.get("ca_panier_by_city", [])), 2)

        return {
            "mode": mode,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "revision": "delta-v1 · silver-parquet-r20261216",
            "kpis": {
                "restaurants_total": len(self.restaurants),
                "batch_total_events": self.part2.get("total_events", 50000),
                "batch_delivered": self.part2.get("delivered_count", 25006),
                "batch_ca_mad": batch_ca_total,
                "silver_streaming_unique": self.part5.get("silver_count", 1172) + self.state["live_orders_injected"],
                "gold_windows_count": self.part5_gold.get("gold_row_count", 12),
                "gold_live_ca_mad": gold_ca_total,
                "open_alerts_count": len(open_alerts),
                "critical_alerts_count": sum(1 for a in open_alerts if a["severity"] == "CRITICAL"),
                "live_orders_injected": self.state["live_orders_injected"],
            },
            "cities": cities_data,
            "priorities": priorities,
            "timeline": self.timeline,
            "gold_rows": gold_rows,
            "open_alerts": open_alerts,
            "recent_live_orders": self.state["recent_live_orders"][:12],
            "benchmarks": {
                "rdd_time_sec": self.part2.get("execution_time_seconds", 19.097),
                "sql_df_time_sec": self.part3.get("ca_city_dataframe_time_sec", 6.433),
                "udf_time_sec": self.part3.get("udf_time_sec", 3.604),
                "native_when_time_sec": self.part3.get("native_when_time_sec", 0.642),
                "speedup_native_vs_udf": self.part3.get("speedup_native_vs_udf", 5.62),
                "graphframes_time_sec": self.part6.get("execution_time_sec", 39.241),
                "graphx_time_sec": 19.281,
            },
        }

    def get_restaurants(self, city: str = "ALL", category: str = "ALL", q: str = "") -> dict:
        items = self.restaurants
        if city != "ALL":
            items = [r for r in items if r["city"] == city]
        if category != "ALL":
            items = [r for r in items if r["category"] == category]
        if q:
            ql = q.lower()
            items = [
                r for r in items
                if ql in r["name"].lower() or ql in r["restaurant_id"].lower() or ql in r["city"].lower()
            ]
        items = sorted(items, key=lambda x: (-x["delivered_orders_batch"], x["restaurant_id"]))
        return {
            "count": len(items),
            "cities": sorted({r["city"] for r in self.restaurants}),
            "categories": sorted({r["category"] for r in self.restaurants}),
            "items": items,
        }

    def get_graph(self, tenant: str = "ALL") -> dict:
        vertices = self.vertices if tenant == "ALL" else [v for v in self.vertices if v["tenant_id"] == tenant]
        v_ids = {v["id"] for v in vertices}
        edges = [e for e in self.edges if tenant == "ALL" or e["src"] in v_ids or e["dst"] in v_ids]
        extra_ids = ({e["dst"] for e in edges} | {e["src"] for e in edges}) - v_ids
        if extra_ids:
            vertices = vertices + [v for v in self.vertices if v["id"] in extra_ids]

        in_deg, out_deg = {}, {}
        for e in self.edges:
            out_deg[e["src"]] = out_deg.get(e["src"], 0) + 1
            in_deg[e["dst"]] = in_deg.get(e["dst"], 0) + 1

        enriched_v = [
            {
                **v,
                "inDegree": in_deg.get(v["id"], 0),
                "outDegree": out_deg.get(v["id"], 0),
                "degree": in_deg.get(v["id"], 0) + out_deg.get(v["id"], 0),
                "is_cross_tenant_target": v["id"] in extra_ids,
            }
            for v in vertices
        ]

        return {
            "tenant": tenant,
            "vertices": enriched_v,
            "edges": edges,
            "thresholds": RBAC_THRESHOLDS,
            "cross_tenant_violations": self.part6.get("cross_tenant_violations", []),
            "total_motifs": self.part6.get("total_motifs_user_role_resource", 200),
            "top_degrees": self.part6.get("top_degrees", []),
            "graphframes_time_sec": self.part6.get("execution_time_sec", 39.241),
            "graphx_time_sec": 19.281,
            "graphx_degree_divergence": 0,
        }

    def apply_alert_decision(self, alert_id: str, action: str, actor: str, note: str = "") -> dict:
        with LOCK:
            target = next((a for a in self.state["alerts"] if a["alert_id"] == alert_id), None)
            if not target:
                raise KeyError(f"Alerte introuvable : {alert_id}")
            now = datetime.now(timezone.utc).isoformat()
            status_map = {"BLOCK": "MITIGATED", "REVOKE": "MITIGATED", "IGNORE": "DISMISSED", "REOPEN": "OPEN"}
            new_status = status_map.get(action.upper(), "MITIGATED")
            target["status"] = new_status
            target["resolved_by"] = actor
            target["resolved_at"] = now if new_status != "OPEN" else None
            target["resolution_note"] = note or f"Action {action} appliquée par {actor}"

            self.state["logs"].insert(0, {
                "id": f"LOG-{len(self.state['logs']) + 1:03d}",
                "timestamp": now,
                "kind": "SECURITY_DECISION",
                "actor": actor,
                "tenant": target["tenant_id"],
                "summary": f"[{alert_id}] {target['entity_id']} -> {new_status} ({target['resolution_note']})",
            })
            self._save_state()
            return target

    def simulate_orders(self, city: str, count: int, status: str, restaurant_id: str, actor: str) -> dict:
        count = max(1, min(int(count), 500))
        pool = [r for r in self.restaurants if r["city"] == city] if city != "ALL" else self.restaurants
        if restaurant_id and restaurant_id != "AUTO":
            exact = [r for r in self.restaurants if r["restaurant_id"] == restaurant_id]
            if exact:
                pool = exact
        if not pool:
            pool = self.restaurants

        now = datetime.now(timezone.utc).isoformat()
        events = []
        added_mad = 0.0
        for _ in range(count):
            rest = random.choice(pool)
            st = status if status != "MIXED" else random.choices(
                ["DELIVERED", "PREPARING", "PICKED_UP", "CANCELLED"],
                weights=[0.52, 0.20, 0.18, 0.10],
            )[0]
            amt = round(random.uniform(75.0, 460.0), 2)
            ev = {
                "order_id": f"ORD-LIVE-{uuid.uuid4().hex[:8].upper()}",
                "restaurant_id": rest["restaurant_id"],
                "customer_id": f"CUST-{random.randint(1000, 9999)}",
                "city": rest["city"],
                "status": st,
                "amount_mad": amt,
                "items_count": random.randint(1, 5),
                "distance_km": round(random.uniform(0.8, 9.5), 2),
                "courier_id": f"COUR-{random.randint(1, 80):03d}",
                "event_time": now,
            }
            events.append(ev)
            if st == "DELIVERED":
                added_mad += amt

        kafka_ok = publish_to_kafka(events)
        LIVE_ORDERS_FILE.parent.mkdir(parents=True, exist_ok=True)
        with LIVE_ORDERS_FILE.open("a", encoding="utf-8") as f:
            for ev in events:
                f.write(json.dumps(ev, ensure_ascii=False) + "\n")

        with LOCK:
            for ev in events:
                d = self.state["live_city_deltas"].setdefault(
                    ev["city"], {"orders": 0, "delivered": 0, "ca_mad": 0.0, "cancelled": 0}
                )
                d["orders"] += 1
                if ev["status"] == "DELIVERED":
                    d["delivered"] += 1
                    d["ca_mad"] = round(d["ca_mad"] + ev["amount_mad"], 2)
                elif ev["status"] == "CANCELLED":
                    d["cancelled"] += 1
            self.state["live_orders_injected"] += count
            self.state["live_revenue_added_mad"] = round(self.state["live_revenue_added_mad"] + added_mad, 2)
            self.state["recent_live_orders"] = (events[:10] + self.state["recent_live_orders"])[:25]
            self.state["logs"].insert(0, {
                "id": f"LOG-{len(self.state['logs']) + 1:03d}",
                "timestamp": now,
                "kind": "SURGE_SIMULATION" if count > 1 else "ORDER_CREATED",
                "actor": actor,
                "tenant": city,
                "summary": f"+{count} commande(s) sur {city} ({added_mad:.2f} MAD livrés) — {'Kafka + Bronze' if kafka_ok else 'Bronze Data Lake'}",
            })
            self._save_state()

        return {
            "injected": count,
            "delivered_ca_added_mad": round(added_mad, 2),
            "kafka_published": kafka_ok,
            "bronze_file": str(LIVE_ORDERS_FILE.relative_to(ROOT_DIR)),
            "sample": events[:5],
        }

    def get_pipeline_health(self) -> dict:
        bronze_files = [p for p in (LAKE_DIR / "bronze").rglob("*") if p.is_file()] if (LAKE_DIR / "bronze").exists() else []
        silver_files = list((LAKE_DIR / "silver").rglob("*.parquet")) if (LAKE_DIR / "silver").exists() else []
        gold_files = list((LAKE_DIR / "gold").rglob("*.parquet")) if (LAKE_DIR / "gold").exists() else []
        graph_files = list((LAKE_DIR / "gold" / "graph_analysis").rglob("*.parquet")) if (LAKE_DIR / "gold" / "graph_analysis").exists() else []

        return {
            "services": [
                {"name": "Apache Kafka (KRaft :9092)", "up": check_tcp("127.0.0.1", 9092), "detail": "Topic orders (3 partitions)"},
                {"name": "Spark Master UI (:8080)", "up": check_tcp("127.0.0.1", 8080), "detail": "Standalone Cluster (2 Workers)"},
                {"name": "MinIO S3 Storage (:9000 / :9001)", "up": check_tcp("127.0.0.1", 9000), "detail": "Bucket lake (Bronze/Silver/Gold)"},
                {"name": "OrderMesh SaaS Backend (:8050)", "up": True, "detail": "API REST & UI modulaire"},
            ],
            "layers": [
                {"layer": "Bronze (Raw JSON / JSONL)", "path": "lake/bronze/", "files_count": len(bronze_files), "status": "READY"},
                {"layer": "Silver (Parquet Partitionné)", "path": "lake/silver/", "files_count": len(silver_files), "status": "READY"},
                {"layer": "Gold Delta Lake (KPI 10 min)", "path": "lake/gold/kpi_city_10min/", "files_count": len(gold_files), "status": "ACID_OK"},
                {"layer": "Gold Graph Analysis (Parquet)", "path": "lake/gold/graph_analysis/", "files_count": len(graph_files), "status": "READY"},
            ],
            "delta_history": self.part5_gold.get("describe_history", []),
            "checkpoint_offsets": self.part5.get("checkpoint_offsets_silver", {}),
            "scenarios": {
                "late_event_watermark": self.part4.get("late_event_15min_behavior", ""),
                "dedup_silver_count": self.part5.get("silver_count", 1172),
                "udf_vs_native_speedup": self.part3.get("speedup_native_vs_udf", 5.62),
                "graphx_vs_graphframes": {"graphx_s": 19.281, "graphframes_s": self.part6.get("execution_time_sec", 39.241), "diff": 0},
            },
        }
