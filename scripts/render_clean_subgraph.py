#!/usr/bin/env python3
"""Régénère un schéma propre et sans débordement du sous-graphe T-ATLAS (results/part6_subgraph_T_ATLAS.png)."""

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

ROOT = Path(".").resolve()
vertices = [json.loads(l) for l in (ROOT / "data" / "graph" / "vertices.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
edges = [json.loads(l) for l in (ROOT / "data" / "graph" / "edges.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]

tenant_id = "T-ATLAS"
selected_users = sorted([v["id"] for v in vertices if v["tenant_id"] == tenant_id and v["type"] == "user"])[:10]
selected_other = [v["id"] for v in vertices if v["tenant_id"] == tenant_id and v["type"] != "user"]
keep_ids = set(selected_users + selected_other)
v_lookup = {v["id"]: v for v in vertices if v["id"] in keep_ids}

layers = {
    "user": sorted([n for n in keep_ids if v_lookup[n]["type"] == "user"]),
    "role": sorted([n for n in keep_ids if v_lookup[n]["type"] == "role"]),
    "resource": sorted([n for n in keep_ids if v_lookup[n]["type"] == "resource"]),
}
x_coords = {"user": 0.14, "role": 0.50, "resource": 0.86}
pos = {}
for lname, nodes in layers.items():
    n_count = len(nodes)
    for idx, node in enumerate(nodes):
        y = 0.90 - idx * (0.80 / max(1, n_count - 1)) if n_count > 1 else 0.50
        pos[node] = (x_coords[lname], y)

fig, ax = plt.subplots(figsize=(13.5, 7.6))
ax.set_xlim(0.0, 1.0)
ax.set_ylim(0.0, 1.02)
ax.axis("off")

# Arêtes
for e in edges:
    if e["src"] in keep_ids and e["dst"] in keep_ids and e["rel"] in ("HAS_ROLE", "CAN_ACCESS"):
        x1, y1 = pos[e["src"]]
        x2, y2 = pos[e["dst"]]
        is_anom_edge = (e["src"] == "T-ATLAS:U-001")
        ax.annotate(
            "",
            xy=(x2 - 0.085, y2),
            xytext=(x1 + 0.085, y1),
            arrowprops=dict(
                arrowstyle="-|>",
                color="#dc2626" if is_anom_edge else "#94a3b8",
                lw=1.7 if is_anom_edge else 1.1,
                alpha=0.85 if is_anom_edge else 0.55,
                shrinkA=2,
                shrinkB=2,
            ),
            zorder=1,
        )

# Nœuds sous forme de badges arrondis lisibles (aucun débordement)
colors = {"user": "#2563eb", "role": "#d97706", "resource": "#059669"}
box_w = {"user": 0.14, "role": 0.17, "resource": 0.18}
box_h = 0.056

for nid, (x, y) in pos.items():
    vtype = v_lookup[nid]["type"]
    short_label = nid.split(":")[1]
    is_anom = (nid == "T-ATLAS:U-001")
    bg = "#dc2626" if is_anom else colors[vtype]
    w = box_w[vtype]
    patch = FancyBboxPatch(
        (x - w / 2, y - box_h / 2),
        w,
        box_h,
        boxstyle="round,pad=0.008,rounding_size=0.015",
        facecolor=bg,
        edgecolor="#0f172a",
        linewidth=1.5 if is_anom else 1.1,
        zorder=3,
    )
    ax.add_patch(patch)
    label_txt = f"{short_label} (5 rôles!)" if is_anom else short_label
    ax.text(x, y, label_txt, ha="center", va="center", color="white", fontsize=8.8, fontweight="bold", zorder=4)

# En-têtes de colonnes
ax.text(0.14, 0.975, "Utilisateurs (user)", ha="center", va="center", fontsize=10.5, fontweight="bold", color="#1e3a8a")
ax.text(0.50, 0.975, "Rôles (role)", ha="center", va="center", fontsize=10.5, fontweight="bold", color="#92400e")
ax.text(0.86, 0.975, "Ressources (resource)", ha="center", va="center", fontsize=10.5, fontweight="bold", color="#065f46")

# Légende anomalie
ax.text(
    0.50, 0.025,
    "Rouge : anomalie détectée (T-ATLAS:U-001 cumule 5 rôles > seuil 3)  |  Relations affichées : HAS_ROLE et CAN_ACCESS",
    ha="center", va="center", fontsize=9.2, color="#991b1b", fontweight="bold",
    bbox=dict(boxstyle="round,pad=0.35", facecolor="#fef2f2", edgecolor="#fca5a5"),
)

fig.suptitle("Sous-graphe SaaS Multi-Tenant (T-ATLAS) : Utilisateurs → Rôles → Ressources", fontsize=13, fontweight="bold", color="#0f172a", y=0.99)
out_path = ROOT / "results" / "part6_subgraph_T_ATLAS.png"
plt.savefig(out_path, dpi=180, bbox_inches="tight", facecolor="white")
plt.close()
print(f"[OK] Graphe propre régénéré : {out_path}")
