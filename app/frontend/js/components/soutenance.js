/** Parcours guidé "Mode Soutenance" (Parties 1 à 6 + Plateforme). */
export const SOUTENANCE_STEPS = [
  {
    tab: "supervision",
    title: "Étape 1/6 — Cluster Spark, Kafka & Couches Médaillon",
    desc: "Docker Compose orchestre Kafka 3.7 (3 partitions), Spark 3.5.1 (1 Master + 2 Workers) et MinIO (bucket lake : Bronze, Silver, Gold Delta).",
  },
  {
    tab: "exploitation",
    title: "Étape 2/6 — Batch 50k (RDD vs Spark SQL Catalyst)",
    desc: "50 000 commandes historiques traitées : Fès en tête (1,48 M MAD). Catalyst + BroadcastHashJoin accélèrent le calcul jusqu'à x8,09 face aux UDF Python.",
  },
  {
    tab: "scenarios",
    title: "Étape 3/6 — Structured Streaming & Watermark 10 min",
    desc: "Ingestion Kafka (20 évts/s) en micro-batches, rejet de ORD-LATE-15MIN (< watermark) et déduplication Silver (1 172 uniques sur 1 200).",
  },
  {
    tab: "restaurants",
    title: "Étape 4/6 — Production & Simulation d'Afflux Live",
    desc: "Fenêtres Tumbling 10 min (Gold Delta Lake v1), Sliding 10/5 min et Session 5 min. Possibilité d'injecter un afflux de commandes en direct.",
  },
  {
    tab: "network",
    title: "Étape 5/6 — Graphe RBAC : GraphFrames vs GraphX Scala",
    desc: "93 sommets (3 tenants) et 234 arêtes : 200 motifs extraits et 0 divergence de degré entre GraphFrames (39,2 s) et GraphX Scala (19,3 s, ~2x plus rapide).",
  },
  {
    tab: "remediation",
    title: "Étape 6/6 — Isolation Multi-Tenant & Remédiation Opérateur",
    desc: "4 anomalies détectées dont la fuite critique T-ATLAS:U-007 -> T-MEDINA:RES-BILLING. L'opérateur garde la décision finale et chaque action est journalisée.",
  },
];
