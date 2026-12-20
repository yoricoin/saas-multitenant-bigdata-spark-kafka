#!/usr/bin/env python3
"""
Génère le code source LaTeX académique complet `RAPPORT_FINAL_SaaS_MultiTenant.tex`
à partir des résultats mesurés (`results/*.json`) et des captures réelles (`captures_jalon1/`,
`captures_jalon2/`, `captures_platform/`, `results/part6_subgraph_T_ATLAS.png`),
prêt à compiler avec Tectonic / XeLaTeX.

Binôme : AKAJJAJ TAHA & SOULEIMANI Mohamed Rayan (5ème année EMSI 2026-2027)
"""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def fmt_fr(val: float, decimals: int = 2) -> str:
    s = f"{val:,.{decimals}f}"
    return s.replace(",", "~").replace(".", ",")


def tex_escape(text: str) -> str:
    return (
        str(text)
        .replace("\\", r"\textbackslash{}")
        .replace("_", r"\_")
        .replace("%", r"\%")
        .replace("&", r"\&")
        .replace("#", r"\#")
        .replace("$", r"\$")
    )


TEMPLATE = r"""\documentclass[11pt,a4paper]{article}

\usepackage[french]{babel}
\usepackage[top=2.1cm, bottom=2.1cm, left=1.9cm, right=1.9cm]{geometry}
\usepackage{graphicx}
\usepackage{xcolor}
\usepackage{tikz}
\usetikzlibrary{arrows.meta,positioning,shapes.geometric,fit}
\usepackage{booktabs}
\usepackage{array}
\usepackage{tabularx}
\usepackage{float}
\usepackage{fancyhdr}
\usepackage{listings}
\usepackage[most]{tcolorbox}
\usepackage{hyperref}

% Palette EMSI & Académique
\definecolor{emsigreen}{HTML}{00843D}
\definecolor{emsired}{HTML}{9B1B30}
\definecolor{navy}{HTML}{1E3A5F}
\definecolor{slate}{HTML}{334155}
\definecolor{softbg}{HTML}{F8FAFC}
\definecolor{emerald}{HTML}{059669}

\hypersetup{
  colorlinks=true,
  linkcolor=navy,
  urlcolor=blue,
  pdftitle={Rapport Big Data — SaaS Multi-Tenant},
  pdfauthor={AKAJJAJ TAHA, SOULEIMANI Mohamed Rayan}
}

\lstset{
  basicstyle=\ttfamily\footnotesize,
  backgroundcolor=\color{softbg},
  frame=single,
  rulecolor=\color{gray!40},
  breaklines=true,
  columns=fullflexible
}

\pagestyle{fancy}
\fancyhf{}
\renewcommand{\headrulewidth}{0pt}
\fancyfoot[R]{\small\color{slate}\thepage}

\newcommand{\partbanner}[1]{%
  \newpage
  \stepcounter{section}
  \setcounter{subsection}{0}
  \vspace*{0.5cm}
  \begin{center}
    {\Large\bfseries\color{navy} #1}\\[4pt]
    \rule{0.75\textwidth}{1.2pt}
  \end{center}
  \addcontentsline{toc}{section}{#1}
  \vspace{0.4cm}
}

\begin{document}

% =====================================================================
% PAGE DE GARDE STYLE EMSI
% =====================================================================
\begin{titlepage}
\begin{tikzpicture}[remember picture,overlay]
  \fill[emsigreen] ([xshift=1.0cm,yshift=-1.2cm]current page.north west)
    rectangle ([xshift=1.65cm,yshift=1.2cm]current page.south west);
  \fill[emsired] ([xshift=1.0cm,yshift=1.2cm]current page.south west)
    rectangle ([xshift=1.65cm,yshift=2.2cm]current page.south west);
\end{tikzpicture}

\hspace{1.1cm}
\begin{minipage}{0.9\textwidth}
  \begin{tabular*}{\textwidth}{@{\extracolsep{\fill}} l r}
    \includegraphics[height=1.55cm]{assets/logo_emsi.png} &
    \includegraphics[height=1.35cm]{assets/logo_honoris.png} \\
  \end{tabular*}

  \vspace{3.0cm}
  \begin{center}
    {\Huge\bfseries\color{slate!90!black} Rapport de Projet Big Data}\\[0.5cm]
    {\Large\bfseries\color{slate} 5\textsuperscript{ème} année}\\[1.3cm]
    \rule{0.92\textwidth}{1pt}\\[0.45cm]
    {\large Plateforme Big Data pour un SaaS Multi-Tenant : analyse des activités en temps réel avec Apache Spark, Kafka, Delta Lake, GraphX et GraphFrames}\\[0.45cm]
    \rule{0.92\textwidth}{1pt}
  \end{center}

  \vspace{2.6cm}
  \begin{center}
    \begin{tabular}{|p{4.0cm}|p{9.3cm}|}
      \hline
      \textbf{Matière} & Écosystème Big Data 2 \\
      \hline
      \textbf{Filière} & 5\textsuperscript{ème} année EMSI — Ingénierie Informatique \& Réseaux \\
      \hline
      \textbf{Réalisé par} & \textbf{AKAJJAJ TAHA} \newline \textbf{SOULEIMANI Mohamed Rayan} \\
      \hline
      \textbf{Année universitaire} & 2026--2027 \\
      \hline
    \end{tabular}
  \end{center}

  \vfill
\end{minipage}
\end{titlepage}

% =====================================================================
% LISTE DES FIGURES & TABLE DES MATIERES
% =====================================================================
\setcounter{page}{2}
\listoffigures
\newpage
\tableofcontents
\newpage

% =====================================================================
% INTRODUCTION GENERALE
% =====================================================================
\section*{Introduction générale}
\addcontentsline{toc}{section}{Introduction générale}

Dans une plateforme \textbf{SaaS Multi-Tenant} de commande et livraison de repas, plusieurs entreprises clientes (appelées \emph{tenants} : \texttt{T-ATLAS}, \texttt{T-MEDINA}, \texttt{T-OCEAN}) partagent une même infrastructure logicielle tout en exigeant une isolation stricte de leurs données et de leurs accès utilisateurs. À grande échelle, une base relationnelle classique ne suffit plus pour absorber l'historique massif des commandes et les événements qui arrivent en continu depuis des centaines de restaurants.

Ce rapport présente l'ensemble de la chaîne Big Data conçue et mise en œuvre de bout en bout. Il couvre le déploiement du cluster distribué sous Docker, l'analyse batch historique avec \textbf{SparkCore (RDD)} et \textbf{Spark SQL (DataFrames / Catalyst)} sur \textbf{50\,000 commandes} et \textbf{200 restaurants} répartis dans six villes marocaines (Casablanca, Rabat, Marrakech, Fès, Tanger, Agadir), puis l'ingestion en continu via \textbf{Apache Kafka (KRaft)} et \textbf{Spark Structured Streaming}.

Le pipeline de production applique une architecture \textbf{Médaillon (Bronze $\rightarrow$ Silver Parquet $\rightarrow$ Gold Delta Lake)} stockée dans \textbf{MinIO (S3)}, garantissant l'\emph{exactly-once} grâce aux checkpoints Spark et aux transactions ACID de Delta Lake. L'analyse de sécurité multi-tenant repose ensuite sur \textbf{GraphFrames} et \textbf{GraphX (Scala)}. Enfin, la plateforme web modulaire \textbf{OrderMesh SaaS} permet de visualiser les indicateurs en direct, simuler des afflux et bloquer les accès inter-tenants.

\begin{tcolorbox}[colback=softbg,colframe=navy,title=Chiffres clés validés sur le cluster]
\begin{itemize}
  \item \textbf{Données Batch :} 50\,000 commandes historiques (25\,006 livrées = 6\,954\,100,42 MAD de CA) et 200 restaurants.
  \item \textbf{Pipeline Streaming \& Delta Lake :} 1\,200 événements Kafka traités (84,17 rows/s), 1\,172 lignes uniques Silver, 12 fenêtres KPI Gold versionnées (\texttt{DESCRIBE HISTORY} v0 \& v1) et 81 objets synchronisés sur MinIO.
  \item \textbf{Graphe Multi-Tenant :} 93 sommets, 234 arêtes, 200 motifs, 4 anomalies isolées avec \textbf{0 divergence} entre GraphFrames (39,241~s) et GraphX Scala (19,281~s).
\end{itemize}
\end{tcolorbox}

% =====================================================================
% PARTIE 1
% =====================================================================
\partbanner{Partie 1 : Contexte, architecture et positionnement}

\subsection{Contexte SaaS Multi-Tenant et objectifs}
La plateforme supervise l'activité commerciale et logistique de \textbf{200 restaurants} au Maroc ainsi que les habilitations RBAC de trois tenants indépendants (\texttt{T-ATLAS}, \texttt{T-MEDINA}, \texttt{T-OCEAN}). L'objectif technique consiste à traiter efficacement le volume historique batch, calculer des indicateurs temps réel toutes les 10 minutes avec tolérance aux pannes et retards, puis vérifier l'isolation inter-tenant par graphes distribués.

\subsection{Données et schémas du projet}
\begin{table}[H]
\centering
\small
\begin{tabularx}{\textwidth}{lllp{5.2cm}}
\toprule
\textbf{Source / Table} & \textbf{Format} & \textbf{Volume} & \textbf{Rôle dans l'architecture} \\
\midrule
\texttt{data/orders\_history.jsonl} & JSON Lines & 50\,000 évts & Historique batch (Parties 2 \& 3), $\sim$5\% retards, $\sim$2\% doublons \\
\texttt{data/restaurants.json} & JSON Lines & 200 lignes & Référentiel statique (6 villes, 8 catégories, GPS) \\
Topic Kafka \texttt{orders} & JSON (3 part.) & 20 évts/s & Flux temps réel injecté par \texttt{producer.py} \\
\texttt{data/graph/*.jsonl} & JSONL $\rightarrow$ Parquet & 93 v, 234 e & Graphe RBAC multi-tenant (Partie 6) \\
\bottomrule
\end{tabularx}
\end{table}

\subsection{Architecture globale et déploiement Docker Compose}
L'infrastructure distribuée est orchestrée via \texttt{docker-compose.yml} sur le réseau \texttt{bigdata-net} : Kafka 3.7.1 en mode \textbf{KRaft} (sans ZooKeeper), MinIO S3 (bucket \texttt{lake}), Spark 3.5.1 Standalone (1 Master + 2 Workers, 4 cœurs / 4 Go RAM) et JupyterLab.

\begin{figure}[H]
\centering
\resizebox{\textwidth}{!}{%
\begin{tikzpicture}[node distance=0.8cm, >=Stealth,
  box/.style={draw=navy, rounded corners=4pt, fill=softbg, minimum width=2.5cm, minimum height=1.35cm, align=center, font=\footnotesize}]
  \node[box, draw=blue!70!black, fill=blue!5] (prod) {\textbf{producer.py}\\50k JSONL\\20 évts/s Kafka};
  \node[box, draw=orange!80!black, fill=orange!5, right=0.8cm of prod, yshift=0.85cm] (kafka) {\textbf{Kafka KRaft}\\Topic \texttt{orders}\\3 partitions};
  \node[box, draw=slate, right=0.8cm of prod, yshift=-0.85cm] (bronze) {\textbf{Bronze}\\orders\_history\\orders\_raw/};
  \node[box, draw=emerald, fill=emerald!8, right=3.8cm of prod, minimum width=3.1cm, minimum height=2.4cm] (spark) {\textbf{Apache Spark 3.5.1}\\1 Master + 2 Workers\\RDD / SQL / Streaming\\GraphFrames \& GraphX};
  \node[box, draw=violet, fill=violet!6, right=0.8cm of spark] (minio) {\textbf{MinIO S3 (lake)}\\Silver Parquet\\Gold Delta Lake\\Gold Graph};
  \node[box, draw=black, fill=slate!90, text=white, right=0.8cm of minio] (web) {\textbf{OrderMesh SaaS}\\Cockpit Web\\(:8055)};
  \draw[->, thick] (prod) -- (kafka);
  \draw[->, thick] (prod) -- (bronze);
  \draw[->, thick] (kafka) -- (spark);
  \draw[->, thick] (bronze) -- (spark);
  \draw[->, thick] (spark) -- (minio);
  \draw[->, thick] (minio) -- (web);
\end{tikzpicture}%
}
\caption{Architecture globale de la plateforme Big Data SaaS Multi-Tenant}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/01_Partie1_Spark_Master_UI_2_Workers.png}
  \caption{Spark Master UI : 2 Workers actifs (4 cœurs, 4 Go RAM)}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/02_Partie1_MinIO_Bucket_Lake.png}
  \caption{Console MinIO : initialisation du bucket \texttt{lake} et fichiers Bronze}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.86\textwidth]{captures_jalon1/03_Partie1_SparkSession_Output.png}
  \caption{Vérification \texttt{SparkSession} et configuration du topic Kafka \texttt{orders}}
\end{figure}

\subsection{Rôle des composants Spark et limites de MapReduce corrigées}
\begin{itemize}
  \item \textbf{Driver :} héberge la \texttt{SparkSession}, construit le DAG (\emph{DAGScheduler}) et orchestre les tâches (\emph{TaskScheduler}).
  \item \textbf{SparkContext (\texttt{sc}) :} maintient la connexion au Cluster Manager, crée les RDD et gère les variables \texttt{broadcast}.
  \item \textbf{Cluster Manager (Spark Master :7077) :} alloue les ressources CPU/RAM aux applications et contrôle les Workers par \emph{heartbeat}.
  \item \textbf{Executors (Workers 1 \& 2) :} exécutent les \emph{Tasks} en parallèle, gèrent le cache mémoire et écrivent dans MinIO.
\end{itemize}
\begin{tcolorbox}[colback=softbg,colframe=emerald,title=Limites de MapReduce / Hadoop corrigées par Spark]
1. \textbf{Suppression des I/O disque intermédiaires :} MapReduce écrit sur HDFS entre chaque phase Map/Reduce, tandis que Spark chaîne les transformations en RAM par \emph{pipelining} via le DAG.\\
2. \textbf{Moteur unifié :} Spark regroupe Batch (RDD), SQL (DataFrames), Streaming et Graphes (GraphX) sur le même cluster.
\end{tcolorbox}

% =====================================================================
% PARTIE 2
% =====================================================================
\partbanner{Partie 2 : Traitement batch avec SparkCore (RDD)}

\subsection{Protocole batch sur les 50\,000 commandes historiques}
Le script \texttt{scripts/part2\_rdd\_batch.py} lit \texttt{orders\_history.jsonl} avec \texttt{sc.textFile()}, parse le JSON et filtre \texttt{status == "DELIVERED"} : exactement \textbf{25\,006 commandes} (\textbf{50,01\%}) sont retenues en \textbf{__P2_TIME__~s}.

\subsection{Chiffre d'affaires, panier moyen et Top 5 des restaurants}
\begin{table}[H]
\centering
\small
\begin{tabular}{lrrr}
\toprule
\textbf{Ville} & \textbf{Commandes livrées} & \textbf{Chiffre d'affaires (MAD)} & \textbf{Panier moyen (MAD)} \\
\midrule
__RDD_ROWS__
\midrule
\textbf{Total / Moyenne} & \textbf{25\,006} & \textbf{6\,954\,100,42 MAD} & \textbf{278,10 MAD} \\
\bottomrule
\end{tabular}
\end{table}

\begin{table}[H]
\centering
\small
\begin{tabular}{clr}
\toprule
\textbf{Rang} & \textbf{Identifiant Restaurant} & \textbf{Commandes livrées} \\
\midrule
__TOP5_ROWS__
\bottomrule
\end{tabular}
\end{table}

\subsection{Analyse du Lineage, du DAG, du Shuffle et résilience}
Les transformations (\texttt{map}, \texttt{filter}, \texttt{reduceByKey}) sont évaluées paresseusement (\emph{Lazy}) ; seules les actions (\texttt{collect}, \texttt{takeOrdered}) lancent le calcul. \texttt{reduceByKey} introduit une dépendance large (\emph{Wide}) découpant le job en \textbf{2 Stages} avec pré-agrégation locale (\emph{Map-Side Combine}) avant le Shuffle sur \texttt{city}. En cas de panne d'un Executor, le \emph{Lineage} (\texttt{toDebugString()}) permet de recalculer la partition perdue.

\begin{figure}[H]
\centering
\resizebox{\textwidth}{!}{%
\begin{tikzpicture}[>=Stealth, box/.style={draw=navy, rounded corners=3pt, fill=white, minimum width=2.1cm, minimum height=1.0cm, align=center, font=\scriptsize}]
  \draw[fill=blue!5, draw=blue!60, rounded corners=5pt] (-0.3,-0.8) rectangle (6.6,1.1);
  \node[font=\scriptsize\bfseries, color=navy] at (3.1,0.85) {Stage 0 : ShuffleMapStage (Narrow)};
  \node[box] (h) at (0.8,0) {\texttt{HadoopRDD[0]}\\textFile};
  \node[box] (m) at (3.1,0) {\texttt{MapPartitions}\\filter};
  \node[box] (p) at (5.4,0) {\texttt{PairwiseRDD}\\Combine local};

  \draw[fill=emerald!6, draw=emerald, rounded corners=5pt] (7.6,-0.8) rectangle (12.6,1.1);
  \node[font=\scriptsize\bfseries, color=emerald!80!black] at (10.1,0.85) {Stage 1 : ResultStage (Wide)};
  \node[box] (s) at (8.8,0) {\texttt{ShuffledRDD}\\partitionBy};
  \node[box] (py) at (11.3,0) {\texttt{PythonRDD}\\Somme/Moy.};

  \node[box, fill=navy, text=white, minimum width=1.4cm] (drv) at (13.9,0) {Driver\\collect()};
  \draw[->, thick] (h)--(m); \draw[->, thick] (m)--(p);
  \draw[->, thick, dashed, red!75!black] (p) -- node[above, font=\scriptsize] {Shuffle} (s);
  \draw[->, thick] (s)--(py); \draw[->, thick] (py)--(drv);
\end{tikzpicture}%
}
\caption{DAG et Stages du job RDD \texttt{reduceByKey} (ShuffleMapStage + ResultStage)}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/04_Partie2_RDD_Resultats_et_Lineage.png}
  \caption{Résultats SparkCore RDD (CA par ville, Top 5) et Lineage \texttt{toDebugString()}}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/05_Partie2_Spark_UI_DAG_et_Stages.png}
  \caption{Spark UI : exécution des 2 Stages du job RDD \texttt{reduceByKey}}
\end{figure}

% =====================================================================
% PARTIE 3
% =====================================================================
\partbanner{Partie 3 : Spark SQL, DataFrames et optimisation Catalyst}

\subsection{Lecture avec schéma explicite et requêtes SQL}
\texttt{scripts/part3\_spark\_sql.py} lit les fichiers JSON avec un schéma explicite \texttt{ORDERS\_SCHEMA} (\texttt{inferSchema=False}), supprimant le surcoût d'inférence. L'API DataFrame (\textbf{6,433~s}) et Spark SQL (\texttt{createOrReplaceTempView}) produisent exactement les mêmes agrégats que les RDD.

\subsection{Jointure Commandes $\leftrightarrow$ Restaurants et partitionnement Silver Parquet}
\begin{table}[H]
\centering
\small
\begin{tabular}{llrrr}
\toprule
\textbf{Ville} & \textbf{Catégorie} & \textbf{Commandes} & \textbf{CA Total (MAD)} & \textbf{Panier moyen (MAD)} \\
\midrule
__CAT_ROWS__
\bottomrule
\end{tabular}
\end{table}

La table enrichie est écrite en \textbf{Parquet Snappy} partitionné par \texttt{city} sous \texttt{lake/silver/orders\_history/} pour activer le \emph{Partition Pruning}.

\subsection{Comparaison UDF Python vs expressions natives \texttt{when/otherwise}}
L'expression native \texttt{F.when().otherwise()} est compilée directement dans la JVM par \textbf{Tungsten} (\emph{WholeStageCodegen}), évitant la sérialisation JVM $\leftrightarrow$ Python imposée par une UDF : \textbf{0,642~s} contre \textbf{3,604~s} sur le run complet (\textbf{x5,62}), et jusqu'à \textbf{0,376~s} contre \textbf{3,040~s} (\textbf{x8,09}) en notebook.

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/06_Partie3_SparkSQL_UDF_vs_Native.png}
  \caption{Benchmark UDF Python vs expression native \texttt{when/otherwise} (x5,62 à x8,09)}
\end{figure}

\subsection{Analyse de \texttt{explain(True)} et comparaison RDD / DataFrame / Dataset}
\begin{itemize}
  \item \textbf{Column Pruning \& Predicate Pushdown (Catalyst) :} ne lit que 4 colonnes d'\texttt{orders} et 2 de \texttt{restaurants}, tout en poussant \texttt{status = 'DELIVERED'} et \texttt{isnotnull} dès le scan JSON.
  \item \textbf{BroadcastHashJoin :} \texttt{restaurants.json} ($\sim$29~Ko $<$ 10~Mo) est diffusé à tous les Executors, éliminant tout Shuffle sur les 50\,000 commandes.
\end{itemize}

\begin{table}[H]
\centering
\small
\begin{tabular}{llll}
\toprule
\textbf{Critère} & \textbf{RDD (SparkCore)} & \textbf{DataFrame (Spark SQL)} & \textbf{Dataset (Scala/Java)} \\
\midrule
Abstraction & Objets distribués & Table relationnelle typée & \texttt{Dataset[T]} fortement typé \\
Optimisation & Manuelle & Catalyst + Tungsten off-heap & Catalyst + Encoders \\
Typage & Runtime (Python) & Schéma vérifié au runtime & Compilation (Scala/Java) \\
Temps mesuré & 19,097 s & 6,433 s (DataFrame) & Équivalent DataFrame JVM \\
\bottomrule
\end{tabular}
\end{table}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/07_Partie3_Sortie_explain_True.png}
  \caption{Sortie \texttt{explain(True)} : plans logiques et plan physique \texttt{BroadcastHashJoin}}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/08_Partie3_Spark_UI_DAG_BroadcastHashJoin.png}
  \caption{Spark UI : plan SQL avec \texttt{BroadcastHashJoin}}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon1/09_Partie3_mc_ls_recursive_lake.png}
  \caption{Contenu Parquet partitionné par ville dans \texttt{lake/silver/orders\_history}}
\end{figure}

% =====================================================================
% PARTIE 4
% =====================================================================
\partbanner{Partie 4 : Traitement temps réel avec Kafka et Structured Streaming}

\subsection{Ingestion Kafka (KRaft, 3 partitions) et modèle Table infinie}
\texttt{producer.py --mode kafka --rate 20} alimente le topic \texttt{orders}. Structured Streaming traite ce flux comme une \emph{table infinie} (\texttt{Source $\rightarrow$ Transformation $\rightarrow$ Sink}) : désérialisation via \texttt{from\_json}, écriture Bronze JSON (\textbf{84,17 rows/s} sur 1\,200 événements) et agrégation par \texttt{(city, status)} en mode \texttt{complete}.

\subsection{Triggers micro-batch vs continu et modes de sortie}
Le trigger \texttt{processingTime} (micro-batch) garantit l'\emph{exactly-once} et supporte les fenêtres avec état, contrairement au mode \texttt{continuous} (\emph{at-least-once}). Les trois modes de sortie sont \texttt{append} (nouvelles lignes définitives), \texttt{update} (lignes modifiées) et \texttt{complete} (table complète réécrite).

\subsection{Watermark 10 min et comportement sur retard de 15 min}
Avec \texttt{withWatermark("event\_time", "10 minutes")}, pour $T_{\max} = 12\text{h}00$, le seuil vaut $11\text{h}50$. L'événement test \texttt{ORD-LATE-15MIN} daté de $11\text{h}45$ (15 min de retard) est automatiquement écarté (\texttt{numRowsDroppedByWatermark}).

\begin{figure}[H]
\centering
\begin{tikzpicture}[>=Stealth]
  \draw[->, thick] (0,0) -- (12.5,0);
  \fill[red!80!black] (2.2,0) circle (3.5pt);
  \node[above, font=\scriptsize\bfseries, color=red!80!black] at (2.2,0.18) {11:45:00 (\texttt{ORD-LATE-15MIN})};
  \node[below, font=\scriptsize, color=red!80!black] at (2.2,-0.18) {REJETÉ ($<$ Watermark)};
  \draw[dashed, orange!85!black, very thick] (6.2,-0.7) -- (6.2,0.9);
  \node[above, font=\scriptsize\bfseries, color=orange!80!black] at (6.2,0.92) {Watermark = $T_{\max} - 10$ min (11:50:00)};
  \fill[emerald] (10.2,0) circle (3.5pt);
  \node[above, font=\scriptsize\bfseries, color=emerald] at (10.2,0.18) {12:00:00 ($T_{\max}$ observé)};
  \node[below, font=\scriptsize, color=emerald] at (10.2,-0.18) {Fenêtre ouverte [11:50 -- 12:00]};
\end{tikzpicture}
\caption{Mécanisme du Watermark (10 min) et rejet d'un événement en retard de 15 min}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon2/02_part4_kafka_streaming_console.png}
  \caption{Exécution Structured Streaming Partie 4 sur le topic Kafka \texttt{orders}}
\end{figure}

% =====================================================================
% PARTIE 5
% =====================================================================
\partbanner{Partie 5 : Pipeline de production Spark--Kafka et Delta Lake}

\subsection{Dédoublonnage, enrichissement Stream-Static et couche Silver}
Le pipeline \texttt{scripts/part5\_production\_pipeline.py} associe \texttt{withWatermark("event\_time", "10 minutes")} à \texttt{dropDuplicates(["order\_id", "status"])} : \textbf{1\,172 événements uniques} sont conservés sur 1\,200 lus, enrichis par jointure \texttt{broadcast} avec \texttt{restaurants.json} et stockés en Silver Parquet partitionné par \texttt{(city, date)}.

\subsection{Fenêtres Tumbling, Sliding et Session}
\begin{itemize}
  \item \textbf{Tumbling 10 min :} tranches fixes disjointes alimentant la table Gold Delta Lake.
  \item \textbf{Sliding 10 min / pas 5 min :} suivi lissé du taux d'annulation par ville.
  \item \textbf{Session (inactivité 5 min) :} durée active de travail par \texttt{courier\_id} en \texttt{outputMode("append")}.
\end{itemize}

\begin{figure}[H]
\centering
\begin{tikzpicture}[font=\scriptsize]
  \node[anchor=west, font=\scriptsize\bfseries, color=navy] at (0,1.6) {Tumbling (10 min fixes)};
  \draw[fill=blue!10, draw=blue!70] (3.8,1.35) rectangle (6.6,1.85) node[pos=.5] {17:10 -- 17:20};
  \draw[fill=blue!10, draw=blue!70] (6.65,1.35) rectangle (9.45,1.85) node[pos=.5] {17:20 -- 17:30};
  \draw[fill=blue!10, draw=blue!70] (9.5,1.35) rectangle (12.3,1.85) node[pos=.5] {17:30 -- 17:40};

  \node[anchor=west, font=\scriptsize\bfseries, color=orange!80!black] at (0,0.65) {Sliding (10 min / 5 min)};
  \draw[fill=orange!15, draw=orange!80] (3.8,0.65) rectangle (6.6,1.05) node[pos=.5] {17:10 -- 17:20};
  \draw[fill=orange!25, draw=orange!80] (5.2,0.20) rectangle (8.0,0.60) node[pos=.5] {17:15 -- 17:25};
  \draw[fill=orange!15, draw=orange!80] (6.6,0.65) rectangle (9.4,1.05) node[pos=.5] {17:20 -- 17:30};

  \node[anchor=west, font=\scriptsize\bfseries, color=emerald!80!black] at (0,-0.45) {Session (timeout 5 min)};
  \draw[fill=emerald!15, draw=emerald, rounded corners=6pt] (3.8,-0.7) rectangle (7.2,-0.2) node[pos=.5] {Livreur \#1 : Session 1};
  \node[color=slate] at (8.2,-0.45) {$>$ 5m pause};
  \draw[fill=emerald!15, draw=emerald, rounded corners=6pt] (9.2,-0.7) rectangle (12.0,-0.2) node[pos=.5] {Session 2};
\end{tikzpicture}
\caption{Architecture Médaillon et comparaison des fenêtres Tumbling, Sliding et Session}
\end{figure}

\subsection{Table Gold Delta Lake, \texttt{DESCRIBE HISTORY} et stockage MinIO}
\begin{table}[H]
\centering
\small
\begin{tabular}{llrrr}
\toprule
\textbf{Fenêtre (UTC)} & \textbf{Ville} & \textbf{Commandes} & \textbf{Livrées} & \textbf{CA Gold (MAD)} \\
\midrule
__GOLD_ROWS__
\bottomrule
\end{tabular}
\end{table}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon2/03_part5_delta_gold_history_offsets.png}
  \caption{Table Gold Delta Lake (12 KPI), \texttt{DESCRIBE HISTORY} et preuve d'offsets Kafka}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.88\textwidth]{captures_jalon2/04_minio_console_lake_live.png}
  \caption{Console MinIO Live : couches bronze, silver, gold et checkpoints}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.88\textwidth]{captures_jalon2/04b_minio_console_gold_live.png}
  \caption{Console MinIO Live : table Delta \texttt{kpi\_city\_10min} et exports \texttt{graph\_analysis}}
\end{figure}

\subsection{Tolérance aux pannes, checkpoints et garantie \texttt{exactly-once}}
Après arrêt à 1\,200 messages puis injection de 200 nouveaux événements, la reprise relit les offsets dans le WAL Spark (\texttt{checkpoints/part5\_silver\_clean/offsets/} : passage de 1\,200 à 1\,400 offsets). L'\emph{exactly-once} de bout en bout est garanti par le triptyque \emph{source rejouable Kafka + checkpoint Spark + sink ACID Delta Lake (\texttt{\_delta\_log/})}, contrairement au sink \texttt{console}.

% =====================================================================
% PARTIE 6
% =====================================================================
\partbanner{Partie 6 : Analyse de graphes Multi-Tenant (GraphFrames et GraphX)}

\subsection{Modèle de graphe RBAC sans collision d'identifiants}
Le graphe modélise 3 tenants (\texttt{T-ATLAS}, \texttt{T-MEDINA}, \texttt{T-OCEAN}) : \textbf{93 sommets} (20 utilisateurs, 5 rôles, 6 ressources par tenant) et \textbf{234 arêtes} (\texttt{HAS\_ROLE}, \texttt{CAN\_ACCESS}, \texttt{ACCESSED}), avec identifiants préfixés par tenant et entier \texttt{vertex\_id: Long} pour GraphX (Spark 3.5.1, Scala 2.12, GraphFrames 0.8.3).

\begin{figure}[H]
\centering
\begin{tikzpicture}[>=Stealth, node distance=3.0cm]
  \node[circle, draw=blue!75!black, fill=blue!10, minimum size=1.2cm, font=\footnotesize\bfseries] (u) {User};
  \node[circle, draw=orange!80!black, fill=orange!15, minimum size=1.2cm, font=\footnotesize\bfseries, right=of u] (r) {Role};
  \node[circle, draw=emerald, fill=emerald!12, minimum size=1.2cm, font=\footnotesize\bfseries, right=of r] (res) {Resource};
  \draw[->, thick] (u) -- node[above, font=\scriptsize] {\texttt{HAS\_ROLE}} (r);
  \draw[->, thick] (r) -- node[above, font=\scriptsize] {\texttt{CAN\_ACCESS}} (res);
  \draw[->, thick, dashed, red!80!black] (u) to[bend right=25] node[below, font=\scriptsize\bfseries] {\texttt{ACCESSED} (si tenant(u) $\neq$ tenant(res) $\Rightarrow$ Violation !)} (res);
\end{tikzpicture}
\caption{Modèle de graphe multi-tenant (93 sommets, 234 arêtes, 3 tenants)}
\end{figure}

\subsection{Motifs déclaratifs et détection d'anomalies avec GraphFrames}
\texttt{g.find("(u)-[e1]->(r); (r)-[e2]->(res)")} identifie \textbf{200 chaînes d'accès} en \textbf{39,241~s} et détecte \textbf{4 anomalies} :
\begin{table}[H]
\centering
\scriptsize
\begin{tabular}{lllrp{5.1cm}}
\toprule
\textbf{Tenant} & \textbf{Entité} & \textbf{Type d'anomalie} & \textbf{Val.} & \textbf{Motif détecté} \\
\midrule
__ANOM_ROWS__
\bottomrule
\end{tabular}
\end{table}

\subsection{GraphX en Scala, comparaison de degrés et PageRank}
Le script Scala \texttt{scripts/part6\_graphx.scala} s'exécute en \textbf{19,281~s} ($\sim$\textbf{2x plus rapide} que GraphFrames PySpark), avec \textbf{0 divergence de degré} sur les 93 sommets, 1 composante connexe par tenant isolé (\texttt{connectedComponents}) et \texttt{pageRank(0.001)} confirmant la centralité de \texttt{RES-DASHBOARD} et de \texttt{T-MEDINA:RES-EXPORTS}.

\subsection{Limites d'interprétation et visualisation du sous-graphe}
Un degré ou PageRank élevé sur une ressource publique interne comme \texttt{RES-DASHBOARD} traduit un usage partagé normal, pas une attaque : l'audit croise donc centralité, sensibilité et isolation de tenant.

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_jalon2/05_part6_graphframes_graphx.png}
  \caption{Résultats GraphFrames (motifs + 4 anomalies) et GraphX Scala (0 divergence)}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.88\textwidth]{results/part6_subgraph_T_ATLAS.png}
  \caption{Visualisation du sous-graphe RBAC \texttt{T-ATLAS} et violation inter-tenant}
\end{figure}

% =====================================================================
% PARTIE 7
% =====================================================================
\partbanner{Partie 7 : Plateforme Web OrderMesh SaaS et bilan technique}

\subsection{Architecture applicative modulaire et API REST}
La plateforme web \textbf{OrderMesh SaaS} repose sur un backend Python modulaire (\texttt{app/run.py}, modules \texttt{config}, \texttt{store}, \texttt{kafka\_bridge} et \texttt{router} sous \texttt{app/backend/}) et un frontend ES modules hors-ligne (\texttt{app/frontend/}) structuré autour des groupes \emph{Pilotage} et \emph{Analyse \& Suivi}, avec chronologie interactive et Mode Soutenance guidé :

\begin{table}[H]
\centering
\small
\begin{tabular}{lp{9.0cm}}
\toprule
\textbf{Endpoint REST} & \textbf{Rôle fonctionnel} \\
\midrule
\texttt{GET /api/overview} & KPI Batch (50k), Streaming Silver, fenêtres Gold 10 min et chronologie 24h \\
\texttt{GET /api/restaurants} & Catalogue des 200 restaurants filtrable par ville, catégorie et recherche \\
\texttt{GET /api/graph?tenant=...} & Topologie RBAC \texttt{User $\rightarrow$ Role $\rightarrow$ Resource} et fuites cross-tenant \\
\texttt{GET /api/alerts · POST .../decision} & Anomalies GraphFrames et décisions humaines de remédiation \\
\texttt{POST /api/simulations/order} & Injection unitaire ou simulation d'afflux (\emph{surge}) Kafka / Bronze \\
\texttt{GET /api/logs · GET .../health} & Journal d'audit, santé services, couches Médaillon et historique Delta \\
\bottomrule
\end{tabular}
\end{table}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.88\textwidth]{captures_platform/01_platform_login.png}
  \caption{Plateforme OrderMesh SaaS : écran de connexion multi-profil (Google Chrome)}
\end{figure}

\subsection{Supervision temps réel : carte, restaurants, alertes et graphe RBAC}
\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_platform/02_platform_overview.png}
  \caption{Exploitation : carte GPS des 200 restaurants, priorités et chronologie interactive}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_platform/03_platform_restaurants.png}
  \caption{Catalogue des 200 restaurants et console de simulation d'afflux}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_platform/04_platform_alerts.png}
  \caption{Onglet Remédiation : alertes RBAC et isolation multi-tenant}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_platform/05_platform_graph_rbac.png}
  \caption{Réseau RBAC : comparateur GraphFrames vs GraphX (0 divergence)}
\end{figure}

\subsection{Simulation d'afflux, santé du pipeline et traçabilité}
\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_platform/06_platform_operations.png}
  \caption{Onglet Scénarios : retard 15 min, UDF vs native et cross-tenant}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_platform/07_platform_health.png}
  \caption{Supervision du pipeline Data Lake, versions Delta Lake et journal d'audit}
\end{figure}

\begin{figure}[H]
  \centering
  \includegraphics[width=0.90\textwidth]{captures_platform/08_platform_soutenance.png}
  \caption{Mode Soutenance intégré : parcours guidé interactif (Étapes 1 à 6)}
\end{figure}

\subsection{Difficultés rencontrées et solutions apportées}
\begin{table}[H]
\centering
\small
\begin{tabularx}{\textwidth}{XX}
\toprule
\textbf{Difficulté technique rencontrée} & \textbf{Solution mise en œuvre} \\
\midrule
Chemin Windows avec espace (\texttt{SaaS Multi-Tenant}) provoquant un crash worker sur \texttt{createDataFrame} & Sérialisation JSONL et lecture directe côté JVM via \texttt{spark.read.schema(...).json(...)} \\
Python 3.12 dépourvu de \texttt{distutils} (requis par \texttt{graphframes}) & Environnement virtuel \texttt{.venv} avec \texttt{setuptools>=69.0.0} \\
\texttt{session\_window} incompatible avec \texttt{outputMode("update")} & Passage en \texttt{outputMode("append")} couplé au watermark de 10 min \\
Images Docker Kafka/Jupyter obsolètes et anciens checkpoints & Migration vers \texttt{apache/kafka:3.7.1} et \texttt{pyspark-notebook:spark-3.5.0} \\
Synchronisation Silver/Gold vers MinIO S3 & Script dédié \texttt{scripts/upload\_to\_minio\_s3.py} (81+ objets vérifiés) \\
\bottomrule
\end{tabularx}
\end{table}

% =====================================================================
% CONCLUSION GENERALE
% =====================================================================
\newpage
\section*{Conclusion générale}
\addcontentsline{toc}{section}{Conclusion générale}

Ce projet a permis de concevoir, déployer et valider une plateforme Big Data complète pour un \textbf{SaaS Multi-Tenant}. L'étude comparative entre \textbf{SparkCore RDD} et \textbf{Spark SQL DataFrames} a démontré sur 50\,000 commandes le rôle déterminant de l'optimiseur \textbf{Catalyst}, de \texttt{BroadcastHashJoin} et du moteur \textbf{Tungsten} (accélération jusqu'à $\times 8{,}09$ face aux UDF Python).

En temps réel, l'association de \textbf{Kafka (KRaft)} et de \textbf{Spark Structured Streaming}, adossée à l'architecture Médaillon (\textbf{Bronze $\rightarrow$ Silver Parquet $\rightarrow$ Gold Delta Lake} sur MinIO) et aux checkpoints WAL, garantit le traitement \emph{exactly-once} et le rejet des événements hors watermark. L'analyse RBAC menée conjointement avec \textbf{GraphFrames} et \textbf{GraphX (Scala)} a confirmé l'isolation des trois tenants tout en neutralisant 4 anomalies critiques dont une fuite inter-tenant, avec zéro divergence entre les deux moteurs. Enfin, la plateforme web \textbf{OrderMesh SaaS} valorise ces résultats dans un cockpit décisionnel opérationnel.

\paragraph{Perspectives d'amélioration :}
\begin{itemize}
  \item Entraîner un modèle prédictif de charge à 30 minutes avec \textbf{Spark MLlib} sur la table Gold Delta Lake.
  \item Déployer Spark et Kafka sur \textbf{Kubernetes} multi-nœuds avec auto-scaling des Executors.
  \item Connecter l'interface à un fournisseur d'identité \textbf{Keycloak / OIDC} par tenant avec WebSockets temps réel.
\end{itemize}

\end{document}
"""


def main():
    p2 = json.loads((ROOT / "results" / "part2_rdd_results.json").read_text(encoding="utf-8"))
    p3 = json.loads((ROOT / "results" / "part3_sql_results.json").read_text(encoding="utf-8"))
    p5_gold = json.loads((ROOT / "results" / "part5_delta_gold_verified.json").read_text(encoding="utf-8"))
    p6 = json.loads((ROOT / "results" / "part6_graphframes_results.json").read_text(encoding="utf-8"))

    rdd_rows = "\n".join(
        f"    \\textbf{{{tex_escape(c['city'])}}} & {c['nb_commandes']} & {fmt_fr(c['ca_total_mad'])} MAD & {fmt_fr(c['panier_moyen_mad'])} MAD \\\\"
        for c in p2["ca_panier_by_city"]
    )
    top5_rows = "\n".join(
        f"    \\textbf{{\\#{i}}} & \\texttt{{{tex_escape(r['restaurant_id'])}}} & \\textbf{{{r['delivered_orders']}}} \\\\"
        for i, r in enumerate(p2["top5_restaurants"], start=1)
    )
    cat_rows = "\n".join(
        f"    \\textbf{{{tex_escape(c['city'])}}} & \\texttt{{{tex_escape(c['category'])}}} & {c['nb_commandes']} & {fmt_fr(c['ca_total_mad'])} MAD & {fmt_fr(c['panier_moyen_mad'])} MAD \\\\"
        for c in p3["ca_by_category_city_top15"][:8]
    )
    gold_rows = "\n".join(
        f"    {g['window_start'][11:16]} $\\rightarrow$ {g['window_end'][11:16]} & \\textbf{{{tex_escape(g['city'])}}} & {g['nb_commandes']} & {g['nb_livrees']} & \\textbf{{{fmt_fr(float(g['ca_mad']))} MAD}} \\\\"
        for g in p5_gold["gold_rows"]
    )
    anom_rows = "\n".join(
        f"    \\texttt{{{tex_escape(a['tenant_id'])}}} & \\texttt{{{tex_escape(a['entity_id'])}}} & \\texttt{{{tex_escape(a['anomaly_type'])}}} & {a['metric_value']} & {tex_escape(a['reason'])} \\\\"
        for a in p6["anomalies"]
    )

    tex = (
        TEMPLATE
        .replace("__P2_TIME__", str(p2["execution_time_seconds"]))
        .replace("__RDD_ROWS__", rdd_rows)
        .replace("__TOP5_ROWS__", top5_rows)
        .replace("__CAT_ROWS__", cat_rows)
        .replace("__GOLD_ROWS__", gold_rows)
        .replace("__ANOM_ROWS__", anom_rows)
    )

    tex_path = ROOT / "RAPPORT_FINAL_SaaS_MultiTenant.tex"
    tex_path.write_text(tex, encoding="utf-8")
    print(f"[OK] Code LaTeX généré : {tex_path.name} ({tex_path.stat().st_size // 1024} Ko)")


if __name__ == "__main__":
    main()
