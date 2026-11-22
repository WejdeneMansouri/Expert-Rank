
import csv
from pathlib import Path
from datetime import datetime
from collections import Counter

ROOT = Path(__file__).resolve().parents[1]

INPUT = ROOT / "data/streaming/input"
RESULTS = ROOT / "data/results/streaming_experts"

# Trouver le dernier microbatch sauvegarde
batches = sorted(
    RESULTS.glob("batch_*"),
    key=lambda p: int(p.name.split("_")[1])
)

if not batches:
    raise RuntimeError("Aucun classement Spark disponible")

dernier_batch = batches[-1]
fichier_resultat = next(dernier_batch.glob("part-*.csv"))

with open(fichier_resultat, encoding="utf-8-sig") as f:
    classement_spark = list(csv.DictReader(f))

if not classement_spark:
    raise RuntimeError("Le dernier classement est vide")

# Recuperer la fenetre temporelle exacte
debut = datetime.fromisoformat(
    classement_spark[0]["debut_fenetre"].replace("Z", "+00:00")
).timestamp()

fin = datetime.fromisoformat(
    classement_spark[0]["fin_fenetre"].replace("Z", "+00:00")
).timestamp()

# Recalculer les reponses recues a partir des fichiers sources
compteurs = Counter()
fichiers = sorted(INPUT.glob("batch_*.csv"))

for fichier in fichiers:
    with open(fichier, newline="", encoding="utf-8") as f:
        for src, dst, ts in csv.reader(f):
            if debut <= int(ts) < fin:
                compteurs[int(dst)] += 1

top_python = sorted(
    compteurs.items(),
    key=lambda x: (-x[1], x[0])
)[:10]

top_spark = [
    (int(r["user_id"]), int(r["nb_reponses_recues"]))
    for r in classement_spark
]

print("Lots historiques disponibles :", len(fichiers))
print("Dernier microbatch :", dernier_batch.name)
print("Top 10 Python :", top_python)
print("Top 10 Spark  :", top_spark)

if top_python == top_spark:
    print("VALIDATION REUSSIE : les deux classements sont identiques !")
else:
    print("ATTENTION : difference entre Python et Spark.")
