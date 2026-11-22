
from pathlib import Path
from collections import defaultdict
import csv
import matplotlib.pyplot as plt

# Dossier principal ExpertRank
ROOT = Path(__file__).resolve().parents[1]

# Dossier contenant les resultats Spark
dossier = ROOT / "data" / "results" / "precision_recall_curves"

# Trouver le CSV genere par Spark
fichiers = list(dossier.glob("part-*.csv"))

if not fichiers:
    raise FileNotFoundError(
        "Aucun CSV trouve dans precision_recall_curves"
    )

# Lire les vrais points des six courbes
courbes = defaultdict(list)

for fichier in fichiers:
    with open(fichier, "r", encoding="utf-8-sig") as f:
        lecteur = csv.DictReader(f)

        for ligne in lecteur:
            cle = (
                ligne["algorithme"],
                ligne["configuration"]
            )

            rappel = float(ligne["rappel"])
            precision = float(ligne["precision"])

            courbes[cle].append((rappel, precision))

# Creer le graphique
plt.figure(figsize=(11, 7))

algorithmes = [
    "Logistic Regression",
    "Random Forest",
    "GBT"
]

configurations = [
    "sans_graphx",
    "avec_graphx"
]

for algorithme in algorithmes:
    for configuration in configurations:

        cle = (algorithme, configuration)

        if cle not in courbes:
            continue

        # Trier les points selon le rappel
        points = sorted(courbes[cle])

        rappels = [p[0] for p in points]
        precisions = [p[1] for p in points]

        style = "-" if configuration == "avec_graphx" else "--"

        nom = (
            f"{algorithme} - "
            f"{'Avec GraphX' if configuration == 'avec_graphx' else 'Sans GraphX'}"
        )

        plt.plot(
            rappels,
            precisions,
            linestyle=style,
            linewidth=2,
            label=nom
        )

plt.title(
    "ExpertRank - Courbes Precision-Rappel\n"
    "Comparaison des six modeles sur Validation",
    fontsize=14
)

plt.xlabel("Rappel (Recall)")
plt.ylabel("Precision")

plt.xlim(0, 1)
plt.ylim(0, 1.02)

plt.grid(True, linestyle=":", alpha=0.4)
plt.legend(fontsize=9)
plt.tight_layout()

# Enregistrer l'image pour le rapport
sortie = ROOT / "data" / "results" / "precision_recall_curves.png"

plt.savefig(sortie, dpi=250, bbox_inches="tight")

print("Graphique enregistre :", sortie)

plt.show()
