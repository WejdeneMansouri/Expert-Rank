
import csv
from pathlib import Path
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]

RESULTS = ROOT / "data" / "results" / "stackoverflow"

SOURCE = RESULTS / "degree_distribution_a2q"

OUTPUT = RESULTS / "figures"

OUTPUT.mkdir(parents=True, exist_ok=True)

# 1. Charger toutes les partitions CSV de Spark
distributions = {}

fichiers = sorted(SOURCE.glob("part-*.csv"))

if not fichiers:
    raise RuntimeError("Aucun fichier CSV trouve")

for fichier in fichiers:

    with fichier.open(encoding="utf-8") as f:

        lecteur = csv.DictReader(f)

        for ligne in lecteur:

            mesure = ligne["mesure"]
            degre = int(ligne["degre"])
            nombre = int(ligne["nb_utilisateurs"])

            valeurs = distributions.setdefault(mesure, {})

            valeurs[degre] = (
                valeurs.get(degre, 0) + nombre
            )

# 2. Valider les distributions
mesures = [
    "IN", "OUT", "TOTAL",
    "WEIGHTED_IN", "WEIGHTED_OUT",
    "WEIGHTED_TOTAL"
]

print("===== VALIDATION DES DISTRIBUTIONS =====")

for mesure in mesures:

    valeurs = distributions[mesure]

    total = sum(valeurs.values())

    zero = valeurs.get(0, 0)

    assert total == 2464606, (
        f"Nombre incorrect : {mesure}"
    )

    print(
        f"{mesure} : {total} utilisateurs | "
        f"Degre zero : {zero}"
    )

# 3. Fonction de visualisation
def tracer(groupes, titre, nom_fichier):

    fig, ax = plt.subplots(figsize=(12, 8))

    for mesure, label in groupes:

        valeurs = sorted(
            distributions[mesure].items()
        )

        # Le logarithme de zero est indefini
        positifs = [
            (d, n) for d, n in valeurs
            if d > 0 and n > 0
        ]

        x = [d for d, n in positifs]
        y = [n for d, n in positifs]

        zero = distributions[mesure].get(0, 0)

        ax.scatter(
            x,
            y,
            s=12,
            alpha=0.65,
            label=f"{label} (zero : {zero:,})"
        )

    ax.set_xscale("log")
    ax.set_yscale("log")

    ax.set_title(titre, fontsize=16)
    ax.set_xlabel("Degre - echelle logarithmique")
    ax.set_ylabel(
        "Nombre d'utilisateurs - echelle logarithmique"
    )

    ax.grid(True, which="both", alpha=0.2)
    ax.legend()

    fig.tight_layout()

    chemin = OUTPUT / nom_fichier

    fig.savefig(
        chemin,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    print("Graphique cree :", chemin)

# 4. Distribution des degres simples
tracer(
    [
        ("IN", "In-degree"),
        ("OUT", "Out-degree"),
        ("TOTAL", "Total degree")
    ],
    "ExpertRank - Stack Overflow A2Q\n"
    "Distribution des degres simples",
    "degree_distribution_a2q.png"
)

# 5. Distribution des degres ponderes
tracer(
    [
        ("WEIGHTED_IN", "Weighted in-degree"),
        ("WEIGHTED_OUT", "Weighted out-degree"),
        ("WEIGHTED_TOTAL", "Weighted total degree")
    ],
    "ExpertRank - Stack Overflow A2Q\n"
    "Distribution des degres ponderes",
    "weighted_degree_distribution_a2q.png"
)

print("\n===== VISUALISATION REUSSIE =====")
