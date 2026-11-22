
import csv
from pathlib import Path
from datetime import datetime
import matplotlib.pyplot as plt
from matplotlib.animation import FuncAnimation, PillowWriter

ROOT = Path(__file__).resolve().parents[1]

DOSSIER = ROOT / "data" / "results" / "streaming_experts"
SORTIE = ROOT / "data" / "results"

# 1. Recuperer les dossiers des microbatches
dossiers = sorted(
    DOSSIER.glob("batch_*"),
    key=lambda p: int(p.name.split("_")[1])
)

images = []

# 2. Lire les Top 10 sauvegardes par Spark
for dossier in dossiers:

    fichiers = list(dossier.glob("part-*.csv"))

    if not fichiers:
        continue

    with open(
        fichiers[0],
        "r",
        encoding="utf-8-sig"
    ) as f:
        lignes = list(csv.DictReader(f))

    if lignes:
        images.append((dossier.name, lignes))

if not images:
    raise RuntimeError(
        "Aucun classement Streaming trouve."
    )

print("Microbatches disponibles :", len(images))

# 3. Trouver une echelle identique pour toutes les images
maximum = max(
    int(ligne["nb_reponses_recues"])
    for _, lignes in images
    for ligne in lignes
)

fig, ax = plt.subplots(figsize=(11, 6))

def afficher_image(numero):

    ax.clear()

    nom_batch, lignes = images[numero]

    # Trier par nombre de reponses recues
    classement = sorted(
        lignes,
        key=lambda l: (
            -int(l["nb_reponses_recues"]),
            int(l["user_id"])
        )
    )[:10]

    # Inverser pour avoir le premier en haut
    classement = list(reversed(classement))

    utilisateurs = [
        str(l["user_id"])
        for l in classement
    ]

    valeurs = [
        int(l["nb_reponses_recues"])
        for l in classement
    ]

    barres = ax.barh(utilisateurs, valeurs)

    for barre, valeur in zip(barres, valeurs):
        ax.text(
            valeur + maximum * 0.015,
            barre.get_y() + barre.get_height() / 2,
            str(valeur),
            va="center"
        )

    debut = classement[0]["debut_fenetre"][:10]
    fin = classement[0]["fin_fenetre"][:10]

    ax.set_xlim(0, maximum * 1.18)

    ax.set_xlabel("Nombre de reponses recues")
    ax.set_ylabel("Identifiant utilisateur")

    ax.set_title(
        "ExpertRank - Top 10 dynamique\n"
        f"{nom_batch} | Fenetre : {debut} au {fin}"
    )

    ax.grid(axis="x", alpha=0.2)

    fig.tight_layout()

# 4. Construire l'animation
animation = FuncAnimation(
    fig,
    afficher_image,
    frames=len(images),
    interval=1000,
    repeat=True
)

# 5. Enregistrer le GIF
fichier_gif = SORTIE / "streaming_top10.gif"

animation.save(
    fichier_gif,
    writer=PillowWriter(fps=1)
)

# 6. Enregistrer aussi le dernier classement en PNG
afficher_image(len(images) - 1)

fichier_png = SORTIE / "streaming_top10_final.png"

fig.savefig(
    fichier_png,
    dpi=200,
    bbox_inches="tight"
)

print("Animation sauvegardee :", fichier_gif)
print("Image finale sauvegardee :", fichier_png)

plt.show()
