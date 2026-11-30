import csv
import math
from pathlib import Path

import matplotlib.pyplot as plt

# ExpertRank : visualisation des mesures, sans modifier les CSV sources.
ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / 'data' / 'results' / 'stackoverflow' / 'pagerank_v4_direct_0.001'
CONVERGENCE = BASE / 'convergence'
FIGURES = BASE.parent / 'figures'
TOLERANCE = 0.001
EXPECTED_ITERATIONS = 71


def check(condition, message):
    if not condition:
        raise ValueError(message)


def close(a, b):
    return math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-12)


def read_csv(path):
    with path.open('r', encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


# 1. Charger et verifier le bilan final.
bilans = read_csv(BASE / 'bilan_scores_convergents.csv')
check(len(bilans) == 1, 'Bilan final : nombre de lignes incorrect')
bilan = bilans[0]
check(bilan['orientation'] == 'direct', 'Orientation incorrecte')
check(close(float(bilan['tolerance']), TOLERANCE), 'Tolerance incorrecte')
check(int(bilan['iteration_finale']) == EXPECTED_ITERATIONS, 'Iteration finale incorrecte')
check(bilan['convergence'].lower() == 'true', 'Convergence non confirmee')
check(int(bilan['nb_utilisateurs']) == 2464606, 'Nombre de sommets incorrect')
check(int(bilan['nb_aretes']) == 16266395, 'Nombre d aretes incorrect')
check(int(bilan['nb_scores_invalides']) == 0, 'Scores invalides')

for relative in ('scores_convergents/_SUCCESS',
                 'top100_scores_convergents/_SUCCESS',
                 'snapshots/iter_0071/_SUCCESS'):
    check((BASE / relative).is_file(), f'Export non confirme : {relative}')

# 2. Charger les 71 fichiers de convergence.
rows = []
for path in sorted(CONVERGENCE.glob('iteration_*.csv')):
    records = read_csv(path)
    check(len(records) == 1, f'Nombre de lignes incorrect : {path.name}')
    r = records[0]
    iteration = int(r['iteration'])
    check(path.name == f'iteration_{iteration:04d}.csv', f'Nom incoherent : {path.name}')
    rows.append((iteration, float(r['delta_max']),
                 float(r['delta_moyen']), float(r['duree_s'])))
rows.sort()
iterations = [r[0] for r in rows]
maxima = [r[1] for r in rows]
means = [r[2] for r in rows]
durations = [r[3] for r in rows]
check(iterations == list(range(1, EXPECTED_ITERATIONS + 1)),
      'Iterations manquantes ou dupliquees')
check(all(math.isfinite(v) and v > 0 for v in maxima + means),
      'Variations invalides pour une echelle logarithmique')
check(all(m <= M + 1e-12 for m, M in zip(means, maxima)),
      'Variation moyenne superieure au maximum')
check(all(math.isfinite(v) and v >= 0 for v in durations), 'Durees invalides')

# 3. Comparaison aux mesures originales visibles dans les captures.
# Les cinq premiers CSV ont ete reecrits par une execution supplementaire.
reference_max = [0.15, 41.51862225202556, 31.480955033399553,
                 24.92499844809612, 26.343585586814044]
reference_mean = [0.1500000000000015, 0.06936989827177288,
                  0.046267879730332404, 0.033438738089357434,
                  0.025196427689224286]
reference_times = [30.809800036, 42.444474654, 54.525601326,
                   71.860016878, 122.718773077]
for i in range(5):
    check(close(maxima[i], reference_max[i]), f'Delta max incoherent : iteration {i+1}')
    check(close(means[i], reference_mean[i]), f'Delta moyen incoherent : iteration {i+1}')
    if not close(durations[i], reference_times[i]):
        print(f'INFO : duree iteration {i+1} issue d une autre execution.')
print('Premieres mesures de convergence : OK')

# 4. Verifier le premier franchissement et le bilan.
first = next((i for i, v in zip(iterations, maxima) if v <= TOLERANCE), None)
check(first == EXPECTED_ITERATIONS, 'Premier franchissement inattendu')
check(close(maxima[-1], float(bilan['delta_max'])), 'Delta max final different du bilan')
check(close(means[-1], float(bilan['delta_moyen'])), 'Delta moyen final different du bilan')
check(close(maxima[-1], 9.217438120003862e-4), 'Delta max final different de la capture')
check(close(means[-1], 3.864276012939921e-7), 'Delta moyen final different de la capture')

# 5. Tracer les variations, pas les durees issues de sessions distinctes.
FIGURES.mkdir(parents=True, exist_ok=True)
fig, ax = plt.subplots(figsize=(12, 7))
ax.semilogy(iterations, maxima, linewidth=2.2, label='Variation maximale')
ax.semilogy(iterations, means, linewidth=2.2, label='Variation moyenne')
ax.axhline(TOLERANCE, linestyle='--', linewidth=1.6, label='Seuil = 0,001')
ax.axvline(first, color='gray', linestyle=':', linewidth=1)
ax.scatter([first], [maxima[-1]], zorder=5)
ax.annotate(f'Convergence : iteration {first}\nDelta max = {maxima[-1]:.8f}',
            xy=(first, maxima[-1]), xytext=(42, 0.05),
            arrowprops={'arrowstyle': '->'}, fontsize=11)
ax.set_title('ExpertRank - Convergence PageRank\nStack Overflow A2Q direct - 2 464 606 utilisateurs')
ax.set_xlabel('Iteration')
ax.set_ylabel('Variation des scores bruts (echelle logarithmique)')
ax.set_xlim(1, 74)
ax.grid(True, which='both', alpha=0.2)
ax.legend(loc='upper right')
fig.text(0.5, 0.015,
         'Iterations 1-5 : mesures reecrites, concordantes avec les captures originales.\n'
         'Iterations 6-71 : mesures enregistrees pendant les sessions de reprise.',
         ha='center', fontsize=9)
fig.tight_layout(rect=(0, 0.065, 1, 1))
output = FIGURES / 'pagerank_convergence_a2q_direct.png'
fig.savefig(output, dpi=300, bbox_inches='tight')
plt.close(fig)

print('\n===== VALIDATION DE LA CONVERGENCE =====')
print('Nombre de mesures :', len(rows))
print('Iteration de convergence :', first)
print('Variation maximale finale :', maxima[-1])
print('Variation moyenne finale :', means[-1])
print('Tolerance :', TOLERANCE)
print('Convergence : TRUE')
print('Graphique enregistre :', output)
print('Note : ne pas additionner les durees CSV pour mesurer la session originale.')
