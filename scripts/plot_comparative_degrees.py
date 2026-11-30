"""ExpertRank: comparaison des distributions de degres des quatre graphes.
Lit uniquement les CSV exportes par Spark; aucune execution Spark.
"""
import argparse
import csv
from pathlib import Path
from collections import defaultdict
import math

EXPECTED = {
    'a2q': (2464606, 16266395, 17823525),
    'c2q': (1655353, 11226829, 20268151),
    'c2a': (1646338, 11370342, 25405374),
    'global': (2601977, 36233450, 63497050),
}
METRICS = ('in_degree', 'out_degree', 'total_degree', 'weighted_in_degree',
           'weighted_out_degree', 'weighted_total_degree')
ALIASES = dict(zip(('IN','OUT','TOTAL','WEIGHTED_IN','WEIGHTED_OUT','WEIGHTED_TOTAL'), METRICS))
TITLES = dict(zip(METRICS, ('Entrant', 'Sortant', 'Total', 'Entrant pondéré', 'Sortant pondéré', 'Total pondéré')))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_distribution(root, graph):
    folder = root / f'degree_distribution_{graph}'
    require((folder / '_SUCCESS').is_file(), f'Marqueur _SUCCESS absent : {folder}')
    paths = sorted(folder.glob('part-*.csv'))
    require(bool(paths), f'CSV absent : {folder}')
    result = defaultdict(dict)
    for path in paths:
        with path.open(encoding='utf-8-sig', newline='') as handle:
            reader = csv.DictReader(handle)
            fields = set(reader.fieldnames or [])
            if {'metric','degree','nb_utilisateurs'} <= fields:
                key, degree = 'metric','degree'
            elif {'mesure','degre','nb_utilisateurs'} <= fields:
                key, degree = 'mesure','degre'
            else:
                raise ValueError(f'Schema inconnu dans {path}: {reader.fieldnames}')
            for row in reader:
                label = row[key].strip()
                metric = ALIASES.get(label.upper(), label.lower())
                d, count = int(row[degree]), int(row['nb_utilisateurs'])
                require(metric in METRICS and d >= 0 and count > 0,
                        f'Valeur invalide {graph}: {row}')
                require(d not in result[metric], f'Degre duplique {graph}: {metric}, {d}')
                result[metric][d] = count
    n, m, w = EXPECTED[graph]
    require(set(result) == set(METRICS), f'Mesures manquantes {graph}: {set(result)}')
    expected_sums = dict(zip(METRICS, (m, m, 2*m, w, w, 2*w)))
    for metric, counts in result.items():
        require(sum(counts.values()) == n, f'Effectif incorrect {graph}/{metric}')
        require(sum(d*c for d,c in counts.items()) == expected_sums[metric],
                f'Somme des degres incorrecte {graph}/{metric}')
    print(f'{graph.upper()} : 6 distributions valides ; {n} utilisateurs')
    return result


def write_summary(path, graphs):
    with path.open('x', encoding='utf-8-sig', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['graphe','mesure','nb_utilisateurs','nb_degres_nuls','pct_degres_nuls',
                         'degre_max','degre_moyen','somme_degres'])
        for graph, data in graphs.items():
            n = EXPECTED[graph][0]
            for metric in METRICS:
                counts = data[metric]
                zero = counts.get(0,0)
                total = sum(d*c for d,c in counts.items())
                writer.writerow([graph.upper(),metric,n,zero,100*zero/n,max(counts),total/n,total])


def draw(path, graphs, metrics, title):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(2,3,figsize=(16,9), layout='constrained')
    for j, metric in enumerate(metrics):
        ax, tail = axes[0,j], axes[1,j]
        for graph, data in graphs.items():
            n = EXPECTED[graph][0]
            counts = data[metric]
            degrees = sorted(d for d in counts if d > 0)
            freq = [counts[d]/n for d in degrees]
            survival = []
            cumulative = 0
            for d in reversed(degrees):
                cumulative += counts[d]
                survival.append(cumulative/n)
            survival.reverse()
            label = f'{graph.upper()} (zéros : {100*counts.get(0,0)/n:.1f} %)'
            if degrees:
                ax.scatter(degrees, freq, s=8, alpha=.65, label=label)
                # At each observed d, fraction with degree >= d; points avoid implying missing values.
                tail.plot(degrees, survival, marker='.', markersize=2, linewidth=1, label=graph.upper())
        for panel in (ax,tail):
            panel.set_xscale('log'); panel.set_yscale('log')
            panel.set_xlabel('Degré d (> 0)')
            panel.grid(True, which='major', alpha=.25)
        ax.set_title(TITLES[metric]); ax.set_ylabel('P(D = d)'); ax.legend(fontsize=8)
        tail.set_ylabel('P(D ≥ d)'); tail.legend(fontsize=8)
    fig.suptitle(title + '\nFréquence et distribution cumulative complémentaire (CCDF)', fontsize=16)
    fig.savefig(path, dpi=180, bbox_inches='tight')
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parent.parent / 'data/results/stackoverflow',
                        help='Dossier contenant degree_distribution_*')
    parser.add_argument('--output', type=Path, help='Dossier de sortie (par defaut figures/comparative_degrees)')
    args = parser.parse_args()
    output = args.output or args.root / 'figures/comparative_degrees'
    targets = [output / name for name in ('degree_comparison_simple.png',
        'degree_comparison_weighted.png','degree_comparison_summary.csv')]
    require(not any(p.exists() for p in targets), 'Sortie deja existante : utiliser --output pour un autre dossier')
    graphs = {g:read_distribution(args.root,g) for g in EXPECTED}
    output.mkdir(parents=True,exist_ok=True)
    draw(targets[0],graphs,METRICS[:3],'ExpertRank — Comparaison des degrés simples')
    draw(targets[1],graphs,METRICS[3:],'ExpertRank — Comparaison des degrés pondérés')
    write_summary(targets[2],graphs)
    print('===== COMPARAISON DES DEGRES REUSSIE : 24 DISTRIBUTIONS VALIDEES =====')
    for p in targets:
        print(p)

if __name__ == '__main__':
    main()
