"""ExpertRank - visualisations des bilans GraphX valides, sans Spark.
Execution : python scripts/plot_graphx_synthesis.py
Dependance : matplotlib (deja utilise pour les distributions de degres).
"""
import argparse
import csv
import math
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
from plot_comparative_degrees import EXPECTED, METRICS, read_distribution, draw

GRAPHS = tuple(g.upper() for g in EXPECTED)
COLORS = ['#3268A8', '#CB8430', '#228B80', '#7656A3']


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def read_csv(path):
    with path.open(encoding='utf-8-sig', newline='') as h:
        return list(csv.DictReader(h))


def spark_one(path):
    require((path/'_SUCCESS').is_file(), f'Export incomplet : {path}')
    rows = [r for p in sorted(path.glob('part-*.csv')) for r in read_csv(p)]
    require(len(rows)==1, f'Bilan absent ou non unique : {path}')
    return rows[0]


def number(row, key):
    v = float(row[key])
    require(math.isfinite(v), f'Valeur non finie : {key}')
    return v


def integer(row, key):
    v = number(row, key)
    require(v >= 0 and v.is_integer(), f'Entier invalide : {key}')
    return int(v)


def fr(v, digits=0):
    return f'{v:,.{digits}f}'.replace(',', ' ').replace('.', ',')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parent.parent/'data/results/stackoverflow')
    parser.add_argument('--output', type=Path)
    args=parser.parse_args()
    root=args.root
    synth=root/'graphx_synthesis'
    out=args.output or root/'figures/graphx_final'
    require((synth/'_VALIDATED').is_file(), 'Synthese non validee')
    require(not out.exists(), f'Sortie deja existante : {out}. Choisir --output pour une nouvelle sortie.')
    records=read_csv(synth/'graphx_comparison.csv')
    require(len(records)==4 and {r['graphe'] for r in records}==set(GRAPHS), 'Quatre graphes attendus')
    lookup={r['graphe']:r for r in records}
    data=[lookup[g] for g in GRAPHS]
    degrees=read_csv(synth/'degree_comparison.csv')
    require(len(degrees)==24 and {(r['graphe'],r['mesure']) for r in degrees}=={(g,m) for g in GRAPHS for m in METRICS}, '24 distributions attendues')
    by_degree={(r['graphe'],r['mesure']):r for r in degrees}
    reductions=[]
    for g,r in zip(GRAPHS,data):
        n,m,w=EXPECTED[g.lower()]
        require(tuple(integer(r,k) for k in ('nb_utilisateurs','nb_arcs_orientes','nb_interactions'))==(n,m,w), f'Dimensions invalides : {g}')
        if g=='A2Q':
            base=root/'strongly_connected_components_a2q_v3_run01'
            trim=spark_one(base/'reduction_summary')
            pivot=spark_one(base/'pivot_summary')
        else:
            base=root/f'strongly_connected_components_{g.lower()}_v4_run01'
            require((base/'phase_a_trim4'/'_VALIDATED').is_file(), f'Trim non valide : {g}')
            require((base/'phase_b_trim4_iter100'/'_PHASE_B_COMPLETE').is_file(), f'Phase B incomplete : {g}')
            require((base/'phase_c_trim4_iter100'/'_VALIDATED').is_file(), f'SCC non valide : {g}')
            trim=spark_one(base/'phase_a_trim4'/'reduction_summary')
            pivot=spark_one(base/'phase_b_trim4_iter100'/'phase_b_summary')
        core=integer(trim,'core_edges'); residual=integer(pivot,'residual_edges')
        require(0<=residual<=core<=m, f'Reduction incoherente : {g}')
        reductions.append((m,core,residual))
    distributions={g:read_distribution(root,g) for g in EXPECTED}
    for g,d in distributions.items():
        for metric,counts in d.items():
            r=by_degree[(g.upper(),metric)]
            require(integer(r,'nb_degres_nuls')==counts.get(0,0) and integer(r,'somme_degres')==sum(k*v for k,v in counts.items()), f'Distribution incoherente : {g}/{metric}')
    out.mkdir(parents=True,exist_ok=False)
    manifest=[]
    def finish(fig,ax,name,title,note):
        ax.set_title(title,loc='left',fontsize=15,fontweight='bold',pad=18)
        ax.spines[['top','right']].set_visible(False)
        ax.grid(axis='y',alpha=.22); ax.set_axisbelow(True)
        fig.text(.06,.025,note,fontsize=9,color='#475569',wrap=True)
        fig.tight_layout(rect=(0,.07,1,1))
        fig.savefig(out/name,dpi=220,bbox_inches='tight',facecolor='white')
        plt.close(fig); manifest.append((name,title,note)); print(name)
    def vals(key,scale=1):
        return [number(r,key)*scale for r in data]
    def bars(name,title,series,ylabel,note,fmt=0,log=False,limits=None):
        fig,ax=plt.subplots(figsize=(10,5.8))
        width=.76/len(series)
        for j,(label,values) in enumerate(series):
            xs=[i+(j-(len(series)-1)/2)*width for i in range(4)]
            b=ax.bar(xs,values,width=width*.92,label=label,color=COLORS if len(series)==1 else COLORS[j])
            ax.bar_label(b,labels=[fr(v,fmt) for v in values],padding=3,fontsize=9)
        ax.set_xticks(range(4),GRAPHS); ax.set_ylabel(ylabel)
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v,_:fr(v,0 if fmt==0 else min(fmt,2))))
        if log: ax.set_yscale('log')
        if limits: ax.set_ylim(*limits)
        elif not log:
            low=min(v for _,vs in series for v in vs); high=max(v for _,vs in series for v in vs)
            ax.set_ylim(min(0,low*1.2),max(high*1.2,.01))
        else: ax.margins(y=.18)
        if len(series)>1: ax.legend(loc='upper left',frameon=False,ncol=min(3,len(series)))
        finish(fig,ax,name,title,note)
    bars('01_dimensions.png','Dimensions des réseaux', [('Utilisateurs',vals('nb_utilisateurs',1e-6)),('Arcs distincts',vals('nb_arcs_orientes',1e-6)),('Interactions',vals('nb_interactions',1e-6))], 'Millions','Interactions originales ; arcs orientés agrégés par couple source-destination.',2)
    bars('02_degres_moyens.png','Degrés moyens simples et pondérés',[(label,[number(by_degree[(g,m)],'degre_moyen') for g in GRAPHS]) for label,m in [('Total simple','total_degree'),('Total pondéré','weighted_total_degree')]],'Degré moyen','Les boucles sont conservées ; le degré total est la somme des degrés entrant et sortant.',2)
    bars('03_degres_nuls.png','Utilisateurs de degré nul',[(label,[number(by_degree[(g,m)],'pct_degres_nuls') for g in GRAPHS]) for label,m in [('Entrant','in_degree'),('Sortant','out_degree')]],'% des utilisateurs','Degrés simples orientés ; chaque graphe a son propre ensemble de sommets.',2,limits=(0,70))
    for name,metrics,title in [('04_distributions_simples.png',METRICS[:3],'Distributions des degrés simples'),('05_distributions_ponderees.png',METRICS[3:],'Distributions des degrés pondérés')]:
        draw(out/name,distributions,metrics,'ExpertRank — '+title)
        manifest.append((name,title,'Fréquences et CCDF log-log ; zéros indiqués dans les légendes.')); print(name)
    bars('06_pagerank_correlation.png','PageRank et degré entrant', [('Pearson',vals('pearson_pr_indegree')),('Pearson avec log1p du degré',vals('pearson_log1p_pr_indegree'))],'Corrélation','Corrélations issues des bilans de comparaison ; centralité structurelle, pas expertise vérifiée.',3,limits=(-1,1.15))
    bars('07_pagerank_top_communs.png','Recouvrement PageRank / InDegree',[('Top 10',vals('top10_communs')),('Top 100',vals('top100_communs'))],'Utilisateurs communs','Les deux séries sont des effectifs, avec des maxima respectifs de 10 et 100.',0,limits=(0,115))
    bars('08_connexite_geante.png','Taille relative des composantes géantes',[('CC',vals('cc_max_pct')),('SCC',vals('scc_max_pct'))],'% des utilisateurs','CC : orientation ignorée. SCC : accessibilité mutuelle par chemins orientés.',2,limits=(0,118))
    bars('09_nombre_composantes.png','Nombre de composantes connexes et fortement connexes',[('CC',vals('nb_cc')),('SCC',vals('nb_scc'))],'Nombre (échelle logarithmique)','Les SCC ont été vérifiées indépendamment avec Kosaraju.',0,log=True)
    bars('10_triangles.png','Nombre de triangles uniques',[('Triangles',vals('triangles',1e-6))],'Millions de triangles','Projection simple non orientée, sans boucles ni doublons.',2)
    bars('11_clustering.png','Cohésion locale et transitivité globale',[('Clustering local moyen',vals('clustering_local_moyen',100)),('Transitivité globale',vals('transitivite_globale',100))],'%','Moyenne des coefficients locaux et proportion globale de triplets fermés : deux mesures distinctes.',3)
    bars('12_communautes.png','Taille relative de la communauté dominante',[('Communauté dominante',vals('lpa_max_pct'))],'% des utilisateurs','Label Propagation : cinq itérations, sans garantie de convergence.',2,limits=(0,115))
    bars('13_modularite.png','Modularité des partitions Label Propagation',[('Modularité',vals('modularite'))],'Modularité Q','Valeurs proches de zéro : séparation communautaire limitée pour les partitions obtenues.',6)
    bars('14_reduction_scc.png','Réduction des arcs avant SCC natif résiduel',[(label,[100*t[j]/t[0] for t in reductions]) for j,label in [(0,'Original'),(1,'Après Trim'),(2,'Résidu')]],'% des arcs originaux (échelle logarithmique)','Les arcs retirés ont été traités dans Trim/Pregel ; réduction de taille, pas mesure de gain de temps.',4,log=True)
    with (out/'figures_index.csv').open('x',encoding='utf-8-sig',newline='') as h:
        w=csv.writer(h); w.writerow(['fichier','titre','interpretation']); w.writerows(manifest)
    (out/'_VALIDATED').touch()
    print(f'Resultats : {out.resolve()}')
    print(f'===== VISUALISATIONS GRAPHX VALIDEES : {len(manifest)} FIGURES =====')


if __name__=='__main__':
    try:
        main()
    except (ValueError,KeyError,OSError,ArithmeticError) as exc:
        raise SystemExit(f'ERREUR VISUALISATIONS : {exc}') from exc
