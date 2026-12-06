"""ExpertRank - synthese GraphX a partir des exports locaux, sans Spark.
Python 3.11, bibliotheque standard + plot_comparative_degrees.py (deja dans scripts).
"""
import argparse
import csv
import math
from pathlib import Path
from decimal import Decimal
from plot_comparative_degrees import EXPECTED, METRICS, read_distribution


def require(ok, message):
    if not ok:
        raise ValueError(message)


def close(a, b):
    return math.isclose(float(a), float(b), rel_tol=1e-8, abs_tol=1e-10)


def rows(path):
    require((path / '_SUCCESS').is_file(), f'Export incomplet : {path}')
    files = sorted(path.glob('part-*.csv'))
    require(files, f'CSV absent : {path}')
    result = []
    for f in files:
        with f.open(encoding='utf-8-sig', newline='') as h:
            result.extend(csv.DictReader(h))
    require(result, f'CSV vide : {path}')
    return result


def one(path):
    data = rows(path)
    require(len(data) == 1, f'Bilan non unique : {path}')
    return data[0]


def i(row, key):
    v = Decimal(row[key])
    require(v.is_finite() and v == int(v), f'Entier invalide : {key}={v}')
    return int(v)


def f(row, key):
    v = float(row[key])
    require(math.isfinite(v), f'Nombre non fini : {key}')
    return v


def yes(row, key):
    require(row[key].lower() == 'true', f'Validation fausse : {key}')


def marker(path):
    require((path / '_VALIDATED').is_file(), f'Marqueur absent : {path}')


def write(path, data):
    with path.open('x', encoding='utf-8-sig', newline='') as h:
        w = csv.DictWriter(h, fieldnames=list(data[0]))
        w.writeheader()
        w.writerows(data)


def synthesize(root):
    overview, degrees, sources = [], [], []
    for g, (n, m, w) in EXPECTED.items():
        def source(label, path, validated=False):
            if validated:
                marker(path.parent)
            sources.append(dict(graphe=g.upper(), module=label, chemin=str(path.relative_to(root)),
                                marqueur='_VALIDATED + _SUCCESS' if validated else '_SUCCESS'))
            return one(path)

        # La distribution contient les six mesures, et verifie N, M et W.
        dist = read_distribution(root, g)
        sources.append(dict(graphe=g.upper(), module='degres/distributions',
                            chemin=f'degree_distribution_{g}', marqueur='_SUCCESS'))
        for metric in METRICS:
            d = dist[metric]
            degrees.append(dict(graphe=g.upper(), mesure=metric, nb_utilisateurs=n,
                                nb_degres_nuls=d.get(0, 0), pct_degres_nuls=100*d.get(0, 0)/n,
                                degre_max=max(d), degre_moyen=sum(k*v for k,v in d.items())/n,
                                somme_degres=sum(k*v for k,v in d.items())))
        prep_path = root / f'edge_preparation_{g}' / 'summary'
        # A2Q ancien : si le bilan de preparation n'existe pas sous ce nom,
        # N/M/W restent verifies par les distributions, et les boucles par triangles.
        if prep_path.exists():
            prep = source('construction', prep_path)
            require((i(prep,'nb_utilisateurs'),i(prep,'nb_aretes_distinctes'),i(prep,'nb_interactions')) == (n,m,w), f'Construction {g}')
            yes(prep,'invariants_valides')
        elif g == 'a2q':
            sources.append(dict(graphe=g.upper(), module='construction N/M/W (controle indirect)',
                                chemin=f'degree_distribution_{g}', marqueur='_SUCCESS'))
        else:
            raise ValueError(f'Bilan preparation absent : {prep_path}')
        cc = source('CC', root/f'connected_components_{g}'/'summary', g!='a2q')
        scc_dir = (root/'strongly_connected_components_a2q_v3_run01' if g=='a2q' else
                   root/f'strongly_connected_components_{g}_v4_run01'/'phase_c_trim4_iter100')
        scc = source('SCC', scc_dir/'summary', g!='a2q')
        tri = source('triangles', root/f'triangle_counting_{g}'/'summary', g!='a2q')
        lpa = source('LPA', root/f'label_propagation_{g}_iter5'/'summary', g!='a2q')
        for record in (cc,scc,tri,lpa):
            require(i(record,'nb_utilisateurs') == n, f'Effectif incorrect {g}')
            if 'type_graphe' in record:
                require(record['type_graphe'].lower()==g, f'Graphe incorrect {g}')
        require(i(scc,'nb_aretes')==m and i(tri,'nb_aretes_orientees')==m, f'Arcs incorrects {g}')
        yes(scc,'validation_exacte'); yes(scc,'labels_minimaux')
        require(i(scc,'nb_composantes_exactes_en_desaccord')==0, f'Desaccord SCC {g}')
        require(i(scc,'nb_composantes')==i(scc,'nb_scc_verification_exacte') and i(scc,'taille_max')==i(scc,'taille_max_verification_exacte'), f'Kosaraju {g}')
        for key in ('nb_utilisateurs_en_desaccord','nb_scc_multicc'):
            if key in scc: require(i(scc,key)==0, f'SCC {g}: {key}')
        if 'coherence_cc' in scc: yes(scc,'coherence_cc')
        for record in (tri,lpa):
            yes(record,'invariants_valides')
            require(i(record,'nb_profils_invalides')==0, f'Profils invalides {g}')
        u=i(tri,'nb_aretes_non_orientees'); t=i(tri,'nb_triangles_uniques')
        loops=i(tri,'nb_boucles_supprimees'); merged=i(tri,'nb_paires_reciproques_fusionnees')
        require(m-loops-merged==u and i(tri,'somme_degres')==2*u and i(tri,'somme_triangles_locaux')==3*t, f'Invariants triangles {g}')
        require(i(tri,'nb_utilisateurs_avec_triangle')+i(tri,'nb_utilisateurs_sans_triangle')==n, f'Effectif triangles {g}')
        require(close(f(tri,'transitivite_globale'),3*t/i(tri,'nb_triplets_centres')), f'Transitivite {g}')
        require(i(lpa,'nb_iterations_demandees')==5 and i(lpa,'nb_aretes_non_orientees')==u and i(lpa,'nb_aretes_intra')+i(lpa,'nb_aretes_inter')==u, f'Invariants LPA {g}')
        require(close(f(lpa,'fraction_aretes_intra'),i(lpa,'nb_aretes_intra')/u), f'Fraction intra {g}')
        require(i(cc,'nb_composantes')<=i(scc,'nb_composantes') and i(scc,'taille_max')<=i(cc,'taille_max'), f'Coherence CC/SCC {g}')
        require(i(cc,'nb_composantes')<=i(lpa,'nb_communautes') and i(lpa,'taille_max')<=i(cc,'taille_max'), f'Coherence CC/LPA {g}')
        for r in (cc,scc,lpa):
            require(close(f(r,'part_plus_grande_pct'),100*i(r,'taille_max')/n), f'Proportion {g}')
        comp_path=root/f'comparison_pagerank_indegree_{g}'/'metrics'
        if g!='a2q': marker(comp_path.parent)
        metrics=rows(comp_path)
        comp={r['indicateur']:r['valeur'] for r in metrics}
        require(len(comp)==len(metrics), f'Metriques dupliquees {g}')
        require(i(comp,'nb_utilisateurs')==n and i(comp,'somme_in_degree')==m, f'Comparaison PR {g}')
        sources.append(dict(graphe=g.upper(),module='comparaison PR/InDegree',chemin=str(comp_path.relative_to(root)),marqueur='_SUCCESS'))
        if g=='a2q':
            pr_dir=root/'pagerank_v4_direct_0.001'
            require((pr_dir/'scores_convergents'/'_SUCCESS').is_file(),'Scores A2Q V4 absents')
            top_path=pr_dir/'top100_scores_convergents'
            # V4 compare ses scores dans le bilan de comparaison valide.
            total=f(comp,'somme_pagerank_v4'); pkey='pearson_degree_v4'; logkey='pearson_log1p_degree_v4'; k10='degree_v4_top10_communs'; k100='degree_v4_top100_communs'
            version='V4 synchrone'
        elif g=='global':
            pr_dir=root/'pagerank_global_v3_direct_0.001'/'run01'/'final_724a21009acb4dccb2f1a8c918ef25d6'
            pr=source('PageRank GLOBAL V3',pr_dir/'summary',True); yes(pr,'convergence')
            require(f(pr,'delta_max_brut')<=f(pr,'tolerance') and i(pr,'nb_scores_invalides')==0, 'Convergence GLOBAL')
            top_path=pr_dir/'top100'; total=f(pr,'somme_pagerank'); version='V3 synchrone reprise'
        else:
            pr=source('PageRank natif',root/f'pagerank_statistics_{g}_direct_0.001'); yes(pr,'invariants_valides')
            require(i(pr,'nb_scores_invalides')==0, f'Scores invalides {g}')
            top_path=root/f'top_pagerank_{g}_direct_0.001'; total=f(pr,'somme_pagerank'); version='GraphX natif'
        if g!='a2q':
            require(i(pr,'nb_utilisateurs')==n and i(pr,'nb_aretes')==m and close(f(pr,'tolerance'),.001) and close(total,f(comp,'somme_pagerank')),f'Bilan PR {g}')
            pkey='pearson_degree_pagerank'; logkey='pearson_log1p_degree_pagerank'; k10='top10_communs'; k100='top100_communs'
        require(close(total,n),f'Normalisation PR {g}')
        top=rows(top_path); require(len(top)==100 and len({i(r,'user_id') for r in top})==100,f'Top PR {g}')
        best=sorted(top,key=lambda r:(-f(r,'pagerank'),i(r,'user_id')))[0]
        sources.append(dict(graphe=g.upper(),module='Top PageRank '+version,chemin=str(top_path.relative_to(root)),marqueur='_SUCCESS'))
        overview.append(dict(graphe=g.upper(),nb_utilisateurs=n,nb_interactions=w,nb_arcs_orientes=m,nb_boucles=loops,nb_aretes_non_orientees=u,
            pagerank_version=version,pagerank_top_user=i(best,'user_id'),pagerank_top_score=f(best,'pagerank'),pearson_pr_indegree=f(comp,pkey),pearson_log1p_pr_indegree=f(comp,logkey),top10_communs=i(comp,k10),top100_communs=i(comp,k100),
            nb_cc=i(cc,'nb_composantes'),cc_max=i(cc,'taille_max'),cc_max_pct=f(cc,'part_plus_grande_pct'),nb_scc=i(scc,'nb_composantes'),scc_max=i(scc,'taille_max'),scc_max_pct=f(scc,'part_plus_grande_pct'),scc_singletons=i(scc,'nb_composantes_singletons'),
            triangles=t,utilisateurs_avec_triangle=i(tri,'nb_utilisateurs_avec_triangle'),clustering_local_moyen=f(tri,'clustering_local_moyen'),transitivite_globale=f(tri,'transitivite_globale'),
            nb_communautes=i(lpa,'nb_communautes'),lpa_max=i(lpa,'taille_max'),lpa_max_pct=f(lpa,'part_plus_grande_pct'),lpa_singletons=i(lpa,'nb_communautes_singletons'),fraction_aretes_intra=f(lpa,'fraction_aretes_intra'),modularite=f(lpa,'modularite'),
            duree_cc_s=f(cc,'duree_totale_s'),duree_triangles_s=f(tri,'duree_totale_s'),duree_lpa_avant_bilan_s=f(lpa,'duree_totale_avant_bilan_s')))
        print(f'{g.upper()} : synthese controlee')
    return overview,degrees,sources


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,default=Path('data/results/stackoverflow'))
    p.add_argument('--out',type=Path,default=Path('data/results/stackoverflow/graphx_synthesis'))
    args=p.parse_args()
    require(not args.out.exists(),f'Dossier deja existant (aucun ecrasement) : {args.out}')
    overview,degrees,sources=synthesize(args.root)
    args.out.mkdir(parents=True,exist_ok=False)
    write(args.out/'graphx_comparison.csv',overview)
    write(args.out/'degree_comparison.csv',degrees)
    write(args.out/'sources.csv',sources)
    (args.out/'_VALIDATED').touch()
    for r in overview:
        print(f"{r['graphe']:6} N={r['nb_utilisateurs']:>8} CC={r['nb_cc']:>7} SCC={r['nb_scc']:>8} triangles={r['triangles']:>9} LPA={r['nb_communautes']:>6}")
    print(f'Resultats : {args.out.resolve()}')
    print('===== SYNTHESE GRAPHX VALIDEE =====')


if __name__=='__main__':
    try:
        main()
    except (ValueError,KeyError,OSError,ArithmeticError) as exc:
        raise SystemExit(f'ERREUR SYNTHESE : {exc}') from exc
