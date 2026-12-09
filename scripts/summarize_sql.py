"""ExpertRank - synthese SQL locale, Python 3.11, sans Spark."""
import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

N = 2601977
W = 63497050
TYPES = ('A2Q', 'C2Q', 'C2A')
TOTALS = (17823525, 20268151, 25405374)
COUNTS = dict(zip(('monthly_interactions','quarterly_active_users','active_users_30days','profiles_statistics','user_engagement','user_roles','reciprocity','sessions_summary','top100_sessions_duration','top100_sessions_intensity','daily_interactions','weekly_interactions'), (92,31,2775,8,3,3,4,1,100,100,2775,2775)))

def read(path):
    if not (path/'_SUCCESS').is_file():
        raise ValueError(f'Marqueur _SUCCESS absent : {path}')
    files = sorted(path.glob('part-*.csv'))
    if not files:
        raise ValueError(f'CSV absent : {path}')
    return [r for f in files for r in read_file(f)]

def read_file(path):
    with path.open(encoding='utf-8-sig', newline='') as h:
        return list(csv.DictReader(h))

def write(path, rows):
    with path.open('x', encoding='utf-8-sig', newline='') as h:
        w = csv.DictWriter(h, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, default=Path('data/results/stackoverflow'))
    p.add_argument('--out', type=Path, default=Path('data/results/stackoverflow/sql_synthesis'))
    a=p.parse_args()
    if a.out.exists(): raise ValueError(f'Dossier deja existant : {a.out}')
    checks=[]; sources=[]; data={}
    def check(label, ok):
        if not ok: raise ValueError(f'Controle echoue : {label}')
        checks.append({'controle':label,'statut':'PASS'})
    def total(rows,k): return sum(int(r[k]) for r in rows)
    def close(x,y): return math.isclose(float(x),float(y),rel_tol=1e-6,abs_tol=1e-8)
    for name,count in COUNTS.items():
        path=a.root/'sql_temporal'/name
        data[name]=read(path)
        check(name+' : nombre de lignes',len(data[name])==count)
        sources.append({'module':name,'chemin':str(path.relative_to(a.root)),'marqueur':'_SUCCESS'})
    m=data['monthly_interactions']; d=sorted(data['daily_interactions'],key=lambda r:int(r['jour'])); q=data['quarterly_active_users']; mau=sorted(data['active_users_30days'],key=lambda r:int(r['jour'])); wk=sorted(data['weekly_interactions'],key=lambda r:int(r['jour']))
    for name,rs in [('monthly',m),('daily',d)]:
        check(name+' : totaux par type',tuple(total(rs,k) for k in TYPES)==TOTALS)
        check(name+' : total global',total(rs,'total')==W)
        check(name+' : invariants par ligne',all(all(int(r[k])>=0 for k in TYPES) and sum(int(r[k]) for k in TYPES)==int(r['total']) for r in rs))
    dates=[(date(2008,8,1)+timedelta(days=j)).isoformat() for j in range(2775)]
    for name,rs in [('daily',d),('MAU',mau),('weekly',wk)]:
        check(name+' : calendrier',all(int(r['jour'])==j and r['date']==dates[j] for j,r in enumerate(rs)))
    md=defaultdict(lambda:[0]*4); qd=defaultdict(int)
    for r in d:
        y,mo=map(int,r['date'][:7].split('-')); qd[y,(mo-1)//3+1]+=int(r['total'])
        for j,k in enumerate((*TYPES,'total')): md[r['date'][:7]][j]+=int(r[k])
    check('Concordance jours/mois',len({r['mois'] for r in m})==len(md) and all(md[r['mois']]==[int(r[k]) for k in (*TYPES,'total')] for r in m))
    check('Concordance jours/trimestres',len({(r['annee'],r['trimestre']) for r in q})==len(qd) and all(qd[int(r['annee']),int(r['trimestre'])]==int(r['nb_interactions']) for r in q))
    check('Participants trimestriels',all(max(int(r['nb_emetteurs']),int(r['nb_recepteurs']))<=int(r['nb_participants'])<=min(N,int(r['nb_emetteurs'])+int(r['nb_recepteurs'])) and close(r['interactions_par_emetteur'],int(r['nb_interactions'])/int(r['nb_emetteurs'])) for r in q))
    for j,r in enumerate(wk):
        window=d[max(0,j-6):j+1]
        if any(int(r[k.lower()+'_7j'])!=total(window,k) for k in TYPES) or int(r['total_7j'])!=total(window,'total') or (r['fenetre_complete'].lower()=='true')!=(7 <= j < len(wk)-1):
            raise ValueError(f'Fenetre 7 jours incorrecte : {r["date"]}')
    check('Toutes les fenetres 7 jours',True)
    check('MAU : fenetres et bornes',all((r['fenetre_complete'].lower()=='true')==(30 <= j < len(mau)-1) and 0<=int(r['nb_emetteurs_actifs'])<=2226243 for j,r in enumerate(mau)))
    e=data['user_engagement']; roles=data['user_roles']; s=data['sessions_summary'][0]; stats={r['summary']:r for r in data['profiles_statistics']}
    check('Engagement : effectifs et interactions',total(e,'nb_utilisateurs')==N and total(e,'total_emises')==total(e,'total_recues')==W)
    check('Roles : effectifs',total(roles,'count')==N and len({r['role'] for r in roles})==3)
    er={r['categorie']:r for r in e}; rr={r['role']:int(r['count']) for r in roles}
    emit=rr['EMETTEUR_UNIQUEMENT']+rr['EMETTEUR_RECEPTEUR']
    check('Roles/engagement : emetteurs',emit==2226243 and int(er['SANS_EMISSION']['nb_utilisateurs'])==rr['RECEPTEUR_UNIQUEMENT'] and int(er['MULTI_JOURS']['nb_utilisateurs'])+int(er['OCCASIONNEL']['nb_utilisateurs'])==emit)
    check('Profils : effectifs et moyennes',all(int(stats['count'][k])==N and close(stats['mean'][k],W/N) for k in ('nb_interactions_emises','nb_interactions_recues')))
    check('Sessions : effectifs et moyenne',int(s['nb_sessions'])==37359726 and int(s['nb_utilisateurs'])==emit and int(s['total_interactions'])==W and close(s['moyenne_interactions_session'],W/int(s['nb_sessions'])))
    for name,key,maxkey in [('top100_sessions_duration','duree_session_sec','duree_max_sec'),('top100_sessions_intensity','nb_interactions','max_interactions_session')]:
        rs=data[name]
        check(name+' : invariants',len({(r['user_id'],r['session_id']) for r in rs})==100 and all(int(r['fin_session'])-int(r['debut_session'])==int(r['duree_session_sec'])>=0 and int(r['nb_interactions'])>=1 for r in rs) and max(int(r[key]) for r in rs)==int(s[maxkey]))
    gx=a.root/'graphx_synthesis'; check('GraphX : marqueur valide',(gx/'_VALIDATED').is_file())
    graph={r['graphe'].upper():r for r in read_file(gx/'graphx_comparison.csv')}
    sources.append({'module':'GraphX','chemin':'graphx_synthesis/graphx_comparison.csv','marqueur':'_VALIDATED (dossier)'})
    rec=data['reciprocity']; check('Reciprocite : types',set(r['type_graphe'] for r in rec)==set((*TYPES,'GLOBAL')))
    for r in rec:
        g=r['type_graphe']; gr=graph[g]; arcs=int(r['nb_arcs_sans_boucles']); pairs=int(r['nb_paires']); mutual=int(r['nb_paires_reciproques']); non=int(r['nb_paires_non_reciproques'])
        check(g+' : reciprocite/GraphX',arcs==int(gr['nb_arcs_orientes'])-int(gr['nb_boucles']) and pairs==int(gr['nb_aretes_non_orientees']) and pairs==mutual+non and arcs==2*mutual+non and close(r['reciprocite_pct'],200*mutual/arcs))
    annual=[]
    for y in sorted({r['mois'][:4] for r in m}):
        rs=[r for r in m if r['mois'].startswith(y)]; annual.append({'annee':y,'mois_observes':len(rs),**{k:total(rs,k) for k in (*TYPES,'total')}})
    best=lambda rs,k:max(rs,key=lambda r:int(r[k]))
    indicators={'nb_utilisateurs':N,'nb_interactions':W,'nb_lignes_csv':sum(COUNTS.values()),'nb_controles':len(checks),'annual_activity':annual,'peak_month':best(m,'total'),'peak_quarter_participants':best(q,'nb_participants'),'peak_mau':best([r for r in mau if r['fenetre_complete'].lower()=='true'],'nb_emetteurs_actifs'),'peak_day':best(d,'total'),'peak_week':best([r for r in wk if r['fenetre_complete'].lower()=='true'],'total_7j'),'engagement':e,'roles':roles,'reciprocity':rec,'sessions':s,'profiles_statistics':data['profiles_statistics']}
    multi=int(er['MULTI_JOURS']['total_emises'])/W*100
    full=[r for r in annual if r['mois_observes']==12]; first,last=full[0],full[-1]; growth=100*(last['total']/first['total']-1)
    text=f'''# Synthèse scientifique Spark SQL — ExpertRank

## Périmètre et validation
{N:,} utilisateurs, {W:,} interactions, {len(checks)} contrôles réussis sur les exports locaux et le bilan GraphX.
Les tables Parquet ne sont pas relues ; les tests synthétiques Scala sont une validation séparée.

## Temporalité
Entre {first['annee']} et {last['annee']}, le volume annuel augmente de {growth:.2f} %. Les années 2008 et 2016 sont incomplètes.
Mois maximal : {indicators['peak_month']['mois']} ({indicators['peak_month']['total']} interactions).
Maximum sur 30 jours : {indicators['peak_mau']['nb_emetteurs_actifs']} émetteurs, le {indicators['peak_mau']['date']}.
Maximum sur 7 jours : {indicators['peak_week']['total_7j']} interactions, fenêtre finissant le {indicators['peak_week']['date']}.

## Engagement et sessions
Les utilisateurs multi-jours émettent {multi:.2f} % des interactions. Cette concentration ne démontre pas une rétention future.
Nombre de sessions : {s['nb_sessions']}. Moyenne : {float(s['moyenne_interactions_session']):.2f} interactions par session.
Une session définie par un seuil entre événements ne mesure pas le temps de travail continu.

## Réciprocité
'''+ '\n'.join(f"- {r['type_graphe']} : {float(r['reciprocite_pct']):.4f} % des arcs distincts sans boucles sont réciproques." for r in rec)+'''\nLa réciprocité globale peut réunir des types différents ; elle ne prouve pas une réponse causale ni une conversation suivie.

## Limites
Le MAU est un indicateur glissant des émetteurs, pas de tous les participants. Les fenêtres de 7 jours mesurent les volumes, pas le délai de réponse à une question identifiée. Les caractéristiques ML devront être calculées avant la date de prédiction pour éviter les fuites temporelles.
'''
    a.out.mkdir(parents=True,exist_ok=False)
    write(a.out/'annual_activity.csv',annual); write(a.out/'validation_checks.csv',checks); write(a.out/'sources.csv',sources)
    (a.out/'key_indicators.json').write_text(json.dumps(indicators,ensure_ascii=False,indent=2),encoding='utf-8')
    (a.out/'scientific_summary.md').write_text(text,encoding='utf-8')
    (a.out/'_VALIDATED').touch()
    print(f'{len(checks)}/{len(checks)} controles reussis')
    print(f'Resultats : {a.out.resolve()}')
    print('===== SYNTHESE SQL VALIDEE =====')

if __name__=='__main__':
    try: main()
    except (ValueError,KeyError,OSError,ArithmeticError) as exc: raise SystemExit(f'ERREUR SYNTHESE : {exc}') from exc
