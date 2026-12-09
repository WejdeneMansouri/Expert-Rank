"""ExpertRank - figures SQL locales, sans Spark. Python 3.11 + matplotlib."""
import argparse
import csv
from pathlib import Path
from datetime import date
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
import matplotlib.dates as mdates

COLORS = ['#3268A8', '#CB8430', '#228B80', '#7656A3']
TYPES = ['A2Q', 'C2Q', 'C2A']

def require(ok, message):
    if not ok:
        raise ValueError(message)

def read(path):
    with path.open(encoding='utf-8-sig', newline='') as h:
        return list(csv.DictReader(h))

def spark(path, n):
    require((path/'_SUCCESS').is_file(), f'Export incomplet : {path}')
    rows = [r for f in sorted(path.glob('part-*.csv')) for r in read(f)]
    require(len(rows)==n, f'Effectif incorrect : {path}')
    return rows

def values(rows, key):
    return [float(r[key]) for r in rows]

def fr(x, digits=0):
    return f'{x:,.{digits}f}'.replace(',', ' ').replace('.', ',')

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, default=Path(__file__).resolve().parent.parent/'data/results/stackoverflow')
    p.add_argument('--output', type=Path)
    a=p.parse_args(); root=a.root; synth=root/'sql_synthesis'; raw=root/'sql_temporal'; out=a.output or root/'figures/sql_final'
    require((synth/'_VALIDATED').is_file(), 'Synthese non validee')
    require(not out.exists(), f'Sortie deja existante : {out}. Utiliser --output.')
    checks=read(synth/'validation_checks.csv')
    require(len(checks)==39 and all(r['statut']=='PASS' for r in checks), '39 controles PASS attendus')
    annual=sorted(read(synth/'annual_activity.csv'), key=lambda r:r['annee'])
    monthly=sorted(spark(raw/'monthly_interactions',92),key=lambda r:r['mois'])
    quarterly=sorted(spark(raw/'quarterly_active_users',31),key=lambda r:(int(r['annee']),int(r['trimestre'])))
    mau=sorted(spark(raw/'active_users_30days',2775),key=lambda r:int(r['jour']))
    daily=sorted(spark(raw/'daily_interactions',2775),key=lambda r:int(r['jour']))
    weekly=sorted(spark(raw/'weekly_interactions',2775),key=lambda r:int(r['jour']))
    e0=spark(raw/'user_engagement',3); r0=spark(raw/'user_roles',3); rec0=spark(raw/'reciprocity',4)
    e=[next(r for r in e0 if r['categorie']==k) for k in ('MULTI_JOURS','OCCASIONNEL','SANS_EMISSION')]
    roles=[next(r for r in r0 if r['role']==k) for k in ('EMETTEUR_RECEPTEUR','RECEPTEUR_UNIQUEMENT','EMETTEUR_UNIQUEMENT')]
    rec=[next(r for r in rec0 if r['type_graphe']==k) for k in (*TYPES,'GLOBAL')]
    duration=spark(raw/'top100_sessions_duration',100); intensity=spark(raw/'top100_sessions_intensity',100)
    require(len(annual)==9 and sum(int(r['total']) for r in annual)==63497050,'Bilan annuel invalide')
    require(sum(int(r['total']) for r in monthly)==sum(int(r['total']) for r in daily)==63497050,'Totaux incoherents')
    require(sum(int(r['nb_utilisateurs']) for r in e)==sum(int(r['count']) for r in roles)==2601977,'Effectifs incoherents')
    require(sum(int(r['total_emises']) for r in e)==63497050,'Engagement incoherent')
    mc=[r for r in mau if r['fenetre_complete'].lower()=='true']; wc=[r for r in weekly if r['fenetre_complete'].lower()=='true']
    require(len(mc)==2744 and len(wc)==2767,'Fenêtres complètes incohérentes')
    out.mkdir(parents=True,exist_ok=False); manifest=[]
    def fig(): return plt.subplots(figsize=(10,5.8))
    def finish(f,ax,name,title,note):
        ax.set_title(title,loc='left',fontsize=15,fontweight='bold',pad=18)
        ax.spines[['top','right']].set_visible(False); ax.grid(axis='y',alpha=.22); ax.set_axisbelow(True)
        f.text(.06,.025,note,fontsize=9,color='#475569',wrap=True)
        f.tight_layout(rect=(0,.09,1,1)); f.savefig(out/name,dpi=220,bbox_inches='tight',facecolor='white'); plt.close(f)
        require((out/name).stat().st_size>0,f'Figure vide : {name}'); manifest.append((name,title,note)); print(name)
    def dates(ax):
        ax.xaxis.set_major_locator(mdates.YearLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter('%Y'))
    def fmt(ax,d=0): ax.yaxis.set_major_formatter(FuncFormatter(lambda x,_:fr(x,d)))
    def legend(ax): ax.legend(frameon=False,loc='best')
    def dt(rows): return [date.fromisoformat(r['date']) for r in rows]
    f,ax=fig(); x=[r['annee']+('*' if int(r['mois_observes'])<12 else '') for r in annual]; b=ax.bar(x,[v/1e6 for v in values(annual,'total')],color=[COLORS[1] if '*' in y else COLORS[0] for y in x]); ax.bar_label(b,labels=[fr(v/1e6,2) for v in values(annual,'total')],padding=3,fontsize=9); ax.set_ylim(0,15); ax.set_ylabel('Millions d’interactions'); fmt(ax,1)
    finish(f,ax,'01_activite_annuelle.png','Activité annuelle du réseau','* 2008 et 2016 : années partielles ; ne pas interpréter leurs totaux comme des baisses annuelles.')
    x=[date.fromisoformat(r['mois']+'-01') for r in monthly]
    f,ax=fig()
    for k,c in zip(TYPES,COLORS): ax.plot(x,[v/1e3 for v in values(monthly,k)],label=k,color=c)
    dates(ax); legend(ax); ax.set_ylabel('Milliers d’interactions'); fmt(ax)
    finish(f,ax,'02_interactions_mensuelles.png','Interactions mensuelles par type','Les mois aux extrémités peuvent être partiels. Chaque série compte les événements du type indiqué.')
    f,ax=fig(); ax.stackplot(x,*[[100*float(r[k])/float(r['total']) if float(r['total']) else 0 for r in monthly] for k in TYPES],labels=TYPES,colors=COLORS[:3]); dates(ax); legend(ax); ax.set_ylim(0,100); ax.set_ylabel('Part des interactions (%)')
    finish(f,ax,'03_composition_mensuelle.png','Composition mensuelle des interactions','Proportions calculées sur le volume de chaque mois, et non sur le nombre d’utilisateurs.')
    qx=list(range(len(quarterly))); qlabels=[r['annee']+' T'+r['trimestre'] for r in quarterly]
    def quarters(ax): ax.set_xticks(qx[::4],qlabels[::4],rotation=25,ha='right')
    f,ax=fig()
    for k,label,c in zip(['nb_emetteurs','nb_recepteurs','nb_participants'],['Émetteurs','Récepteurs','Participants distincts'],COLORS): ax.plot(qx,values(quarterly,k),label=label,color=c)
    quarters(ax); fmt(ax); legend(ax); ax.set_ylabel('Utilisateurs')
    finish(f,ax,'04_participants_trimestriels.png','Participants par trimestre','Les participants distincts sont l’union des émetteurs et récepteurs. Trimestres de bordure partiels.')
    f,ax=fig(); ax.plot(dt(mc),values(mc,'nb_emetteurs_actifs'),color=COLORS[0]); dates(ax); fmt(ax); ax.set_ylabel('Émetteurs distincts')
    finish(f,ax,'05_actifs_30jours.png','Utilisateurs actifs sur 30 jours','Fenêtres complètes uniquement ; émetteurs distincts, pas ensemble des participants.')
    f,ax=fig(); ax.plot(qx,values(quarterly,'interactions_par_emetteur'),color=COLORS[2],marker='o',markersize=3); quarters(ax); fmt(ax,1); ax.set_ylabel('Interactions par émetteur')
    finish(f,ax,'06_intensite_trimestrielle.png','Intensité moyenne de participation','Volume trimestriel divisé par les émetteurs distincts ; trimestres de bordure partiels.')
    labels=['Multi-jours','Occasionnels','Sans émission']; f,ax=fig(); b=ax.bar(labels,[100*v/2601977 for v in values(e,'nb_utilisateurs')],color=COLORS[:3]); ax.bar_label(b,labels=[fr(100*v/2601977,2)+' %' for v in values(e,'nb_utilisateurs')],padding=3); ax.set_ylim(0,60); ax.set_ylabel('Part des utilisateurs (%)')
    finish(f,ax,'07_engagement.png','Catégories d’engagement','Multi-jours : émission sur plusieurs jours ; occasionnels : un jour ; sans émission : aucun jour.')
    f,ax=fig(); ix=range(3)
    for shift,label,key,den,c in [(-.18,'Utilisateurs','nb_utilisateurs',2601977,COLORS[0]),(.18,'Interactions émises','total_emises',63497050,COLORS[1])]:
        vv=[100*v/den for v in values(e,key)]; b=ax.bar([i+shift for i in ix],vv,width=.34,label=label,color=c); ax.bar_label(b,labels=[fr(v,2)+' %' for v in vv],padding=3,fontsize=9)
    ax.set_xticks(list(ix),labels); ax.set_ylim(0,115); ax.set_ylabel('Part (%)'); legend(ax)
    finish(f,ax,'08_contribution_engagement.png','Engagement et contribution','Les deux séries ont des dénominateurs différents : utilisateurs et interactions émises.')
    f,ax=fig(); vv=[100*v/2601977 for v in values(roles,'count')]; b=ax.bar(['Émetteur et récepteur','Récepteur uniquement','Émetteur uniquement'],vv,color=COLORS[:3]); ax.bar_label(b,labels=[fr(v,2)+' %' for v in vv],padding=3); ax.set_ylim(0,90); ax.set_ylabel('Part des utilisateurs (%)')
    finish(f,ax,'09_roles.png','Rôles dans le réseau','Rôles observés sur toute la période, et non statuts permanents des utilisateurs.')
    f,ax=fig(); vv=values(rec,'reciprocite_pct'); b=ax.bar([*TYPES,'GLOBAL'],vv,color=COLORS); ax.bar_label(b,labels=[fr(v,3)+' %' for v in vv],padding=3); ax.set_ylim(0,46); ax.set_ylabel('Arcs réciproques (%)')
    finish(f,ax,'10_reciprocite.png','Réciprocité comparative des graphes','Arcs distincts sans boucles ; la réciprocité globale peut combiner plusieurs types de relations.')
    f,ax=fig(); key=lambda r:(r['user_id'],r['session_id']); ds={key(r):r for r in duration}; ins={key(r):r for r in intensity}
    for keys,label,c in [(ds.keys()-ins.keys(),'Top durée seulement',COLORS[0]),(ins.keys()-ds.keys(),'Top intensité seulement',COLORS[1]),(ds.keys()&ins.keys(),'Dans les deux Top 100',COLORS[2])]:
        rs=[(ds.get(k) or ins[k]) for k in sorted(keys)]; ax.scatter([v/3600 for v in values(rs,'duree_session_sec')],values(rs,'nb_interactions'),label=label,color=c,alpha=.75,s=28)
    ax.set_xlabel('Durée de session (heures)'); ax.set_ylabel('Interactions'); legend(ax)
    finish(f,ax,'11_sessions.png','Durée et intensité des sessions extrêmes','Union des deux Top 100, sans doublons ; échantillon extrême non représentatif de toutes les sessions.')
    f,ax=fig(); ax.plot(dt(daily),[v/1000 for v in values(daily,'total')],color=COLORS[0],alpha=.65,label='Volume journalier'); ax.plot(dt(wc),[v/7000 for v in values(wc,'total_7j')],color=COLORS[1],label='Moyenne journalière sur 7 jours'); dates(ax); fmt(ax); legend(ax); ax.set_ylabel('Milliers d’interactions / jour')
    finish(f,ax,'12_activite_journaliere_7jours.png','Activité journalière et tendance sur 7 jours','Sommes glissantes divisées par 7 pour comparer les mêmes unités ; fenêtres complètes uniquement.')
    require(len(manifest)==12,'12 figures attendues')
    with (out/'figures_index.csv').open('x',encoding='utf-8-sig',newline='') as h:
        w=csv.writer(h); w.writerow(['fichier','titre','interpretation']); w.writerows(manifest)
    (out/'_VALIDATED').touch(); print(f'Resultats : {out.resolve()}'); print('===== VISUALISATIONS SQL VALIDEES : 12 FIGURES =====')

if __name__=='__main__':
    try: main()
    except (ValueError,KeyError,OSError,ArithmeticError,StopIteration) as exc:
        raise SystemExit(f'ERREUR VISUALISATIONS : {exc}') from exc
