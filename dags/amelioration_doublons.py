"""Détection, validation et réconciliation des doublons.

Validation automatique : une paire d'identités au nom identique (similarité 1,0) et à
la même CSP est confirmée. Les données ne contiennent aucune date : impossible de savoir
quelle adresse est la plus récente. La référence est donc le tuple le plus complet ;
à égalité, le choix est arbitraire et documenté : Évry, ce qui conserve à chaque ville
le plus de fiches complètes.

Validation humaine : dans ameliore/paires_a_valider_doublons.csv, modifier Decision
(Confirme / Rejete / À valider) et, pour un conflit de valeurs, Reference =
Table|Identifiant du tuple à privilégier, puis relancer. Une décision humaine remplace
la décision automatique ; elle est conservée seulement si les données de la paire sont
inchangées. Les sources restent intactes. Les rues sont signalées, jamais fusionnées ici.

Réconciliation : les copies data/ameliore/Population_Paris.csv et Population_Evry.csv
gardent exactement le schéma des sources. Un groupe fusionné n'y garde que son tuple de
référence, complété des valeurs réconciliées ; les autres tuples du groupe sont retirés.
Chaque fusion est tracée dans data/ameliore/journal_reconciliation.csv.

Étapes : verifier_sources -> detecter_paires -> valider_doublons -> reconcilier_tuples
         -> controler_schema -> ecrire_copies -> journaliser -> ecrire_bilan
"""
from datetime import datetime
import csv
import hashlib
import json
import os
import unicodedata
from collections import defaultdict

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession

DATA_DIR = '/opt/airflow/dags/data'
AMELIORE_DIR = os.path.join(DATA_DIR, 'ameliore')
PAIRES = os.path.join(AMELIORE_DIR, 'paires_a_valider_doublons.csv')
JOURNAL = os.path.join(AMELIORE_DIR, 'journal_reconciliation.csv')
BILAN = os.path.join(DATA_DIR, 'output', 'audit_results', 'amelioration', 'bilan_doublons.csv')
SEUIL = 0.85
TABLES = ('Consommation_Paris', 'Consommation_Evry', 'Population_Paris', 'Population_Evry')
POP_TABLES = TABLES[2:]
VOIES = [('R','RUE'), ('BD','BOULEVARD'), ('BLD','BOULEVARD'), ('AV','AVENUE'),
         ('ALL','ALLEE'), ('SQ','SQUARE'), ('PL','PLACE'), ('IMP','IMPASSE'), ('CH','CHEMIN')]
COLONNES_PAIRES = ['Type','Table_1','Identifiant_1','Valeur_1','Table_2','Identifiant_2',
                   'Valeur_2','Similarite','Meme_CSP','Adresse_1','Adresse_2','Decision',
                   'Reference','CSP_1','CSP_2','Empreinte']
COLONNES_JOURNAL = ['Groupe','Statut','Motif','ID_Personne_final','Reference','Sources']


def chemin_courant(table):
    copie = os.path.join(AMELIORE_DIR, table + '.csv')
    return copie if os.path.isfile(copie) else os.path.join(DATA_DIR, table + '.csv')


def chemin_brut(table):
    return os.path.join(DATA_DIR, table + '.csv')


def ecrire_csv(chemin, colonnes, lignes, separateur=';'):
    os.makedirs(os.path.dirname(chemin), exist_ok=True)
    temp = chemin + '.tmp'
    with open(temp, 'w', encoding='utf-8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=colonnes, delimiter=separateur)
        writer.writeheader()
        writer.writerows(lignes)
    os.replace(temp, chemin)


def lire_csv(chemin):
    with open(chemin, encoding='utf-8-sig', newline='') as f:
        entete = f.readline()
        f.seek(0)
        sep = ';' if entete.count(';') > entete.count(',') else ','
        reader = csv.DictReader(f, delimiter=sep)
        if not reader.fieldnames:
            raise ValueError(f'CSV vide : {chemin}')
        reader.fieldnames = ['Prénom' if c.strip() == 'Prenom' else c.strip() for c in reader.fieldnames]
        return list(reader)


def lire(spark, vue, chemin):
    with open(chemin, encoding='utf-8-sig') as f:
        entete = f.readline()
    sep = ';' if entete.count(';') > entete.count(',') else ','
    df = spark.read.option('header', True).option('sep', sep).option('inferSchema', False).csv(chemin)
    for ancien in df.columns:
        nouveau = ancien.lstrip('\ufeff').strip()
        if nouveau == 'Prenom':
            nouveau = 'Prénom'
        if nouveau != ancien:
            df = df.withColumnRenamed(ancien, nouveau)
    df.createOrReplaceTempView(vue)


def normaliser(colonne, voie=False):
    x = (f"TRIM(REGEXP_REPLACE(TRANSLATE(UPPER(TRIM({colonne})), "
         "'ÀÂÄÁÇÉÈÊËÎÏÍÔÖÓÙÛÜÚŸ', 'AAAACEEEEIIIOOOUUUUY'), '[^A-Z0-9]+', ' '))")
    if voie:
        for court, long in VOIES:
            x = f"REGEXP_REPLACE({x}, '^{court} ', '{long} ')"
    return x


def similarite(a, b):
    return f'1.0 - LEVENSHTEIN({a}, {b}) / NULLIF(GREATEST(LENGTH({a}), LENGTH({b})), 0)'


def empreinte(obj):
    return hashlib.sha256(json.dumps(obj, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def manifeste():
    chemins = [chemin_courant(t) for t in TABLES] + [chemin_brut(t) for t in TABLES] + [chemin_brut('Correspondance_CSP')]
    return {p: hashlib.sha256(open_bytes(p)).hexdigest() for p in sorted(set(chemins))}


def open_bytes(p):
    with open(p, 'rb') as f:
        return f.read()


def texte(v):
    v = str(v or '').strip()
    return '' if v.lower() in ('nan','null','none') else v


def cle_texte(v):
    return ' '.join(''.join(c for c in unicodedata.normalize('NFKD', texte(v).upper())
                           if not unicodedata.combining(c)).split())


def charger_population():
    correspondance = {}
    for r in lire_csv(chemin_brut('Correspondance_CSP')):
        k, v = cle_texte(r['Libelle']), texte(r['ID_CSP'])
        if not k or not v or (k in correspondance and correspondance[k] != v):
            raise ValueError('Correspondance CSP vide ou ambiguë')
        correspondance[k] = v
    personnes = {}
    for table in POP_TABLES:
        for r in lire_csv(chemin_courant(table)):
            if not {'ID_Personne','Nom','Prénom','Adresse','CSP'} <= r.keys():
                raise ValueError(f'Colonnes population manquantes : {table}')
            ident = texte(r['ID_Personne'])
            k = (table, ident)
            if not ident or '|' in ident or k in personnes:
                raise ValueError(f'Identifiant vide, ambigu ou répété : {k}')
            p = {c: texte(r[c]) for c in ('Nom','Prénom','Adresse','CSP')}
            p['CSP'] = correspondance.get(cle_texte(p['CSP']), p['CSP'])
            personnes[k] = p
    return personnes


def cle_paire(p):
    return tuple(p[c] for c in ('Type','Table_1','Identifiant_1','Valeur_1','Table_2','Identifiant_2','Valeur_2'))


def reference_auto(p, personnes):
    """Tuple le plus complet de la paire ; à égalité, Évry (choix arbitraire, sans date)."""
    candidats = [(p['Table_1'], p['Identifiant_1']), (p['Table_2'], p['Identifiant_2'])]
    def rang(k):
        return (-sum(bool(v) for v in personnes[k].values()), k[0] != 'Population_Evry', k)
    return '|'.join(min(candidats, key=rang))


def decision(v):
    v = cle_texte(v)
    if v in ('CONFIRME','CONFIRMEE'): return 'Confirme'
    if v in ('REJETE','REJETEE'): return 'Rejete'
    if v in ('A VALIDER',''): return 'À valider'
    raise ValueError(f'Décision inconnue : {v}')


def detecter_paires():
    sources = manifeste()
    personnes = charger_population()
    anciens = {}
    if os.path.isfile(PAIRES):
        for p in lire_csv(PAIRES):
            if p.get('Empreinte'):
                anciens[cle_paire(p)] = p
    paires = []
    avant = 0
    spark = SparkSession.builder.appName('DQ_Amelioration_Doublons').master('local[2]').getOrCreate()
    try:
        # Méthode de l'audit : mêmes blocs, identifiants de lignes indépendants des ID métier.
        for table in TABLES:
            lire(spark, 'Source', chemin_brut(table))
            if table.startswith('Consommation'):
                valeurs = 'SELECT DISTINCT Code_Postal AS bloc, Nom_Rue AS valeur FROM Source WHERE Code_Postal IS NOT NULL AND Nom_Rue IS NOT NULL'
            else:
                valeurs = "SELECT Adresse AS bloc, CONCAT_WS(' ', Nom, `Prénom`) AS valeur FROM Source WHERE Adresse IS NOT NULL AND Nom IS NOT NULL AND `Prénom` IS NOT NULL"
            avant += spark.sql(f'''WITH V AS (SELECT bloc, valeur, ROW_NUMBER() OVER (ORDER BY bloc,valeur) AS rn FROM ({valeurs}))
                SELECT COUNT(*) AS n FROM V g JOIN V d ON g.bloc=d.bloc AND g.rn<d.rn
                WHERE {similarite('g.valeur','d.valeur')} > {SEUIL}''').first()['n']
        # On garde les variantes brutes, même si leur forme normalisée est identique.
        for table in TABLES[:2]:
            lire(spark, 'Source', chemin_courant(table))
            rows = spark.sql(f'''WITH R AS (SELECT DISTINCT Nom_Rue AS brut, {normaliser('Nom_Rue', True)} AS norm FROM Source WHERE TRIM(Nom_Rue) <> '')
                SELECT g.brut AS a, d.brut AS b, ROUND({similarite('g.norm','d.norm')},3) AS score
                FROM R g JOIN R d ON g.brut < d.brut WHERE {similarite('g.norm','d.norm')} > {SEUIL}''').collect()
            for r in rows:
                paires.append(dict(Type='Rue', Table_1=table, Valeur_1=r.a, Table_2=table, Valeur_2=r.b, Similarite=r.score))
        # Population issue des mêmes fichiers que la réconciliation ; CSP déjà harmonisées.
        donnees = [(t,i,p['Nom'],p['Prénom'],p['CSP'],p['Adresse']) for (t,i),p in personnes.items()]
        spark.createDataFrame(donnees, 'table_source string, id string, nom string, prenom string, csp string, adresse string').createOrReplaceTempView('Personnes')
        norm = normaliser("CONCAT_WS(' ', nom, prenom)")
        rows = spark.sql(f'''WITH I AS (SELECT *, {norm} AS identite FROM Personnes WHERE nom <> '' AND prenom <> '')
            SELECT g.table_source AS t1,g.id AS i1,d.table_source AS t2,d.id AS i2,
                   ROUND({similarite('g.identite','d.identite')},3) AS score
            FROM I g JOIN I d ON (g.table_source < d.table_source OR (g.table_source = d.table_source AND g.id < d.id))
            WHERE {similarite('g.identite','d.identite')} > {SEUIL}''').collect()
        for r in rows:
            a,b = personnes[(r.t1,r.i1)], personnes[(r.t2,r.i2)]
            meme = 'Inconnu' if not a['CSP'] or not b['CSP'] else ('Oui' if a['CSP'] == b['CSP'] else 'Non')
            paires.append(dict(Type='Identité', Table_1=r.t1, Identifiant_1=r.i1, Valeur_1=a['Nom']+' '+a['Prénom'],
                               Table_2=r.t2, Identifiant_2=r.i2, Valeur_2=b['Nom']+' '+b['Prénom'], Similarite=r.score,
                               Meme_CSP=meme, Adresse_1=a['Adresse'], Adresse_2=b['Adresse'], CSP_1=a['CSP'], CSP_2=b['CSP'],
                               Empreinte=empreinte([a,b])))
    finally:
        spark.stop()
    if manifeste() != sources:
        raise RuntimeError('Les sources ont changé pendant la détection : relancer le DAG.')
    automatiques = 0
    for p in paires:
        for c in COLONNES_PAIRES:
            p.setdefault(c, '')
        p['Empreinte'] = p['Empreinte'] or empreinte(cle_paire(p))
        ancien = anciens.get(cle_paire(p), {})
        regle_auto = p['Type'] == 'Identité' and p['Meme_CSP'] == 'Oui' and float(p['Similarite']) >= 1.0
        if ancien.get('Empreinte') == p['Empreinte'] and decision(ancien.get('Decision')) != 'À valider':
            # Décision déjà prise (humaine ou automatique) sur des données inchangées.
            p['Decision'] = decision(ancien.get('Decision'))
            p['Reference'] = texte(ancien.get('Reference'))
        elif regle_auto:
            # Même nom et même CSP : confirmée automatiquement, référence = tuple le plus complet.
            p['Decision'] = 'Confirme'
            p['Reference'] = reference_auto(p, personnes)
        else:
            p['Decision'] = 'À valider'
        if regle_auto and p['Decision'] == 'Confirme' and p['Reference'] == reference_auto(p, personnes):
            automatiques += 1
    # Paires déjà fusionnées lors d'un lancement précédent (une des deux personnes n'est plus
    # dans les copies) : conservées telles quelles, pour ne perdre aucune décision.
    actuelles = {cle_paire(p) for p in paires}
    for cle, ancien in anciens.items():
        a, b = (ancien['Table_1'], ancien['Identifiant_1']), (ancien['Table_2'], ancien['Identifiant_2'])
        if cle not in actuelles and ancien.get('Type') == 'Identité' and (a not in personnes or b not in personnes):
            paires.append({c: ancien.get(c, '') for c in COLONNES_PAIRES})
    paires.sort(key=cle_paire)
    ecrire_csv(PAIRES, COLONNES_PAIRES, paires)
    print(f'{len(paires)} paires candidates ; audit initial : {avant}')
    return {'avant': avant, 'apres': len(paires), 'meme_csp': sum(p['Meme_CSP']=='Oui' for p in paires),
            'automatiques': automatiques, 'sources': sources}


def valider_doublons(**context):
    info = context['ti'].xcom_pull(task_ids='detecter_paires')
    if manifeste() != info['sources']:
        raise RuntimeError('Sources modifiées depuis la détection : relancer.')
    personnes = charger_population()
    paires = lire_csv(PAIRES)
    for p in paires:
        p['Decision'] = decision(p['Decision'])
        if p['Type'] == 'Identité':
            a,b = (p['Table_1'],p['Identifiant_1']), (p['Table_2'],p['Identifiant_2'])
            if a not in personnes or b not in personnes:
                continue  # Paire déjà fusionnée lors d'un lancement précédent.
            if p['Empreinte'] != empreinte([personnes[a],personnes[b]]):
                raise ValueError('Paire obsolète ou modifiée : relancer la détection.')
            if p['Reference'] and p['Reference'] not in ('|'.join(a),'|'.join(b)):
                raise ValueError('Reference doit désigner un des deux tuples de la paire.')
    print('Paires confirmées :', sum(p['Decision']=='Confirme' for p in paires))
    return paires


def reconcilier(personnes, paires):
    # Composantes connexes des seules paires confirmées.
    parent = {k:k for k in personnes}
    def racine(k):
        while parent[k] != k:
            parent[k] = parent[parent[k]]
            k = parent[k]
        return k
    liens = []
    for p in paires:
        if p['Type'] != 'Identité': continue
        a,b = (p['Table_1'],p['Identifiant_1']), (p['Table_2'],p['Identifiant_2'])
        if a not in personnes or b not in personnes: continue  # Déjà fusionnée.
        liens.append((a,b,p))
        if p['Decision'] == 'Confirme':
            parent[racine(b)] = racine(a)
    groupes = defaultdict(list)
    for k in personnes: groupes[racine(k)].append(k)
    sortie, journal = [], []
    stats = dict(tuples_avant=len(personnes), tuples_apres=0, groupes_fusionnes=0, groupes_bloques=0,
                 confirmees=sum(p['Decision']=='Confirme' for _,_,p in liens), confirmees_traitees=0,
                 rejetees=sum(p['Decision']=='Rejete' for _,_,p in liens),
                 en_attente=sum(p['Decision']=='À valider' for _,_,p in liens))
    def exporter(membres, valeurs, garde):
        # garde : tuple conservé dans sa table d'origine ; les autres membres sont retirés.
        sources = ['|'.join(k) for k in sorted(membres)]
        uid = 'U_' + empreinte(sources)[:24]
        sortie.append(dict(ID_Personne=uid, **valeurs, Identifiants_sources=json.dumps(sources, ensure_ascii=False),
                           Garde='|'.join(garde), Fusion=len(membres) > 1))
        return uid
    for membres in sorted(groupes.values(), key=lambda g: sorted(g)):
        membres = sorted(membres)
        if len(membres)==1:
            exporter(membres, personnes[membres[0]], membres[0])
            continue
        ensemble = set(membres)
        internes = [p for a,b,p in liens if a in ensemble and b in ensemble]
        confirmes = [p for p in internes if p['Decision']=='Confirme']
        refs = {p['Reference'] for p in confirmes if p['Reference']}
        ref = next(iter(refs)) if len(refs)==1 else ''
        ref_key = next((k for k in membres if '|'.join(k)==ref), None)
        motif = ''
        if any(p['Decision']=='Rejete' for p in internes):
            motif = 'Contradiction : paire rejetée dans le groupe confirmé'
        elif any(p['Decision']=='À valider' for p in internes):
            motif = 'Paire interne encore à valider'
        elif len(refs)>1:
            motif = 'Références contradictoires dans le groupe'
        valeurs = {}
        # Référence explicite pour arbitrer les conflits ; sinon tuple le plus complet.
        pref = ref_key or min(membres, key=lambda k: (-sum(bool(v) for v in personnes[k].values()),k))
        for champ in ('Nom','Prénom','Adresse','CSP'):
            presents = [personnes[k][champ] for k in membres if personnes[k][champ]]
            distincts = {cle_texte(v) for v in presents}
            if len(distincts)>1 and (not ref_key or not personnes[ref_key][champ]):
                motif = motif or f'Conflit sur {champ} : référence explicite nécessaire'
            valeurs[champ] = personnes[pref][champ] or (presents[0] if presents else '')
        sources = json.dumps(['|'.join(k) for k in membres], ensure_ascii=False)
        groupe = 'G_' + empreinte(sources)[:24]
        if motif:
            stats['groupes_bloques'] += 1
            for k in membres: exporter([k], personnes[k], k)
            journal.append(dict(Groupe=groupe, Statut='Bloqué', Motif=motif, ID_Personne_final='', Reference=ref, Sources=sources))
        else:
            uid = exporter(membres, valeurs, pref)
            stats['groupes_fusionnes'] += 1
            stats['confirmees_traitees'] += len(confirmes)
            journal.append(dict(Groupe=groupe, Statut='Fusionné', Motif='Paires confirmées ; valeurs complémentaires et arbitrage explicite des conflits',
                                ID_Personne_final=uid, Reference='|'.join(pref), Sources=sources))
    stats['tuples_apres'] = len(sortie)
    stats['tuples_elimines'] = len(personnes)-len(sortie)
    assert sum(len(json.loads(r['Identifiants_sources'])) for r in sortie)==len(personnes)
    return sortie,journal,stats


def reconcilier_tuples(**context):
    info = context['ti'].xcom_pull(task_ids='detecter_paires')
    if manifeste() != info['sources']:
        raise RuntimeError('Sources modifiées depuis la détection : relancer.')
    personnes = charger_population()
    paires = context['ti'].xcom_pull(task_ids='valider_doublons')
    sortie,journal,stats = reconcilier(personnes,paires)
    if manifeste() != info['sources']:
        raise RuntimeError('Sources modifiées pendant la réconciliation : relancer.')
    # Petit jeu de données du projet ; résultats transmis à la tâche d'export.
    return dict(population=sortie,journal=journal,stats=stats)


def verifier_sources():
    """Les sources de population et la correspondance CSP existent, avec leurs colonnes."""
    for table in POP_TABLES + ('Correspondance_CSP',):
        chemin = chemin_brut(table)
        if not os.path.isfile(chemin):
            raise FileNotFoundError(chemin)
    for table in POP_TABLES:
        colonnes = set(lire_csv(chemin_courant(table))[0].keys()) if lire_csv(chemin_courant(table)) else set()
        manquantes = {'ID_Personne', 'Nom', 'Prénom', 'Adresse', 'CSP'} - colonnes
        if manquantes:
            raise ValueError(f'Colonnes absentes de {table} : {manquantes}')


def entete_brut(chemin):
    """En-tête exact du fichier (ordre et noms des colonnes de la source)."""
    with open(chemin, encoding='utf-8-sig', newline='') as f:
        entete = f.readline()
    sep = ';' if entete.count(';') > entete.count(',') else ','
    return [c.strip() for c in next(csv.reader([entete], delimiter=sep))]


def construire_copies(population):
    """Copies de Population_Paris et Population_Evry sans les doublons fusionnés.

    Même schéma que les sources : chaque table garde ses colonnes ; un groupe fusionné
    ne garde que son tuple de référence, complété des valeurs réconciliées.
    """
    gardes = {r['Garde']: r for r in population}
    copies = {}
    for table in POP_TABLES:
        colonnes = entete_brut(chemin_courant(table))
        lignes = []
        for r in lire_csv(chemin_courant(table)):
            ligne = gardes.get(f"{table}|{texte(r['ID_Personne'])}")
            if ligne is None:
                continue  # Tuple fusionné dans un autre : retiré de sa table.
            if ligne['Fusion']:
                r = dict(r, **{c: ligne[c] for c in ('Nom', 'Prénom', 'Adresse', 'CSP')})
            lignes.append([r.get(c, r.get('Prénom') if c == 'Prenom' else '') or '' for c in colonnes])
        copies[table] = [colonnes, lignes]
    return copies


def controler_schema(**context):
    """Même colonnes que les sources ; lignes = lignes lues - tuples éliminés."""
    r = context['ti'].xcom_pull(task_ids='reconcilier_tuples')
    copies = construire_copies(r['population'])
    total = 0
    for table, (colonnes, lignes) in copies.items():
        if colonnes != entete_brut(chemin_brut(table)):
            raise ValueError(f'Schéma modifié pour {table} : {colonnes}')
        total += len(lignes)
    if total != r['stats']['tuples_apres']:
        raise ValueError(f"{total} tuples écrits au lieu de {r['stats']['tuples_apres']}")
    print(f"Schéma conforme ; population : {r['stats']['tuples_avant']} -> {total} tuples")


def ecrire_copies(**context):
    r = context['ti'].xcom_pull(task_ids='reconcilier_tuples')
    for table, (colonnes, lignes) in construire_copies(r['population']).items():
        os.makedirs(AMELIORE_DIR, exist_ok=True)
        chemin = os.path.join(AMELIORE_DIR, table + '.csv')
        with open(chemin + '.tmp', 'w', encoding='utf-8', newline='') as f:
            ecriture = csv.writer(f, delimiter=';')
            ecriture.writerow(colonnes)
            ecriture.writerows(lignes)
        os.replace(chemin + '.tmp', chemin)
        print(f'Copie écrite : {table} ({len(lignes)} lignes)')


def journaliser(**context):
    r = context['ti'].xcom_pull(task_ids='reconcilier_tuples')
    # Ajout sans doublon : une relance sur des copies déjà dédoublonnées garde l'historique.
    anciens = lire_csv(JOURNAL) if os.path.isfile(JOURNAL) else []
    vus = {json.dumps(l, sort_keys=True, ensure_ascii=False) for l in anciens}
    nouveaux = [l for l in r['journal'] if json.dumps({c: str(l.get(c, '')) for c in COLONNES_JOURNAL},
                                                    sort_keys=True, ensure_ascii=False) not in vus]
    ecrire_csv(JOURNAL, COLONNES_JOURNAL, anciens + nouveaux)
    print(f"{len(r['journal'])} groupe(s) journalisé(s)")


def ecrire_bilan(**context):
    d = context['ti'].xcom_pull(task_ids='detecter_paires')
    r = context['ti'].xcom_pull(task_ids='reconcilier_tuples')['stats']
    restantes = r['confirmees'] - r['confirmees_traitees']
    lignes = []
    def ajouter(m,a,b,obj='',ok='',table='Population_Paris;Population_Evry'):
        lignes.append(dict(Dimension='Doublons',Mesure=m,Table=table,Avant=a,Apres=b,Objectif=obj,Atteint=ok))
    ajouter('Paires candidates détectées',d['avant'],d['apres'],'Détection élargie','', 'Population;Consommation')
    ajouter("Paires d'identités avec la même CSP",'',d['meme_csp'])
    ajouter('Tuples Population',r['tuples_avant'],r['tuples_apres'])
    ajouter('Tuples redondants éliminés',0,r['tuples_elimines'])
    ajouter('Paires confirmées non réconciliées',r['confirmees'],restantes,'0',('Oui' if restantes==0 else 'Non') if r['confirmees'] else 'Non évalué')
    ajouter('Paires identités à valider','',r['en_attente'],'0','Oui' if not r['en_attente'] else 'À valider')
    ajouter('Paires identités rejetées','',r['rejetees'])
    ajouter('Groupes fusionnés après validation',0,r['groupes_fusionnes'])
    ajouter('Groupes bloqués','',r['groupes_bloques'],'0','Oui' if not r['groupes_bloques'] else 'Non')
    ajouter('Paires confirmées automatiquement (même nom, même CSP)',0,d['automatiques'])
    ecrire_csv(BILAN,['Dimension','Mesure','Table','Avant','Apres','Objectif','Atteint'],lignes,',')
    print(f'Bilan écrit : {BILAN}')


with DAG(dag_id='amelioration_doublons',start_date=datetime(2026,11,1),schedule_interval=None,
         catchup=False,max_active_runs=1,tags=['datascale','amelioration','doublons'],
         description='Détection, validation et réconciliation des doublons de population') as dag:
    etapes = [PythonOperator(task_id=f.__name__, python_callable=f) for f in (
        verifier_sources, detecter_paires, valider_doublons, reconcilier_tuples,
        controler_schema, ecrire_copies, journaliser, ecrire_bilan)]
    for amont, aval in zip(etapes, etapes[1:]):
        amont >> aval