# Rapport de synthèse ETL et audit de qualité des données

**Projet M2 DataScale** : consommation électrique et population de Paris et d'Évry-Courcouronnes.

Ce projet alimente trois tables cibles à partir de six sources, mesure la qualité de ces données selon cinq dimensions (conformité, hétérogénéité, complétude, cohérence et doublons), puis définit un processus d'amélioration pour chacune. Chacun est mis en œuvre par un DAG d'amélioration, qui corrige ou estime les valeurs quand c'est possible ; seules les corrections qui demandent une information absente des données restent signalées.

Le mapping commence par des **prétraitements**, pour que les tables cibles soient justes : conversion de l'unité de Paris, traduction des CSP de Paris en codes, harmonisation de l'écriture des IRIS et rattachement par le code postal des rues qui traversent plusieurs IRIS. Les requêtes supposent que `NB_KW_Jour` et `Salair_Moyen` sont numériques. La fonction `UNACCENT` nécessite l'extension PostgreSQL du même nom.

Le DAG `etl.py` applique ces prétraitements et ce mapping avec Spark SQL. Il écrit les trois tables dans `dags/data/output/`, avec les mêmes résultats que ces requêtes, arrondis à deux décimales. Les fichiers sources ne sont jamais modifiés : les DAG de mesure de la qualité les auditent tels quels.

![Exécution du DAG etl_consommation_villes dans Airflow](assets/gifs/etl_consommation_villes.gif)

*Les animations de ce rapport sont des exécutions réelles des DAG dans Airflow, accélérées.*

## Création des tables cibles

```sql
CREATE EXTENSION IF NOT EXISTS unaccent;

-- Cible 1 : Paris
CREATE TABLE Consommation_IRIS_Paris (
    ID_IRIS VARCHAR(50) PRIMARY KEY,
    Conso_moyenne_annuelle DECIMAL(12, 2)
);

-- Cible 2 : Évry
CREATE TABLE Consommation_IRIS_Evry (
    ID_IRIS VARCHAR(50) PRIMARY KEY,
    Conso_moyenne_annuelle DECIMAL(12, 2)
);

-- Cible 3 : CSP
CREATE TABLE Consommation_CSP (
    ID_CSP VARCHAR(50) PRIMARY KEY,
    Conso_moyenne_annuelle DECIMAL(12, 2),
    Salaire_Moyen DECIMAL(12, 2)
);
```

## Prétraitements

Chaque prétraitement corrige un problème relevé par l'audit, qui empêcherait le mapping de produire des tables cibles justes. Ce sont des vues : les sources restent intactes.

| Prétraitement | Problème corrigé | Effet sur les tables cibles |
|---|---|---|
| `NB_KW_Jour` de Paris divisé par 1 000 | Paris en Wh, Évry en kWh (rapport des médianes : 1 590) | Toutes les consommations sont en kWh |
| CSP de Paris traduites en codes | Libellés (`Cadre`) au lieu des codes du référentiel (`3`) | Les personnes de Paris entrent dans `Consommation_CSP` |
| Une seule écriture par IRIS | `AGUADO` et `Aguado` désignent le même IRIS | Une seule ligne `Aguado` dans `Consommation_IRIS_Evry` |
| Rue à plusieurs IRIS rattachée par le code postal | La rue Broca traverse Croulebarbe 7 (13e) et Val de Grace 1 (5e) | Ses 4 compteurs (75005) ne comptent plus que dans `Val de Grace 1` |

```sql
-- Paris : de Wh en kWh
CREATE VIEW Consommation_Paris_Prep AS
SELECT ID_Adr, N, Nom_Rue, Code_Postal, NB_KW_Jour / 1000 AS NB_KW_Jour
FROM Consommation_Paris;

-- Paris : libellés de CSP traduits en codes (fichier dags/data/Correspondance_CSP.csv)
CREATE TABLE Correspondance_CSP (
    Libelle VARCHAR(100) PRIMARY KEY,
    ID_CSP VARCHAR(50)
);
INSERT INTO Correspondance_CSP VALUES
    ('Agriculteur', '1'),
    ('Commerçant / Artisan', '2'),
    ('Cadre', '3'),
    ('cadres et professions intellectuelles supérieures', '3'),
    ('Professions intermédiaires', '4'),
    ('Employé', '5'),
    ('Ouvrier', '6');

CREATE VIEW Population_Paris_Prep AS
SELECT p.ID_Personne, p.Adresse, t.ID_CSP AS CSP
FROM Population_Paris p
JOIN Correspondance_CSP t ON LOWER(TRIM(p.CSP)) = LOWER(t.Libelle);

-- IRIS de Paris : code postal de l'arrondissement (fichier dags/data/IRIS_Code_Postal.csv)
CREATE TABLE IRIS_Code_Postal (
    ID_IRIS VARCHAR(50) PRIMARY KEY,
    Code_Postal VARCHAR(5)
);
INSERT INTO IRIS_Code_Postal VALUES
    ('Clignancourt 1', '75018'),
    ('Croulebarbe 7', '75013'),
    ('Hopital Saint-Louis 3', '75010'),
    ('Pere Lachaise 1', '75020'),
    ('Saint-Georges 7', '75009'),
    ('Val de Grace 1', '75005');

-- IRIS : une seule écriture par IRIS (AGUADO et Aguado deviennent Aguado),
-- nombre d'IRIS de la rue et code postal de l'IRIS
CREATE VIEW IRIS_Prep AS
SELECT i.ID_Rue, i.ID_Ville,
       MAX(TRIM(i.ID_IRIS)) OVER (PARTITION BY LOWER(TRIM(i.ID_IRIS))) AS ID_IRIS,
       n.Nb_IRIS, r.Code_Postal AS Code_Postal_IRIS
FROM IRIS i
JOIN (SELECT LOWER(TRIM(ID_Rue)) AS Rue, ID_Ville, COUNT(DISTINCT LOWER(TRIM(ID_IRIS))) AS Nb_IRIS
      FROM IRIS GROUP BY LOWER(TRIM(ID_Rue)), ID_Ville) n
  ON LOWER(TRIM(i.ID_Rue)) = n.Rue AND i.ID_Ville = n.ID_Ville
LEFT JOIN IRIS_Code_Postal r ON LOWER(TRIM(i.ID_IRIS)) = LOWER(r.ID_IRIS);
```

Le code postal de chaque quartier est une information publique (arrondissement du quartier), extérieure aux sources : c'est pourquoi elle est rangée dans un référentiel du projet, comme `Correspondance_CSP`.

Certains problèmes ne sont pas corrigés, faute d'information fiable :

- `Etudiant` et `Retraitée` n'ont pas de code dans `CSP` : ces 2 personnes de Paris sont écartées par la jointure. Les codes INSEE 7 et 8 ne sont ajoutés que dans les copies améliorées (voir la conformité).
- Les consommations et adresses manquantes ne sont pas estimées par l'ETL : `AVG` ignore les valeurs manquantes, et un IRIS sans aucune consommation connue garde une moyenne vide. Les estimations sont faites à part, par `amelioration_completude`.
- La consommation de 548,49 kWh par jour (rue Pierre et Marie Curie, Évry), 62 fois la médiane de la ville, est conservée : rien ne prouve qu'elle soit fausse.
- Les codes postaux invalides n'interviennent dans aucune jointure : ils sont sans effet sur les tables cibles.

## Alimentation de `Consommation_IRIS_Paris`

À Paris, `Nom_Rue` et `ID_Rue` contiennent le même libellé. Le rapprochement se fait sur la rue et sur la ville, car `ID_Ville` contient un nom de ville et non un code postal. La rue Broca est rattachée à deux IRIS, `Croulebarbe 7` (13e) et `Val de Grace 1` (5e) : pour cette rue, le code postal du compteur départage les deux. Ses 4 compteurs sont en 75005, donc dans `Val de Grace 1`.

```sql
INSERT INTO Consommation_IRIS_Paris (ID_IRIS, Conso_moyenne_annuelle)
SELECT
    i.ID_IRIS,
    AVG(c.NB_KW_Jour) * 365 AS Conso_moyenne_annuelle
FROM Consommation_Paris_Prep c
JOIN IRIS_Prep i
    ON LOWER(TRIM(c.Nom_Rue)) = LOWER(TRIM(i.ID_Rue))
   AND i.ID_Ville = 'Paris'
   -- Rue à plusieurs IRIS : l'IRIS dont le code postal est celui du compteur
   AND (i.Nb_IRIS = 1
        OR LEFT(TRIM(c.Code_Postal), 5) = i.Code_Postal_IRIS)
GROUP BY i.ID_IRIS;
```

## Alimentation de `Consommation_IRIS_Evry`

À Évry, `Nom_Rue` contient le type de voie (`BOULEVARD AGUADO`) et `ID_Rue` seulement le nom (`aguado`). Le rapprochement compare donc la fin du libellé.

```sql
INSERT INTO Consommation_IRIS_Evry (ID_IRIS, Conso_moyenne_annuelle)
SELECT
    i.ID_IRIS,
    AVG(c.NB_KW_Jour) * 365 AS Conso_moyenne_annuelle
FROM Consommation_Evry c
JOIN IRIS_Prep i
    ON LOWER(TRIM(c.Nom_Rue)) LIKE ('% ' || LOWER(TRIM(i.ID_Rue)))
   AND i.ID_Ville = 'Evry-Courcouronnes'
GROUP BY i.ID_IRIS;
```

## Alimentation de `Consommation_CSP`

`Adresse` étant un texte libre, elle est comparée à l'adresse reconstruite à partir de `N` et `Nom_Rue`, sans tenir compte de la casse, des accents et des espaces. Grâce à la traduction des CSP de Paris, les personnes des deux villes rejoignent le référentiel `CSP`.

```sql
INSERT INTO Consommation_CSP (ID_CSP, Conso_moyenne_annuelle, Salaire_Moyen)
WITH Population_Consommation AS (
    -- Paris : Nom_Rue ne contient pas le type de voie
    SELECT p.CSP, c.NB_KW_Jour
    FROM Population_Paris_Prep p
    JOIN Consommation_Paris_Prep c
      ON REPLACE(LOWER(UNACCENT(p.Adresse)), ' ', '')
       = 'paris,' || c.N || 'rue' || REPLACE(LOWER(UNACCENT(c.Nom_Rue)), ' ', '')
    UNION ALL
    -- Évry : Nom_Rue contient déjà le type de voie
    SELECT p.CSP, c.NB_KW_Jour
    FROM Population_Evry p
    JOIN Consommation_Evry c
      ON REPLACE(LOWER(UNACCENT(p.Adresse)), ' ', '')
       = 'evry-courcouronnes,91000,' || c.N || REPLACE(LOWER(UNACCENT(c.Nom_Rue)), ' ', '')
)
SELECT
    csp.ID_CSP,
    AVG(pc.NB_KW_Jour) * 365 AS Conso_moyenne_annuelle,
    csp.Salair_Moyen AS Salaire_Moyen
FROM Population_Consommation pc
JOIN CSP csp ON LOWER(TRIM(pc.CSP)) = LOWER(TRIM(csp.ID_CSP))
GROUP BY csp.ID_CSP, csp.Salair_Moyen;
```

## Tables cibles obtenues

Consommations moyennes annuelles en kWh, arrondies à deux décimales.

| `Consommation_IRIS_Paris` | | `Consommation_IRIS_Evry` | |
|---|---|---|---|
| Clignancourt 1 | 4 927,71 | Aguado | 3 030,70 |
| Hopital Saint-Louis 3 | 4 453,68 | Champs Elysees | 2 717,40 |
| Pere Lachaise 1 | 6 570,25 | Champtier du Coq | 3 214,00 |
| Saint-Georges 7 | 5 110,13 | Parc aux Lievres | *(aucune consommation connue)* |
| Val de Grace 1 | 5 383,91 | Pyramides Centre | 7 178,40 |

`Croulebarbe 7` n'apparaît plus : ses seuls compteurs étaient ceux de la rue Broca, qui sont en 75005, donc dans `Val de Grace 1`.

| `Consommation_CSP` | Conso moyenne annuelle | Salaire moyen |
|---|---|---|
| 1 | 6 570,19 | 24 780 |
| 2 | 1 825,05 | 24 780 |
| 3 | 54 923,14 | 39 860 |
| 4 | 4 905,22 | 29 720 |
| 5 | 4 207,41 | 24 450 |
| 6 | 7 130,35 | *(manquant dans `CSP`)* |

La CSP 3 est tirée vers le haut par la consommation de 548,49 kWh par jour d'un compteur d'Évry, encore à vérifier.

## Contraintes d'intégrité référentielle

Certains liens ne peuvent pas être de vraies clés étrangères SQL, car les valeurs ne sont pas identiques d'une table à l'autre. Ils sont réalisés par les jointures ci-dessus, qui écartent les lignes sans correspondance. C'est le cas des 4 lignes de `Consommation_Evry` situées rue Voltaire et rue Pierre et Marie Curie, absentes de `IRIS`.

**Tables sources et référentiels**

| Attribut | Lien | Type |
|---|---|---|
| `Population_Evry(CSP)` | `CSP(ID_CSP)` | Clé étrangère |
| `Population_Paris(CSP)` | `CSP(ID_CSP)` | Clé étrangère après traduction par `Correspondance_CSP` (libellés dans la source) |
| `Population_Paris(Adresse)` | `Consommation_Paris(N, Nom_Rue)` | Lien logique après normalisation |
| `Population_Evry(Adresse)` | `Consommation_Evry(N, Nom_Rue)` | Lien logique après normalisation |
| `Consommation_Paris(Nom_Rue, Code_Postal)` | `IRIS(ID_Rue)`, avec `ID_Ville = 'Paris'` ; `IRIS_Code_Postal` pour une rue à plusieurs IRIS | Lien logique |
| `Consommation_Evry(Nom_Rue)` | `IRIS(ID_Rue)`, avec `ID_Ville = 'Evry-Courcouronnes'` | Lien logique sur la fin du libellé |

**Tables cibles**

| Clé primaire | Valeur issue de |
|---|---|
| `Consommation_IRIS_Paris(ID_IRIS)` | `IRIS(ID_IRIS)` |
| `Consommation_IRIS_Evry(ID_IRIS)` | `IRIS(ID_IRIS)` |
| `Consommation_CSP(ID_CSP)` | `CSP(ID_CSP)` |

## Audit de qualité

### Périmètre d'évaluation

| Facteur | Étape | Attributs ciblés |
|---|---|---|
| Conformité | Source | `Code_Postal` (Paris, Évry), `CSP` (Paris, Évry, par rapport au référentiel) |
| Hétérogénéité des échelles | Source | `NB_KW_Jour` (Paris, Évry) ; granularité : `ID_Rue` et `ID_IRIS` (`IRIS`), `Nom_Rue` (Paris, Évry) |
| Complétude | Source | `NB_KW_Jour`, `Adresse` et `ID_Adr` (Paris, Évry), `Salair_Moyen` (`CSP`) |
| Cohérence | Source | Salaires de `CSP`, `Adresse` et `CSP` (Paris, Évry) face aux autres sources |
| Doublons sémantiques | Source | `Nom_Rue`, `Nom` et `Prénom` (Paris, Évry) |

### Résultats

Les objectifs sont des propositions.

| Mesure | Paris | Évry | Objectif |
|---|---|---|---|
| Conformité de `Code_Postal` | 92,31 % | 75 % | 100 % |
| Conformité de `CSP` | 0 % | 100 % | 100 % des libellés reconnus |
| Médiane de `NB_KW_Jour` | 14 000,85 | 8,81 | Rapport (1 590 aujourd'hui) sous le seuil de 1 000 après conversion |
| Même échelle de `NB_KW_Jour` (Paris / Évry) | Non | Non | Oui |
| Compteurs rattachés à un seul IRIS | 69,23 % | 100 % | 100 % |
| Complétude de `NB_KW_Jour` | 100 % | 58,33 % | Valeurs manquantes demandées à la source |
| Complétude de `Adresse` | 100 % | 66,67 % | Valeurs manquantes demandées à la source |
| Complétude de `ID_Adr` | 100 % | 100 % | 100 % |
| Complétude de `Salair_Moyen` (table `CSP`, commune aux deux villes) | 83,33 % | 83,33 % | Valeur manquante demandée à la source |
| Cohérence des salaires (min ≤ moyen ≤ max, table `CSP`) | 100 % | 100 % | 100 % |
| Adresses de personnes liées à un compteur | 100 % | 87,5 % | 100 % |
| Compteurs dont la rue figure dans `IRIS` | 100 % | 66,67 % | 100 % |
| Même CSP pour une personne présente dans les deux villes | 100 % | 100 % | 100 % |
| Doublons dans une même table | 0 | 0 | 0 |
| Identités en double entre Paris et Évry (population réunie) | 6 | 6 | 0 |

### Démarche d'amélioration commune

Chaque mesure suit le même cycle :

1. **Mesurer** le niveau de qualité avec la métrique définie.
2. **Analyser** les lignes en erreur pour distinguer une vraie erreur d'une règle mal adaptée.
3. **Corriger** avec le DAG `amelioration_<dimension>` quand la règle est sûre, dans une copie des sources (`dags/data/ameliore/`), sans jamais modifier les fichiers d'origine. Sinon, signaler la valeur ou demander la correction à la source.
4. **Tracer** chaque correction dans `dags/data/ameliore/journal_corrections.csv` : table, ligne, valeur d'origine, nouvelle valeur et règle appliquée.
5. **Prévenir** le retour de l'erreur par un contrôle en entrée du pipeline.
6. **Mesurer à nouveau** : relancer les audits sur les données améliorées (ré-audit), et comparer au premier audit. Chaque DAG d'amélioration écrit aussi son propre bilan avant/après.

Chaque dimension se termine par son **métamodèle** : la dimension, sa métrique, la méthode de mesure (le DAG d'audit) et l'objet mesuré, puis les mesures des CSV d'audit, avant et après amélioration. Le ré-audit passe après toutes les améliorations : une mesure peut donc aussi bouger à cause d'une autre dimension.

Une valeur est corrigée automatiquement quand la règle ne laisse aucun doute, et estimée quand une estimation fiable existe. Une valeur estimée est toujours marquée comme telle et reste à confirmer par la source. Dans les autres cas, elle est signalée pour validation par le responsable des données.

### 1. Conformité à un format, une codification

| Audit : `mesure_conformite` | Amélioration : `amelioration_conformite` |
|:---:|:---:|
| ![Exécution du DAG mesure_conformite dans Airflow](assets/gifs/mesure_conformite.gif) | ![Exécution du DAG amelioration_conformite dans Airflow](assets/gifs/amelioration_conformite.gif) |

**Définition :** vérifie que les données respectent un format prédéfini ou appartiennent à un ensemble de valeurs autorisées.

**Métrique :** taux de conformité, soit le pourcentage de valeurs respectant le format attendu ou présentes dans la table de référence.

**Attributs concernés**

- `Code_Postal` dans `Consommation_Paris` et `Consommation_Evry` : exactement 5 chiffres.
- `CSP` dans `Population_Paris` et `Population_Evry` : doit correspondre à un `ID_CSP` du référentiel `CSP`.

**Constat**

- `Consommation_Paris` contient 1 code postal invalide sur 13 : `750050`.
- `Consommation_Evry` en contient 3 sur 12 : `9100000`, `91000a` et `910000`.
- Dans `Population_Paris`, la CSP est un libellé (`Cadre`, `Employé`...), alors que `CSP.ID_CSP` est un code. Le taux est donc de 0 %.
- `Population_Evry` utilise les codes attendus : 100 % de conformité.

**Comment nous allons améliorer**

1. **Codes postaux :** corriger toute valeur qui n'a pas exactement 5 chiffres, dans cet ordre :
    1. ses chiffres, s'ils forment un code déjà utilisé dans la table. Cela couvre toutes les fautes de frappe : lettre en trop (`91000a` devient `91000`), chiffre en trop (`750050` devient `75005`, `9100000` et `910000` deviennent `91000`), espace ou ponctuation ;
    2. sinon le code unique de la même rue ;
    3. sinon le code unique de la ville.

   Sans référence fiable, la valeur est signalée.
2. **CSP de Paris :** traduire les libellés en codes avec la table `Correspondance_CSP` (`dags/data/Correspondance_CSP.csv`). L'ETL applique la même traduction dans ses prétraitements (voir la section Prétraitements).
3. **Libellés sans code :** `Etudiant` et `Retraitée` n'ont aucune catégorie dans le référentiel, qui ne couvre que les actifs (codes 1 à 6). On l'étend avec les codes de la nomenclature INSEE : 7 (Retraités) et 8 (Autres personnes sans activité professionnelle, dont les étudiants). Leurs salaires (`Salair_Moyen`, `Salaire_Min`, `Salaire_Max`) restent vides : aucune source ne les donne, et on préfère une valeur manquante visible à une valeur inventée. La complétude du salaire le signale donc (voir la complétude).
4. **Prévention :** refuser à l'entrée tout code postal qui ne compte pas 5 chiffres et toute CSP absente du référentiel.

**Mise en œuvre :** le DAG `amelioration_conformite` applique les points 1 à 3 et liste dans `signalements_conformite.csv` les valeurs sans référence fiable ; avec nos données, il n'en reste aucune.

| Mesure | Avant | Après |
|---|---|---|
| Conformité de `Code_Postal`, Paris | 92,31 % | 100 % |
| Conformité de `Code_Postal`, Évry | 75 % | 100 % |
| Conformité de `CSP`, Paris | 0 % | 100 % |

**Métamodèle de la conformité : avant et après**

![Métamodèle de la conformité : dimension Conformité ; métrique : taux de valeurs conformes ; méthode de mesure : DAG mesure_conformite ; objet mesuré : Code_Postal et CSP ; mesure : avant et après](assets/metamodele_conformite.png)

<table>
<tr><th colspan="2" align="left">Mesure (CSV d'audit)</th><th colspan="3">Avant : audit des sources</th><th colspan="3">Après : ré-audit</th></tr>
<tr><th align="left"><code>Nom_Mesure</code></th><th align="left"><code>Table_Testee</code></th><th>Lignes</th><th>Erreurs</th><th>Taux (%)</th><th>Lignes</th><th>Erreurs</th><th>Taux (%)</th></tr>
<tr><td><code>Conformite_Code_Postal</code></td><td>Consommation_Paris</td><td align="right">13</td><td align="right">1</td><td align="right">92,31</td><td align="right">13</td><td align="right"><b>0</b></td><td align="right"><b>100</b></td></tr>
<tr><td><code>Conformite_Code_Postal</code></td><td>Consommation_Evry</td><td align="right">12</td><td align="right">3</td><td align="right">75</td><td align="right">12</td><td align="right"><b>0</b></td><td align="right"><b>100</b></td></tr>
<tr><td><code>Conformite_Referentiel_CSP_Brute</code></td><td>Population_Paris</td><td align="right">12</td><td align="right">12</td><td align="right">0</td><td align="right"><b>7</b></td><td align="right"><b>0</b></td><td align="right"><b>100</b></td></tr>
<tr><td><code>Conformite_Referentiel_CSP_Normalisee</code></td><td>Population_Paris</td><td align="right">12</td><td align="right">2</td><td align="right">83,33</td><td align="right"><b>7</b></td><td align="right"><b>0</b></td><td align="right"><b>100</b></td></tr>
<tr><td><code>Conformite_Referentiel_CSP_Brute</code></td><td>Population_Evry</td><td align="right">12</td><td align="right">0</td><td align="right">100</td><td align="right"><b>11</b></td><td align="right">0</td><td align="right">100</td></tr>
<tr><td><code>Conformite_Referentiel_CSP_Normalisee</code></td><td>Population_Evry</td><td align="right">12</td><td align="right">0</td><td align="right">100</td><td align="right"><b>11</b></td><td align="right">0</td><td align="right">100</td></tr>
</table>

Données : `audit_conformite.csv`, dans `output/audit_results/conformite/` (avant) et `output/audit_results_ameliorees/conformite/` (après). En gras : ce qui a changé. Les nombres de lignes de `Population` baissent au ré-audit (12 puis 7 à Paris, 12 puis 11 à Évry) : il passe après la fusion des doublons.

### 2. Hétérogénéité des échelles

| Audit : `mesure_heterogeneite_granularite` | Amélioration : `amelioration_heterogeneite` |
|:---:|:---:|
| ![Exécution du DAG mesure_heterogeneite_granularite dans Airflow](assets/gifs/mesure_heterogeneite_granularite.gif) | ![Exécution du DAG amelioration_heterogeneite dans Airflow](assets/gifs/amelioration_heterogeneite.gif) |

**Définition :** détecte les ruptures d'homogénéité dans les unités de mesure, qui faussent les calculs.

**Métrique :** un booléen « même échelle », vrai si le rapport entre les médianes de Paris et d'Évry ne dépasse pas 1 000, le facteur entre Wh et kWh. Une erreur d'unité touche toute une ville : on ne compte donc pas les valeurs aberrantes une à une, on répond à la question « les deux villes sont-elles à la même échelle ? ».

**Attribut concerné :** `NB_KW_Jour` dans `Consommation_Paris` et `Consommation_Evry`.

**Constat**

La médiane de `NB_KW_Jour` est de 14 000,85 à Paris contre 8,81 à Évry, soit un **rapport de 1 590**, au-dessus du seuil de 1 000 : **les deux villes ne sont pas à la même échelle**. Cet écart indique une probable confusion entre Wh et kWh, dont le facteur de conversion est de 1 000. L'unité n'étant pas indiquée dans les fichiers, cela reste à confirmer.

Le DAG `mesure_heterogeneite_granularite` vérifie aussi que chaque valeur renseignée se convertit en nombre : c'est le cas de toutes, à Paris comme à Évry. Il mesure enfin la granularité de `IRIS` : 1 rue sur 12 (Broca) est rattachée à deux IRIS, ce qui concerne 4 compteurs sur 13 à Paris.

**Comment nous allons améliorer**

1. **Détection :** comparer les médianes des deux villes et signaler tout rapport supérieur à 1 000.
2. **Harmonisation :** diviser les valeurs de Paris par 1 000, seulement si les deux villes ne sont pas à la même échelle. L'ETL applique la même conversion dans ses prétraitements.
3. **Prévention :** ajouter l'unité attendue à la description de chaque source et bloquer le chargement si les deux villes ne sont pas à la même échelle.
4. **Contrôle :** sur les données corrigées, le rapport des médianes vaut 1,59 et les deux villes sont à la même échelle. `Consommation_CSP` ne mélange plus deux unités. L'audit, lui, mesure toujours la source brute et reste à « Non » tant que le fournisseur n'a pas corrigé l'unité.

**Mise en œuvre :** le DAG `amelioration_heterogeneite` divise par 1 000 les consommations de la ville dont la médiane est la plus haute (Paris), seulement si les deux villes ne sont pas à la même échelle, et trace chaque valeur d'origine dans le journal. Le même DAG améliore aussi la granularité (ci-dessous).

| Mesure | Avant | Après |
|---|---|---|
| Rapport des médianes Paris / Évry | 1 590,02 | 1,59 |
| Même échelle | Non | Oui |

**Comment nous allons améliorer la granularité**

Les 4 compteurs de la rue Broca étaient comptés dans deux IRIS, car le nom de la rue ne suffit pas à les départager. Leur code postal, lui, le permet : `Val de Grace 1` est dans le 5e arrondissement (75005), `Croulebarbe 7` dans le 13e (75013), et les 4 compteurs sont en 75005.

1. **Référentiel :** le code postal de chaque IRIS de Paris (arrondissement du quartier, information publique) est rangé dans `dags/data/IRIS_Code_Postal.csv`.
2. **Vérification :** pour chaque IRIS, les compteurs de ses rues à un seul IRIS doivent avoir ce code postal ; une contradiction arrête le DAG.
3. **Rattachement :** une rue à plusieurs IRIS est rattachée par la rue **et** le code postal du compteur ; une rue à un seul IRIS garde son IRIS. L'ETL applique la même règle dans ses prétraitements (voir la section Prétraitements).
4. **Écriture des IRIS :** un même IRIS écrit de deux façons (`AGUADO`, `Aguado`) n'en garde qu'une.

La rue Broca reste rattachée à deux IRIS dans `IRIS`, ce qui est normal : elle traverse vraiment les deux. La mesure « rues à un seul IRIS » reste donc à 91,67 %.

**Mise en œuvre :** le DAG `amelioration_heterogeneite` applique ces points avec la conversion d'échelle : copie de `IRIS` avec une seule écriture par IRIS, référentiel vérifié puis publié dans `dags/data/ameliore/` pour le ré-audit, et rattachement de chaque compteur de Broca tracé dans le journal.

| Mesure | Avant | Après |
|---|---|---|
| Compteurs de Paris à IRIS non ambigu | 69,23 % | 100 % |
| IRIS écrits de plusieurs façons | 1 (`AGUADO` / `Aguado`) | 0 |

**Métamodèle de l'hétérogénéité : avant et après**

![Métamodèle de l'hétérogénéité : dimension Hétérogénéité ; métrique : booléen « même échelle » et taux ; méthode de mesure : DAG mesure_heterogeneite_granularite ; objet mesuré : NB_KW_Jour et ID_IRIS ; mesure : avant et après](assets/metamodele_heterogeneite.png)

<table>
<tr><th colspan="2" align="left">Mesure (CSV d'audit)</th><th colspan="4">Avant : audit des sources</th><th colspan="4">Après : ré-audit</th></tr>
<tr><th align="left"><code>Nom_Mesure</code></th><th align="left"><code>Table_Testee</code></th><th>Lignes</th><th>Erreurs</th><th>Taux (%)</th><th>Valeur</th><th>Lignes</th><th>Erreurs</th><th>Taux (%)</th><th>Valeur</th></tr>
<tr><td><code>Echelle_Conversion_Numerique</code></td><td>Consommation_Paris</td><td align="right">13</td><td align="right">0</td><td align="right">100</td><td align="right">—</td><td align="right">13</td><td align="right">0</td><td align="right">100</td><td align="right">—</td></tr>
<tr><td><code>Echelle_Conversion_Numerique</code></td><td>Consommation_Evry</td><td align="right">7</td><td align="right">0</td><td align="right">100</td><td align="right">—</td><td align="right"><b>12</b></td><td align="right">0</td><td align="right">100</td><td align="right">—</td></tr>
<tr><td><code>Granularite_Rues_Multi_IRIS</code></td><td>IRIS</td><td align="right">12</td><td align="right">1</td><td align="right">91,67</td><td align="right">—</td><td align="right">12</td><td align="right">1</td><td align="right">91,67</td><td align="right">—</td></tr>
<tr><td><code>Granularite_Consommations_IRIS_Ambigu</code></td><td>Consommation_Paris</td><td align="right">13</td><td align="right">4</td><td align="right">69,23</td><td align="right">—</td><td align="right">13</td><td align="right"><b>0</b></td><td align="right"><b>100</b></td><td align="right">—</td></tr>
<tr><td><code>Granularite_Consommations_IRIS_Ambigu</code></td><td>Consommation_Evry</td><td align="right">12</td><td align="right">0</td><td align="right">100</td><td align="right">—</td><td align="right">12</td><td align="right">0</td><td align="right">100</td><td align="right">—</td></tr>
<tr><td><code>Echelle_Ratio_Medianes_Paris_Evry</code></td><td>Consommation_Paris ; Consommation_Evry</td><td align="right">1</td><td align="right">1</td><td align="right">0</td><td align="right">1 590,02</td><td align="right">1</td><td align="right"><b>0</b></td><td align="right"><b>100</b></td><td align="right"><b>1,88</b></td></tr>
<tr><td><code>Echelle_Meme_Echelle_Paris_Evry</code></td><td>Consommation_Paris ; Consommation_Evry</td><td align="right">1</td><td align="right">1</td><td align="right">0</td><td align="right">Non</td><td align="right">1</td><td align="right"><b>0</b></td><td align="right"><b>100</b></td><td align="right"><b>Oui</b></td></tr>
</table>

Données : `audit_heterogeneite.csv`, dans `output/audit_results/heterogeneite/` (avant) et `output/audit_results_ameliorees/heterogeneite/` (après). En gras : ce qui a changé. Le rapport des médianes vaut 1,88 au ré-audit, et non 1,59 : il passe après la complétude, qui a estimé 5 consommations à Évry (7 lignes mesurées, puis 12).

### 3. Complétude des données

| Audit : `metrique_completude` | Amélioration : `amelioration_completude` |
|:---:|:---:|
| ![Exécution du DAG metrique_completude dans Airflow](assets/gifs/metrique_completude.gif) | ![Exécution du DAG amelioration_completude dans Airflow](assets/gifs/amelioration_completude.gif) |

**Définition :** évalue la proportion de données manquantes par rapport au volume nécessaire aux calculs cibles.

**Métrique :** taux de complétude par attribut clé, soit la part des lignes dont la valeur est renseignée. Une valeur nulle, vide, `nan`, `null` ou `none` compte comme manquante.

**Attributs concernés**

- `NB_KW_Jour` dans `Consommation_Paris` et `Consommation_Evry` : sans cette mesure, la ligne ne peut pas contribuer à `Conso_moyenne_annuelle`.
- `Adresse` dans `Population_Paris` et `Population_Evry`, et `ID_Adr` dans `Consommation_Paris` et `Consommation_Evry` : ils identifient l'adresse de la personne et du compteur. Sans adresse, une personne ne peut pas être rattachée à une consommation pour `Consommation_CSP`.
- `Salair_Moyen` dans `CSP` : il alimente `Salaire_Moyen` dans `Consommation_CSP`.

**Constat**

- `NB_KW_Jour` manque sur 5 lignes sur 12 dans `Consommation_Evry`.
- `Adresse` manque sur 4 lignes sur 12 dans `Population_Evry`.
- `Salair_Moyen` manque sur 1 ligne sur 6 dans `CSP` : la CSP 6 (`Ouvriers / ouvrières`).

**Comment nous allons améliorer**

1. **Source :** transmettre la liste des lignes incomplètes au fournisseur des données, car c'est le seul moyen de retrouver les vraies valeurs.
2. **Consommations manquantes :** les estimer par la médiane des compteurs de la même rue, à défaut du même IRIS, à défaut de la ville, et jamais par 0, qui ferait baisser artificiellement les moyennes. La médiane plutôt que la moyenne : elle n'est pas tirée par une valeur extrême comme 548,49 à Évry. Chaque estimation est marquée, avec sa méthode.
3. **Salaires manquants :** estimer `Salair_Moyen` à partir de `Salaire_Min` et `Salaire_Max`, qui sont connus. Pour les autres CSP, le salaire moyen vaut environ 0,91 fois le milieu de l'intervalle : on applique ce rapport médian au milieu de l'intervalle de la CSP concernée.
4. **Adresses manquantes :** ne pas les deviner, car une adresse ne s'estime pas. Les personnes concernées sont exclues de la jointure et comptées à part.
5. **Transparence :** indiquer pour chaque moyenne le nombre de valeurs mesurées, estimées et manquantes.
6. **Prévention :** déclencher une alerte si le taux de complétude d'un attribut clé passe sous 80 %.

**Mise en œuvre :** le DAG `amelioration_completude` applique les points 2 à 6 dans les copies corrigées. La valeur estimée remplace le vide, et le journal garde la méthode de chaque estimation.

| Valeur manquante | Estimation |
|---|---|
| Allée Pablo Neruda (Évry) | 19,67 : médiane du même IRIS (Pyramides Centre) |
| Place George Washington (Évry) | 8,81 : médiane de la ville, seule rue de son IRIS |
| Rue Voltaire n° 2 et n° 8 (Évry) | 5,17 : médiane de la rue |
| Square Gutenberg n° 4 (Évry) | 7,44 : médiane de la rue |
| `Salair_Moyen` de la CSP 6 | 24 039 : milieu de 16 830 et 36 060, multiplié par 0,909 |

| Mesure | Avant | Après |
|---|---|---|
| Complétude de `NB_KW_Jour`, Évry | 58,33 % | 100 % |
| Complétude de `Salair_Moyen` | 83,33 % (5 sur 6) | 75 % (6 sur 8) |
| Complétude de `Adresse`, Évry | 66,67 % | 66,67 % (non estimable, en alerte ; 72,73 % après fusion des doublons) |

La complétude du salaire baisse alors que la CSP 6 est estimée : la conformité a ajouté les CSP 7 (Retraités) et 8 (Autres sans activité) sans salaire connu. Ces 2 valeurs vides sont volontaires et restent en alerte, plutôt que d'inventer un salaire.

Le DAG écrit aussi `a_transmettre_completude.csv`, qui liste les 6 valeurs estimées à faire confirmer et les 4 adresses à demander à la source, et `transparence_moyennes_iris.csv`, qui donne pour chaque IRIS le nombre de compteurs mesurés, estimés et manquants.

**Métamodèle de la complétude : avant et après**

![Métamodèle de la complétude : dimension Complétude ; métrique : taux de valeurs renseignées ; méthode de mesure : DAG metrique_completude ; objet mesuré : NB_KW_Jour, Adresse et salaire moyen ; mesure : avant et après](assets/metamodele_completude.png)

<table>
<tr><th colspan="3" align="left">Mesure (CSV d'audit)</th><th colspan="2">Avant : audit des sources</th><th colspan="2">Après : ré-audit</th></tr>
<tr><th align="left"><code>type_mesure</code></th><th align="left"><code>table_auditee</code></th><th align="left"><code>attribut_audite</code></th><th>Complétude (%)</th><th>Manquants (%)</th><th>Complétude (%)</th><th>Manquants (%)</th></tr>
<tr><td><code>Valeurs manquantes métiers</code></td><td>Consommation_Paris</td><td>NB_KW_Jour</td><td align="right">100</td><td align="right">0</td><td align="right">100</td><td align="right">0</td></tr>
<tr><td><code>Clés primaires manquantes</code></td><td>Consommation_Paris</td><td>ID_Adr</td><td align="right">100</td><td align="right">0</td><td align="right">100</td><td align="right">0</td></tr>
<tr><td><code>Valeurs manquantes métiers</code></td><td>Consommation_Evry</td><td>NB_KW_Jour</td><td align="right">58,33</td><td align="right">41,67</td><td align="right"><b>100</b></td><td align="right"><b>0</b></td></tr>
<tr><td><code>Clés primaires manquantes</code></td><td>Consommation_Evry</td><td>ID_Adr</td><td align="right">100</td><td align="right">0</td><td align="right">100</td><td align="right">0</td></tr>
<tr><td><code>Clés primaires manquantes</code></td><td>Population_Paris</td><td>Adresse</td><td align="right">100</td><td align="right">0</td><td align="right">100</td><td align="right">0</td></tr>
<tr><td><code>Clés primaires manquantes</code></td><td>Population_Evry</td><td>Adresse</td><td align="right">66,67</td><td align="right">33,33</td><td align="right"><b>72,73</b></td><td align="right"><b>27,27</b></td></tr>
<tr><td><code>Valeurs manquantes référentiel CSP</code></td><td>CSP</td><td>Salaire_Moyen</td><td align="right">83,33</td><td align="right">16,67</td><td align="right"><b>75</b></td><td align="right"><b>25</b></td></tr>
</table>

Données : `audit_completude.csv`, dans `output/audit_results/completude/` (avant) et `output/audit_results_ameliorees/completude/` (après). En gras : ce qui a changé. Le salaire moyen baisse à 75 % : la CSP 6 est estimée, mais les CSP 7 et 8 ajoutées par la conformité n'ont pas de salaire connu (6 lignes renseignées sur 8).

### 4. Cohérence des données

| Audit : `mesure_coherence` | Amélioration : `amelioration_coherence` |
|:---:|:---:|
| ![Exécution du DAG mesure_coherence dans Airflow](assets/gifs/mesure_coherence.gif) | ![Exécution du DAG amelioration_coherence dans Airflow](assets/gifs/amelioration_coherence.gif) |

**Définition :** vérifie qu'une donnée ne contredit ni une autre donnée de la même table, ni celle d'une autre source.

**DAG :** `mesure_coherence` (`dags/metrique_coherence.py`), qui écrit `coherence/audit_coherence.csv`.

**Métrique :** taux de cohérence par règle, soit la part des lignes qui respectent la règle. Les valeurs manquantes ne sont pas testées : elles relèvent de la complétude.

**Règles testées**

| Règle | Table testée | Lignes testées | Incohérentes | Taux |
|---|---|---|---|---|
| `Salaire_Min` ≤ `Salair_Moyen` ≤ `Salaire_Max` | `CSP` | 5 | 0 | 100 % |
| L'adresse d'une personne correspond à un compteur de sa ville | `Population_Paris` | 12 | 0 | 100 % |
| L'adresse d'une personne correspond à un compteur de sa ville | `Population_Evry` | 8 | 1 | 87,5 % |
| La rue d'un compteur existe dans `IRIS` pour sa ville | `Consommation_Paris` | 13 | 0 | 100 % |
| La rue d'un compteur existe dans `IRIS` pour sa ville | `Consommation_Evry` | 12 | 4 | 66,67 % |
| Une personne présente dans les deux villes a la même CSP | `Population_Paris` et `Population_Evry` | 6 | 0 | 100 % |

Les adresses sont comparées comme dans l'ETL, sans tenir compte de la casse, des accents et des espaces. Les CSP de Paris sont traduites par `Correspondance_CSP` avant la comparaison.

**Constat**

- À Évry, `2bis rue Voltaire` (Ahmed Roy) ne correspond à aucun compteur : le compteur de la rue Voltaire est au n° 2.
- Les rues Voltaire et Pierre et Marie Curie (4 compteurs) sont absentes de `IRIS` : ces compteurs n'entrent dans aucune moyenne par IRIS.
- Les salaires de `CSP` et les CSP des six identités communes aux deux villes sont cohérents.

**Comment nous allons améliorer**

1. **Adresses :** quand une adresse ne correspond à aucun compteur, mais qu'elle y correspond une fois le suffixe du numéro retiré, la ramener au numéro du compteur : `bis`, `ter` et `quater` désignent le même immeuble. `2bis rue Voltaire` devient `2 rue Voltaire`.
2. **Référentiel IRIS :** compléter `IRIS` avec les rues Voltaire et Pierre et Marie Curie, à partir d'un référentiel officiel.
3. **Prévention :** rejouer ces règles à chaque chargement et refuser une rue absente de `IRIS`.

**Mise en œuvre :** le DAG `amelioration_coherence` applique le point 1 dans la copie de `Population_Evry`, et trace l'adresse d'origine dans le journal. Les adresses d'Évry liées à un compteur passent de 87,5 % à 100 %. Le point 2 demande un référentiel externe : les rues Voltaire et Pierre et Marie Curie sont listées dans `signalements_coherence.csv`.

**Métamodèle de la cohérence : avant et après**

![Métamodèle de la cohérence : dimension Cohérence ; métrique : taux de lignes cohérentes ; méthode de mesure : DAG mesure_coherence ; objet mesuré : salaires, Adresse, rue et CSP ; mesure : avant et après](assets/metamodele_coherence.png)

<table>
<tr><th colspan="2" align="left">Mesure (CSV d'audit)</th><th colspan="3">Avant : audit des sources</th><th colspan="3">Après : ré-audit</th></tr>
<tr><th align="left"><code>Nom_Mesure</code></th><th align="left"><code>Table_Testee</code></th><th>Lignes</th><th>Erreurs</th><th>Taux (%)</th><th>Lignes</th><th>Erreurs</th><th>Taux (%)</th></tr>
<tr><td><code>Coherence_Salaire_Min_Moyen_Max</code></td><td>CSP</td><td align="right">5</td><td align="right">0</td><td align="right">100</td><td align="right"><b>6</b></td><td align="right">0</td><td align="right">100</td></tr>
<tr><td><code>Coherence_Adresse_Personne_Compteur</code></td><td>Population_Paris</td><td align="right">12</td><td align="right">0</td><td align="right">100</td><td align="right"><b>7</b></td><td align="right">0</td><td align="right">100</td></tr>
<tr><td><code>Coherence_Adresse_Personne_Compteur</code></td><td>Population_Evry</td><td align="right">8</td><td align="right">1</td><td align="right">87,5</td><td align="right">8</td><td align="right"><b>0</b></td><td align="right"><b>100</b></td></tr>
<tr><td><code>Coherence_Rue_Compteur_IRIS</code></td><td>Consommation_Paris</td><td align="right">13</td><td align="right">0</td><td align="right">100</td><td align="right">13</td><td align="right">0</td><td align="right">100</td></tr>
<tr><td><code>Coherence_Rue_Compteur_IRIS</code></td><td>Consommation_Evry</td><td align="right">12</td><td align="right">4</td><td align="right">66,67</td><td align="right">12</td><td align="right">4</td><td align="right">66,67</td></tr>
<tr><td><code>Coherence_CSP_Identite_Paris_Evry</code></td><td>Population_Paris ; Population_Evry</td><td align="right">6</td><td align="right">0</td><td align="right">100</td><td align="right"><b>0</b></td><td align="right">0</td><td align="right"><b>—</b></td></tr>
</table>

Données : `audit_coherence.csv`, dans `output/audit_results/coherence/` (avant) et `output/audit_results_ameliorees/coherence/` (après). En gras : ce qui a changé. Après la fusion des doublons, plus personne n'est présent dans les deux villes : la dernière règle n'a plus de ligne à tester.

### 5. Détection et élimination des doublons sémantiques

| Audit : `metrique_doublons_semantiques` | Amélioration : `amelioration_doublons` |
|:---:|:---:|
| ![Exécution du DAG metrique_doublons_semantiques dans Airflow](assets/gifs/metrique_doublons_semantiques.gif) | ![Exécution du DAG amelioration_doublons dans Airflow](assets/gifs/amelioration_doublons.gif) |

**Définition :** identifie des enregistrements qui représentent la même entité réelle malgré des différences d'écriture (fautes de frappe, abréviations, variations de format).

**Métrique :** nombre de paires dont la similarité de Levenshtein (fonction `levenshtein` de Spark SQL), calculée sur les valeurs brutes, dépasse strictement 0,85, rapporté au nombre de paires testées.

**Attributs concernés**

- `Nom_Rue` dans `Consommation_Paris` et `Consommation_Evry`. Exemple : `Rue de la Paix`, `R. de la Paix` et `Rue de lapaix`.
- `Nom` et `Prénom` dans `Population_Paris` et `Population_Evry`. Exemple : `Dupont Jean` et `Dupond Jean`.

**Constat**

- Aucune paire ne dépasse le seuil de similarité de 0,85 à l'intérieur d'une même table.
- Le contrôle compare les valeurs telles quelles, sans normalisation : une différence de casse ou d'accent compte donc comme une erreur de frappe. Les rues ne sont comparées qu'à code postal identique (28 paires à Évry, aucune à Paris) et les identités qu'à adresse strictement identique (1 paire à Évry, aucune à Paris, où les adresses sont écrites différemment). Le résultat reste le même en comparant toutes les paires de chaque table.
- Six identités figurent à la fois dans `Population_Paris` et `Population_Evry` : Bernard Sophie, Dubois Karim, Dupont Julien, Lefèvre Amélie, Martin Claire et Moreau Thomas. Leurs CSP concordent une fois les libellés de Paris convertis. Cinq ont des adresses différentes, et celle de Martin Claire est absente à Évry : la comparaison est donc impossible pour cette personne.

Il peut s'agir de doublons, d'homonymes ou de personnes ayant déménagé. L'audit les mesure en comparant toutes les personnes de Paris et d'Évry réunies, sans exiger la même adresse : 6 identités en double sur 276 paires.

**Comment nous allons améliorer**

1. **Comparaison :** normaliser les valeurs (casse, accents, abréviations de voies), puis étendre le contrôle aux paires entre les deux tables, sans exiger une adresse identique, en gardant le seuil de 0,85.
2. **Qualification :** classer chaque paire à l'aide des attributs disponibles : similarité du nom, CSP et adresse.
3. **Décision :** confirmer une paire seulement si le nom est identique et la CSP la même ; les autres paires restent à valider par une personne.
4. **Élimination :** pour un doublon confirmé, garder un seul enregistrement de référence et conserver le lien vers les identifiants d'origine.
5. **Prévention :** rejouer ce contrôle à chaque nouveau chargement, et ajouter un identifiant de personne commun aux deux sources si c'est possible.

**Mise en œuvre :** le DAG `amelioration_doublons` applique les points 1 à 4.

1. Il détecte les paires après normalisation, entre Paris et Évry, et les écrit dans `paires_a_valider_doublons.csv` : 6 paires, les six identités présentes dans les deux villes, toutes avec la même CSP. Les rues, même normalisées, ne donnent aucune paire.
2. **Validation automatique :** une paire au nom identique (similarité 1,0) et à la même CSP est confirmée. Les données ne contiennent aucune date, donc rien ne dit quelle adresse est la plus récente : la référence est le tuple le plus complet et, à égalité, celui d'Évry, par un choix arbitraire assumé. Une décision humaine reste possible : on remplit la colonne `Decision` (`Confirme`, `Rejete` ou `À valider`) et, en cas de valeurs contradictoires, la colonne `Reference` (par exemple `Population_Paris|5`), puis on relance le DAG. Elle remplace la décision automatique tant que les données de la paire n'ont pas changé.
3. Les paires confirmées sont réconciliées dans les copies de `Population_Paris` et `Population_Evry`, qui gardent le schéma des sources : seul le tuple de référence est conservé, complété des valeurs les plus complètes ; l'autre est retiré. Un groupe dont une valeur est en conflit sans référence est bloqué, pas fusionné.
4. Chaque fusion ou blocage est tracé dans `journal_reconciliation.csv`.

Les 6 paires sont confirmées automatiquement. Martin Claire est gardée à Paris (seule fiche avec une adresse) ; les 5 autres à Évry. La population passe de 24 à 18 personnes (7 à Paris, 11 à Évry), et le ré-audit ne trouve plus aucune identité en double entre Paris et Évry (0 sur 153 paires).

**Métamodèle de les doublons : avant et après**

![Métamodèle de les doublons : dimension Doublons ; métrique : paires au-dessus du seuil de similarité 0,85 ; méthode de mesure : DAG metrique_doublons_semantiques ; objet mesuré : Nom_Rue, Nom et Prénom ; mesure : avant et après](assets/metamodele_doublons.png)

<table>
<tr><th colspan="4" align="left">Mesure (CSV d'audit)</th><th colspan="2">Avant : audit des sources</th><th colspan="2">Après : ré-audit</th></tr>
<tr><th align="left"><code>type_mesure</code></th><th align="left"><code>table_auditee</code></th><th align="left"><code>attributs_audites</code></th><th align="left"><code>cle_regroupement</code></th><th>Doublons</th><th>Paires testées</th><th>Doublons</th><th>Paires testées</th></tr>
<tr><td><code>Variations de Rue</code></td><td>Consommation_Paris</td><td>Nom_Rue</td><td>Code_Postal</td><td align="right">0</td><td align="right">0</td><td align="right">0</td><td align="right">0</td></tr>
<tr><td><code>Variations de Rue</code></td><td>Consommation_Evry</td><td>Nom_Rue</td><td>Code_Postal</td><td align="right">0</td><td align="right">28</td><td align="right">0</td><td align="right"><b>36</b></td></tr>
<tr><td><code>Variations d'Identité</code></td><td>Population_Paris</td><td>Nom ; Prenom</td><td>Adresse</td><td align="right">0</td><td align="right">0</td><td align="right">0</td><td align="right">0</td></tr>
<tr><td><code>Variations d'Identité</code></td><td>Population_Evry</td><td>Nom ; Prenom</td><td>Adresse</td><td align="right">0</td><td align="right">1</td><td align="right">0</td><td align="right">1</td></tr>
<tr><td><code>Variations d'Identité</code></td><td>Population_Paris ; Population_Evry</td><td>Nom ; Prenom</td><td>Aucune (Paris et Évry réunis)</td><td align="right">6</td><td align="right">276</td><td align="right"><b>0</b></td><td align="right"><b>153</b></td></tr>
</table>

Données : `audit_doublons.csv`, dans `output/audit_results/doublons/` (avant) et `output/audit_results_ameliorees/doublons/` (après). En gras : ce qui a changé. Le nombre de paires testées entre les deux villes passe de 276 à 153 : la population est passée de 24 à 18 personnes.

## Processus qualité : ETL, audit, amélioration, ré-audit

Le DAG `pipeline_qualite` lance tout le processus en un clic, en groupes de tâches visibles dans Airflow. Chaque étape attend la fin de la précédente et s'arrête si un DAG échoue :

![Exécution du DAG pipeline_qualite dans Airflow : préparation, ETL, audit des sources, améliorations, ré-audit](assets/gifs/pipeline_qualite.gif)

| Étape | DAG lancés | Données lues | Résultats |
|---|---|---|---|
| 0. Préparation | Vérification des sources, effacement des copies corrigées (les décisions sur les doublons sont gardées) | Sources d'origine | `dags/data/ameliore/` vidé |
| 1. ETL | `etl_consommation_villes` | Sources d'origine | Tables cibles dans `output/` |
| 2. Audit | Les 5 DAG d'audit | Sources d'origine | `output/audit_results/` |
| 3. Amélioration | `amelioration_conformite`, puis `_heterogeneite`, `_completude`, `_coherence` et `_doublons` | Sources, puis copies corrigées | `dags/data/ameliore/`, bilans |
| 4. Ré-audit | Les 5 mêmes DAG d'audit, avec `{"donnees": "ameliorees"}` | Copies corrigées si elles existent, sinon sources | `output/audit_results_ameliorees/` |

Chaque DAG reste lançable seul. Un audit lancé sans configuration audite les sources ; avec la configuration `{"donnees": "ameliorees"}`, il réaudite les données améliorées.

Chaque DAG d'amélioration suit les mêmes étapes : `verifier_sources`, `mesurer_avant`, `corriger`, `controler_schema` (la copie garde exactement les colonnes de la source), `ecrire_copies`, `journaliser`, `mesurer_apres` et `ecrire_bilan`. Pour les doublons, `corriger` est découpé en `detecter_paires`, `valider_doublons` et `reconcilier_tuples`.

**Résultat du ré-audit :**

| Mesure | Audit des sources | Ré-audit |
|---|---|---|
| Conformité de `Code_Postal`, Paris / Évry | 92,31 % / 75 % | 100 % / 100 % |
| Conformité de `CSP`, Paris | 0 % | 100 % |
| Même échelle Paris / Évry | Non (rapport 1 590) | Oui (rapport 1,88) |
| Compteurs de Paris à IRIS non ambigu | 69,23 % | 100 % |
| Complétude de `NB_KW_Jour`, Évry | 58,33 % | 100 % |
| Complétude de `Salair_Moyen` | 83,33 % | 75 % (CSP 7 et 8 sans salaire connu) |
| Complétude de `Adresse`, Évry | 66,67 % | 72,73 % |
| Adresses d'Évry liées à un compteur | 87,5 % | 100 % |
| Identités en double entre Paris et Évry | 6 | 0 |

Le rapport vaut 1,88 au ré-audit, contre 1,59 dans le bilan de `amelioration_heterogeneite` : les 5 consommations estimées à Évry font baisser sa médiane. La complétude des adresses d'Évry monte grâce à la fusion des doublons (Martin Claire n'a plus de fiche vide), mais 3 adresses restent vides : une adresse ne s'estime pas. Une seule mesure reste inchangée, faute d'information : les rues Voltaire et Pierre et Marie Curie, absentes de `IRIS`. La rue Broca reste rattachée à deux IRIS dans `IRIS`, ce qui est un fait, mais ses compteurs ne sont plus ambigus. Après fusion, plus personne n'est présent dans les deux villes : la règle de cohérence « même CSP à Paris et à Évry » n'a plus d'objet.

**Les DAG d'amélioration**, chacun dans son propre fichier :

| DAG | Ce qu'il produit dans `dags/data/ameliore/` |
|---|---|
| `amelioration_conformite` | Copies corrigées de `Consommation_Paris`, `Consommation_Evry`, `Population_Paris` et `CSP` (codes 7 et 8), `signalements_conformite.csv` |
| `amelioration_heterogeneite` | Copies corrigées de `Consommation_Paris` et `IRIS`, référentiel `IRIS_Code_Postal` vérifié |
| `amelioration_completude` | Copies corrigées de `Consommation_Paris`, `Consommation_Evry` et `CSP` (valeurs estimées), `a_transmettre_completude.csv`, `transparence_moyennes_iris.csv` |
| `amelioration_coherence` | Copie corrigée de `Population_Evry`, `signalements_coherence.csv` |
| `amelioration_doublons` | Copies dédoublonnées de `Population_Paris` et `Population_Evry`, `paires_a_valider_doublons.csv`, `journal_reconciliation.csv` |

- **Sources intactes, même schéma :** les fichiers de `dags/data/` ne sont jamais modifiés. Les copies corrigées ont exactement les mêmes colonnes que les sources ; la valeur d'origine de chaque correction est dans les journaux.
- **Relance sans effet :** chaque règle ne touche qu'une valeur encore fausse (Paris n'est converti que si le rapport dépasse 1 000, un vide n'est rempli qu'une fois). Relancer un DAG ne change donc rien, et `pipeline_qualite` repart des sources à chaque lancement.
- **Copie partagée :** un DAG lit la copie corrigée d'une table si elle existe, sinon la source. Les DAG d'amélioration se lancent donc l'un après l'autre, dans l'ordre ci-dessus.
- **Traçabilité :** chaque correction de conformité, d'hétérogénéité et de cohérence, et chaque estimation de complétude (avec sa méthode), est ajoutée à `journal_corrections.csv` ; chaque fusion de doublons à `journal_reconciliation.csv`.
- **Bilan :** chaque DAG écrit `dags/data/output/audit_results/amelioration/bilan_<dimension>.csv` (mesure avant, après, objectif, atteint ou non), affiché par le tableau de bord.
- **ETL :** il lit les sources d'origine. Ses tables cibles sont justes grâce à ses prétraitements, qui appliquent les mêmes règles que `amelioration_conformite` (CSP) et `amelioration_heterogeneite` (unité, écriture des IRIS, rattachement par code postal).
- **Doublons et ré-audit :** l'audit des doublons compare les personnes de chaque table, puis de Paris et Évry réunis. Au ré-audit, il lit les copies de `Population_Paris` et `Population_Evry`, dont les doublons fusionnés ont été retirés : 6 identités en double avant, 0 après.

## Tableau de bord

Le tableau de bord affiche les métriques produites par les DAG, sans les recalculer. Chaque DAG écrit son CSV dans `dags/data/output/audit_results/` (dossier ignoré par Git) :

| DAG | Fichier produit |
|---|---|
| `mesure_conformite` | `conformite/audit_conformite.csv` |
| `mesure_heterogeneite_granularite` | `heterogeneite/audit_heterogeneite.csv` |
| `metrique_completude` | `completude/audit_completude.csv` |
| `mesure_coherence` | `coherence/audit_coherence.csv` |
| `metrique_doublons_semantiques` | `doublons/audit_doublons.csv` |
| `amelioration_*` | `amelioration/bilan_<dimension>.csv` |

En haut de la page, le choix « Données affichées » bascule entre deux vues :

- **Sources d'origine** (`audit_results/`) : l'audit des fichiers fournis, avant toute correction, avec la liste des mesures sous 100 %.
- **Après amélioration** (`audit_results_ameliorees/`) : le ré-audit des copies corrigées. Chaque tuile indique l'écart avec l'audit des sources, et un trait gris marque sur chaque barre la valeur d'avant. La page liste ce qui reste sous 100 %, puis le tableau « Améliorations : avant / après », un onglet par dimension, qui réunit les bilans des DAG d'amélioration.

Chaque section rappelle en une phrase ce que mesure sa métrique. Sous le libellé de chaque mesure figurent la table et la colonne d'où elle vient (par exemple `Consommation_Paris.Code_Postal`, ou `Consommation_Evry.Nom_Rue → IRIS.ID_Rue` pour une règle qui relie deux tables). Pour les sources, si un fichier d'audit manque, le tableau de bord cherche une copie à la racine du projet. Il indique en bas de page les fichiers lus et leur date, et signale ceux qui manquent.

**Vue « Sources d'origine »** : l'audit des fichiers fournis, avant toute correction.

![Aperçu du tableau de bord, vue « Sources d'origine »](dashboard/dashboard_sources.png)

**Vue « Après amélioration »** : le ré-audit des copies corrigées, avec l'écart par rapport aux sources.

![Aperçu du tableau de bord, vue « Après amélioration »](dashboard/dashboard.png)

Pour le lancer depuis la racine du projet :

```bash
pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py
```

La page s'ouvre sur `http://localhost:8501`. Après une nouvelle exécution des DAG, il suffit de la recharger.
