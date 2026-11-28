# Rapport de synthèse ETL et audit de qualité des données

**Projet M2 DataScale** : consommation électrique et population de Paris et d'Évry-Courcouronnes.

Ce projet alimente trois tables cibles à partir de six sources, mesure la qualité de ces données selon cinq dimensions (conformité, hétérogénéité, complétude, doublons et cohérence), puis définit un processus d'amélioration pour chacune. Quatre de ces processus sont mis en œuvre par un DAG d'amélioration ; celui de la cohérence est seulement défini.

Le mapping commence par des **prétraitements**, pour que les tables cibles soient justes : conversion de l'unité de Paris, traduction des CSP de Paris en codes et harmonisation de l'écriture des IRIS. Les requêtes supposent que `NB_KW_Jour` et `Salair_Moyen` sont numériques. La fonction `UNACCENT` nécessite l'extension PostgreSQL du même nom.

Le DAG `etl.py` applique ces prétraitements et ce mapping avec Spark SQL. Il écrit les trois tables dans `dags/data/output/`, avec les mêmes résultats que ces requêtes, arrondis à deux décimales. Les fichiers sources ne sont jamais modifiés : les DAG de mesure de la qualité les auditent tels quels.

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

-- IRIS : une seule écriture par IRIS (AGUADO et Aguado deviennent Aguado)
CREATE VIEW IRIS_Prep AS
SELECT ID_Rue, ID_Ville,
       MAX(TRIM(ID_IRIS)) OVER (PARTITION BY LOWER(TRIM(ID_IRIS))) AS ID_IRIS
FROM IRIS;
```

Certains problèmes ne sont pas corrigés, faute d'information fiable :

- `Etudiant` et `Retraitée` n'ont pas de code dans `CSP` : ces 2 personnes de Paris sont écartées par la jointure.
- Les consommations et adresses manquantes ne sont pas inventées : `AVG` ignore les valeurs manquantes, et un IRIS sans aucune consommation connue garde une moyenne vide.
- La consommation de 548,49 kWh par jour (rue Pierre et Marie Curie, Évry), 62 fois la médiane de la ville, est conservée : rien ne prouve qu'elle soit fausse.
- Les codes postaux invalides n'interviennent dans aucune jointure : ils sont sans effet sur les tables cibles.

## Alimentation de `Consommation_IRIS_Paris`

À Paris, `Nom_Rue` et `ID_Rue` contiennent le même libellé. Le rapprochement se fait sur la rue et sur la ville, car `ID_Ville` contient un nom de ville et non un code postal. La rue Broca est rattachée à deux IRIS, et rien ne permet de savoir dans lequel se trouve chaque compteur : ses compteurs comptent donc à la fois dans `Croulebarbe 7` et dans `Val de Grace 1` (voir l'amélioration de la granularité).

```sql
INSERT INTO Consommation_IRIS_Paris (ID_IRIS, Conso_moyenne_annuelle)
SELECT
    i.ID_IRIS,
    AVG(c.NB_KW_Jour) * 365 AS Conso_moyenne_annuelle
FROM Consommation_Paris_Prep c
JOIN IRIS_Prep i
    ON LOWER(TRIM(c.Nom_Rue)) = LOWER(TRIM(i.ID_Rue))
   AND i.ID_Ville = 'Paris'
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
| Croulebarbe 7 | 5 383,91 | Champs Elysees | 2 717,40 |
| Hopital Saint-Louis 3 | 4 453,68 | Champtier du Coq | 3 214,00 |
| Pere Lachaise 1 | 6 570,25 | Parc aux Lievres | *(aucune consommation connue)* |
| Saint-Georges 7 | 5 110,13 | Pyramides Centre | 7 178,40 |
| Val de Grace 1 | 5 383,91 | | |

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
| `Consommation_Paris(Nom_Rue)` | `IRIS(ID_Rue)`, avec `ID_Ville = 'Paris'` | Lien logique |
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
| Hétérogénéité des échelles | Source | `NB_KW_Jour` (Paris, Évry) |
| Complétude | Source | `NB_KW_Jour`, `Adresse` et `ID_Adr` (Paris, Évry), `Salair_Moyen` (`CSP`) |
| Doublons sémantiques | Source | `Nom_Rue`, `Nom` et `Prénom` (Paris, Évry) |
| Cohérence | Source | Salaires de `CSP`, `Adresse` et `CSP` (Paris, Évry) face aux autres sources |

### Résultats

Les objectifs sont des propositions.

| Mesure | Paris | Évry | Objectif |
|---|---|---|---|
| Conformité de `Code_Postal` | 92,31 % | 75 % | 100 %, après validation de `91000a` |
| Conformité de `CSP` | 0 % | 100 % | 100 % des libellés reconnus |
| Médiane de `NB_KW_Jour` | 14 000,85 | 8,81 | Rapport (1 590 aujourd'hui) sous le seuil de 1 000 après conversion |
| Même échelle de `NB_KW_Jour` (Paris / Évry) | Non | Non | Oui |
| Complétude de `NB_KW_Jour` | 100 % | 58,33 % | Valeurs manquantes demandées à la source |
| Complétude de `Adresse` | 100 % | 66,67 % | Valeurs manquantes demandées à la source |
| Complétude de `ID_Adr` | 100 % | 100 % | 100 % |
| Complétude de `Salair_Moyen` (table `CSP`, commune aux deux villes) | 83,33 % | 83,33 % | Valeur manquante demandée à la source |
| Doublons dans une même table | 0 | 0 | 0 |
| Identités présentes dans les deux villes | 6 | 6 | Chaque cas examiné |
| Cohérence des salaires (min ≤ moyen ≤ max, table `CSP`) | 100 % | 100 % | 100 % |
| Adresses de personnes liées à un compteur | 100 % | 87,5 % | 100 % |
| Compteurs dont la rue figure dans `IRIS` | 100 % | 66,67 % | 100 % |
| Même CSP pour une personne présente dans les deux villes | 100 % | 100 % | 100 % |

### Démarche d'amélioration commune

Chaque mesure suit le même cycle :

1. **Mesurer** le niveau de qualité avec la métrique définie.
2. **Analyser** les lignes en erreur pour distinguer une vraie erreur d'une règle mal adaptée.
3. **Corriger** avec le DAG `amelioration_<dimension>` quand la règle est sûre, dans une copie des sources (`dags/data/ameliore/`), sans jamais modifier les fichiers d'origine. Sinon, signaler la valeur ou demander la correction à la source.
4. **Tracer** chaque correction dans `dags/data/ameliore/journal_corrections.csv` : table, ligne, valeur d'origine, nouvelle valeur et règle appliquée.
5. **Prévenir** le retour de l'erreur par un contrôle en entrée du pipeline.
6. **Mesurer à nouveau** : relancer les audits sur les données améliorées (ré-audit), et comparer au premier audit. Chaque DAG d'amélioration écrit aussi son propre bilan avant/après.

Une valeur n'est corrigée automatiquement que si la règle ne laisse aucun doute. Dans les autres cas, elle est signalée pour validation par le responsable des données.

### 1. Conformité à un format, une codification

![DAG Conformité](assets/conformite.png)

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

1. **Codes postaux :** remplacer la valeur invalide par le code déjà utilisé pour la même rue et la même ville. Par exemple, `750050` (rue Broca) devient `75005`. Sans code de référence fiable, la ligne est signalée : c'est le cas de `91000a` (rue Pablo Picasso), seule ligne de sa rue.
2. **CSP de Paris :** traduire les libellés en codes avec la table `Correspondance_CSP` (`dags/data/Correspondance_CSP.csv`). L'ETL applique la même traduction dans ses prétraitements (voir la section Prétraitements).
3. **Libellés sans code :** `Etudiant` et `Retraitée` n'ont aucune catégorie dans le référentiel. Avec la table de correspondance, le taux de Paris passe donc à 83,33 %. Ces libellés restent signalés tant qu'il n'est pas décidé de les exclure ou d'étendre le référentiel, ce qui est nécessaire pour atteindre 100 %.
4. **Prévention :** refuser à l'entrée tout code postal qui ne compte pas 5 chiffres et toute CSP absente du référentiel.

**Mise en œuvre :** le DAG `amelioration_conformite` applique les points 1 à 3 et liste les valeurs à valider dans `signalements_conformite.csv`.

| Mesure | Avant | Après |
|---|---|---|
| Conformité de `Code_Postal`, Paris | 92,31 % | 100 % |
| Conformité de `Code_Postal`, Évry | 75 % | 91,67 % (`91000a` signalé) |
| Conformité de `CSP`, Paris | 0 % | 83,33 % (`Etudiant` et `Retraitée` signalés) |

### 2. Hétérogénéité des échelles

![DAG Hétérogénéité](assets/heterogeneite_granularite.png)

**Définition :** détecte les ruptures d'homogénéité dans les unités de mesure, qui faussent les calculs.

**Métrique :** un booléen « même échelle », vrai si le rapport entre les médianes de Paris et d'Évry ne dépasse pas 1 000, le facteur entre Wh et kWh. Une erreur d'unité touche toute une ville : on ne compte donc pas les valeurs aberrantes une à une, on répond à la question « les deux villes sont-elles à la même échelle ? ».

**Attribut concerné :** `NB_KW_Jour` dans `Consommation_Paris` et `Consommation_Evry`.

**Constat**

La médiane de `NB_KW_Jour` est de 14 000,85 à Paris contre 8,81 à Évry, soit un **rapport de 1 590**, au-dessus du seuil de 1 000 : **les deux villes ne sont pas à la même échelle**. Cet écart indique une probable confusion entre Wh et kWh, dont le facteur de conversion est de 1 000. L'unité n'étant pas indiquée dans les fichiers, cela reste à confirmer.

Le DAG `mesure_heterogeneite_granularite` vérifie aussi que chaque valeur renseignée se convertit en nombre : c'est le cas de toutes, à Paris comme à Évry. Il mesure enfin la granularité de `IRIS` : 1 rue sur 12 (Broca) est rattachée à deux IRIS, ce qui concerne 4 compteurs sur 13 à Paris.

**Comment nous allons améliorer**

1. **Détection :** comparer les médianes des deux villes et signaler tout rapport supérieur à 1 000.
2. **Harmonisation :** diviser les valeurs de Paris par 1 000, en gardant la valeur d'origine. L'ETL applique la même conversion dans ses prétraitements.
3. **Prévention :** ajouter l'unité attendue à la description de chaque source et bloquer le chargement si les deux villes ne sont pas à la même échelle.
4. **Contrôle :** sur les données corrigées, le rapport des médianes vaut 1,59 et les deux villes sont à la même échelle. `Consommation_CSP` ne mélange plus deux unités. L'audit, lui, mesure toujours la source brute et reste à « Non » tant que le fournisseur n'a pas corrigé l'unité.

**Mise en œuvre :** le DAG `amelioration_heterogeneite` divise `NB_KW_Jour` de Paris par 1 000 et garde la valeur d'origine dans `NB_KW_Jour_Origine`.

| Mesure | Avant | Après |
|---|---|---|
| Rapport des médianes Paris / Évry | 1 590,02 | 1,59 |
| Même échelle | Non | Oui |

**Comment nous allons améliorer la granularité**

Les 4 compteurs de la rue Broca sont comptés dans deux IRIS, car le nom de la rue ne suffit pas à les départager.

1. **Enrichissement :** ajouter à `IRIS` les colonnes `Num_Debut` et `Num_Fin` pour les rues rattachées à plusieurs IRIS, à partir d'un référentiel officiel.
2. **Jointure :** rattacher chaque compteur par la rue et par son numéro `N`. Les rues sans plage gardent leur seul IRIS.

   ```sql
   JOIN IRIS i
       ON LOWER(TRIM(c.Nom_Rue)) = LOWER(TRIM(i.ID_Rue))
      AND i.ID_Ville = 'Paris'
      AND CAST(c.N AS INT) BETWEEN COALESCE(i.Num_Debut, 0)
                               AND COALESCE(i.Num_Fin, 99999)
   ```

3. **Contrôle :** relancer l'ETL et le DAG. Aucun compteur ne doit plus correspondre à plus d'un IRIS.

Cette amélioration n'est pas mise en œuvre : les plages de numéros doivent venir d'un référentiel externe dont nous ne disposons pas. En attendant, l'ETL compte les compteurs de la rue Broca dans les deux IRIS.

### 3. Complétude des données

![DAG Complétude](assets/completude.png)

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
2. **Consommations manquantes :** les laisser à `NULL`, sans les remplacer par 0, ce qui ferait baisser artificiellement les moyennes. Une estimation par la médiane de la rue ou de l'IRIS ne serait utilisée qu'avec validation, et serait marquée comme estimée.
3. **Adresses manquantes :** ne pas les deviner. Les personnes concernées sont exclues de la jointure et comptées à part.
4. **Transparence :** indiquer avec chaque moyenne le nombre de valeurs utilisées et le nombre de valeurs exclues.
5. **Prévention :** déclencher une alerte si le taux de complétude d'un attribut clé passe sous 80 %.

**Mise en œuvre :** le DAG `amelioration_completude` ne modifie aucune valeur. Il écrit `a_transmettre_completude.csv` (10 valeurs à demander à la source) et `transparence_moyennes_iris.csv` (compteurs utilisés et exclus pour chaque moyenne par IRIS). Son bilan compare chaque taux au seuil de 80 % : `NB_KW_Jour` (58,33 %) et `Adresse` (66,67 %) à Évry sont en alerte. Les taux ne monteront qu'avec les valeurs transmises par la source.

### 4. Détection et élimination des doublons sémantiques

![DAG Doublons](assets/doublons.png)

**Définition :** identifie des enregistrements qui représentent la même entité réelle malgré des différences d'écriture (fautes de frappe, abréviations, variations de format).

**Métrique :** nombre de paires dont la similarité de Levenshtein (fonction `levenshtein` de Spark SQL), calculée sur les valeurs brutes, dépasse strictement 0,85, rapporté au nombre de paires testées.

**Attributs concernés**

- `Nom_Rue` dans `Consommation_Paris` et `Consommation_Evry`. Exemple : `Rue de la Paix`, `R. de la Paix` et `Rue de lapaix`.
- `Nom` et `Prénom` dans `Population_Paris` et `Population_Evry`. Exemple : `Dupont Jean` et `Dupond Jean`.

**Constat**

- Aucune paire ne dépasse le seuil de similarité de 0,85 à l'intérieur d'une même table.
- Le contrôle compare les valeurs telles quelles, sans normalisation : une différence de casse ou d'accent compte donc comme une erreur de frappe. Les rues ne sont comparées qu'à code postal identique (28 paires à Évry, aucune à Paris) et les identités qu'à adresse strictement identique (1 paire à Évry, aucune à Paris, où les adresses sont écrites différemment). Le résultat reste le même en comparant toutes les paires de chaque table.
- Six identités figurent à la fois dans `Population_Paris` et `Population_Evry` : Bernard Sophie, Dubois Karim, Dupont Julien, Lefèvre Amélie, Martin Claire et Moreau Thomas. Leurs CSP concordent une fois les libellés de Paris convertis. Cinq ont des adresses différentes, et celle de Martin Claire est absente à Évry : la comparaison est donc impossible pour cette personne.

Il peut s'agir de doublons, d'homonymes ou de personnes ayant déménagé. Le contrôle actuel ne compare pas les deux villes et ne peut donc pas les repérer.

**Comment nous allons améliorer**

1. **Comparaison :** normaliser les valeurs (casse, accents, abréviations de voies), puis étendre le contrôle aux paires entre les deux tables, sans exiger une adresse identique, en gardant le seuil de 0,85.
2. **Qualification :** classer chaque paire à l'aide des attributs disponibles : similarité du nom, CSP et adresse.
3. **Décision :** faire valider chaque paire. Un même nom ne suffit pas à fusionner deux personnes.
4. **Élimination :** pour un doublon confirmé, garder un seul enregistrement de référence et conserver le lien vers les identifiants d'origine.
5. **Prévention :** rejouer ce contrôle à chaque nouveau chargement, et ajouter un identifiant de personne commun aux deux sources si c'est possible.

**Mise en œuvre :** le DAG `amelioration_doublons` applique les points 1 à 4, sans aucune fusion automatique.

1. Il détecte les paires après normalisation, entre Paris et Évry, et les écrit dans `paires_a_valider_doublons.csv` : 6 paires, les six identités présentes dans les deux villes, toutes avec la même CSP. Les rues, même normalisées, ne donnent aucune paire.
2. La validation est humaine : on remplit la colonne `Decision` (`Confirme`, `Rejete` ou `À valider`) et, en cas de valeurs contradictoires, la colonne `Reference` (le tuple à privilégier, par exemple `Population_Paris|5`), puis on relance le DAG. Une décision n'est conservée que si les données de la paire n'ont pas changé.
3. Les paires confirmées sont réconciliées dans `Population_dedoublonnee.csv` : un seul tuple par personne, qui garde les valeurs les plus complètes et la liste des identifiants d'origine. Un groupe dont une valeur est en conflit sans référence est bloqué, pas fusionné.
4. Chaque fusion ou blocage est tracé dans `journal_reconciliation.csv`.

Sans décision, les 24 personnes restent 24. Par exemple, en confirmant Martin Claire (adresse absente à Évry) et Bernard Sophie (référence : Paris), la population passe à 22 ; Dubois Karim, confirmé sans référence alors que ses adresses diffèrent, reste bloqué.

### 5. Cohérence des données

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

1. **Adresses :** faire confirmer par la source si `2bis` désigne le compteur du n° 2 ou un compteur manquant, sans rapprocher les deux automatiquement.
2. **Référentiel IRIS :** compléter `IRIS` avec les rues Voltaire et Pierre et Marie Curie, à partir d'un référentiel officiel.
3. **Prévention :** rejouer ces règles à chaque chargement et refuser une rue absente de `IRIS`.

Cette amélioration n'est pas mise en œuvre : les deux corrections demandent une information que seule la source peut fournir.

## Processus qualité : ETL, audit, amélioration, ré-audit

Le DAG `pipeline_qualite` lance tout le processus en un clic. Chaque étape attend la fin de la précédente et s'arrête si un DAG échoue :

| Étape | DAG lancés | Données lues | Résultats |
|---|---|---|---|
| 1. ETL | `etl_consommation_villes` | Sources d'origine | Tables cibles dans `output/` |
| 2. Audit | Les 5 DAG d'audit | Sources d'origine | `output/audit_results/` |
| 3. Amélioration | `amelioration_conformite`, puis `_heterogeneite`, `_completude` et `_doublons` | Sources, puis copies corrigées | `dags/data/ameliore/`, bilans |
| 4. Ré-audit | Les 5 mêmes DAG d'audit, avec `{"donnees": "ameliorees"}` | Copies corrigées si elles existent, sinon sources | `output/audit_results_ameliorees/` |

Chaque DAG reste lançable seul. Un audit lancé sans configuration audite les sources ; avec la configuration `{"donnees": "ameliorees"}`, il réaudite les données améliorées.

**Résultat du ré-audit :** la conformité des codes postaux passe à 100 % à Paris et 91,67 % à Évry, celle des CSP de Paris à 83,33 %, et les deux villes sont à la même échelle (rapport : 1,59). La complétude, les doublons et la cohérence ne changent pas : aucune valeur n'est inventée, et les corrections qui restent attendent la source ou une validation humaine.

**Les DAG d'amélioration**, chacun dans son propre fichier :

| DAG | Ce qu'il produit dans `dags/data/ameliore/` |
|---|---|
| `amelioration_conformite` | Copies corrigées de `Consommation_Paris`, `Consommation_Evry` et `Population_Paris`, `signalements_conformite.csv` |
| `amelioration_heterogeneite` | Copie corrigée de `Consommation_Paris` |
| `amelioration_completude` | `a_transmettre_completude.csv`, `transparence_moyennes_iris.csv` |
| `amelioration_doublons` | `paires_a_valider_doublons.csv`, `Population_dedoublonnee.csv`, `journal_reconciliation.csv` |

- **Sources intactes :** les fichiers de `dags/data/` ne sont jamais modifiés. Chaque correction garde la valeur d'origine dans une colonne `<Colonne>_Origine` et repart toujours de cette valeur, si bien que relancer un DAG ne corrige jamais deux fois.
- **Copie partagée :** un DAG lit la copie corrigée d'une table si elle existe, sinon la source. Les DAG d'amélioration se lancent donc l'un après l'autre, dans l'ordre ci-dessus.
- **Traçabilité :** chaque correction de conformité et d'hétérogénéité est ajoutée à `journal_corrections.csv`, chaque fusion de doublons à `journal_reconciliation.csv`.
- **Bilan :** chaque DAG écrit `dags/data/output/audit_results/amelioration/bilan_<dimension>.csv` (mesure avant, après, objectif, atteint ou non), affiché par le tableau de bord.
- **ETL :** il lit les sources d'origine. Ses tables cibles sont justes grâce à ses prétraitements, qui appliquent les mêmes règles que `amelioration_conformite` (CSP) et `amelioration_heterogeneite` (unité).
- **Doublons et ré-audit :** l'audit des doublons compare les personnes à l'intérieur de chaque table. La population dédoublonnée, qui réunit Paris et Évry, n'entre donc pas dans son ré-audit.

## Tableau de bord

Le tableau de bord affiche les métriques produites par les DAG, sans les recalculer. Chaque DAG écrit son CSV dans `dags/data/output/audit_results/` (dossier ignoré par Git) :

| DAG | Fichier produit |
|---|---|
| `mesure_conformite` | `conformite/audit_conformite.csv` |
| `metrique_completude` | `completude/audit_completude.csv` |
| `mesure_heterogeneite_granularite` | `heterogeneite/audit_heterogeneite.csv` |
| `metrique_doublons_semantiques` | `doublons/audit_doublons.csv` |
| `mesure_coherence` | `coherence/audit_coherence.csv` |
| `amelioration_*` | `amelioration/bilan_<dimension>.csv` |

En haut de la page, le choix « Données auditées » bascule entre l'audit des **sources d'origine** (`audit_results/`) et le ré-audit **après amélioration** (`audit_results_ameliorees/`). Pour les sources, si un fichier d'audit manque, le tableau de bord cherche une copie à la racine du projet. Il indique en bas de page les fichiers lus et leur date, et signale ceux qui manquent. La section « Améliorations : avant / après » réunit les bilans des DAG d'amélioration déjà lancés.

![Aperçu du Tableau de Bord DataScale](dashboard/dashboard.png)

Pour le lancer depuis la racine du projet :

```bash
pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py
```

La page s'ouvre sur `http://localhost:8501`. Après une nouvelle exécution des DAG, il suffit de la recharger.
