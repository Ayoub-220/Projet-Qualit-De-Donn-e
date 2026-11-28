"""Tableau de bord des metriques de qualite produites par les DAG Airflow.

Lancement, depuis la racine du projet : streamlit run dashboard/app.py
Le tableau de bord lit les CSV d'audit tels quels : aucun chiffre n'est ecrit ici.

Deux vues :
  - Sources d'origine  : audit des fichiers de dags/data/ (audit_results/).
  - Apres amelioration : re-audit des copies corrigees (audit_results_ameliorees/),
                         compare a l'audit des sources, et bilans des DAG amelioration_*.
"""
from datetime import datetime
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

RACINE = Path(__file__).resolve().parent.parent
RESULTATS = RACINE / "dags" / "data" / "output" / "audit_results"
# Ré-audit des copies améliorées (DAG d'audit lancés avec {"donnees": "ameliorees"}).
RESULTATS_AMELIOREES = RACINE / "dags" / "data" / "output" / "audit_results_ameliorees"
VUES = {"Sources d'origine": RESULTATS, "Après amélioration": RESULTATS_AMELIOREES}
AUDITS = {
    "conformite": ("audit_conformite.csv", "mesure_conformite"),
    "completude": ("audit_completude.csv", "metrique_completude"),
    "heterogeneite": ("audit_heterogeneite.csv", "mesure_heterogeneite_granularite"),
    "doublons": ("audit_doublons.csv", "metrique_doublons_semantiques"),
    "coherence": ("audit_coherence.csv", "mesure_coherence"),
}
# Bilans avant/après écrits par les DAG amelioration_* (un fichier par dimension).
BILANS = RESULTATS / "amelioration"
ORDRE_DIMENSIONS = ["Conformité", "Hétérogénéité", "Complétude", "Cohérence", "Doublons"]

# Ce que mesure chaque section, en une phrase.
EXPLICATIONS = {
    "conformite": "Part des valeurs au bon format (code postal à 5 chiffres) "
                  "ou présentes dans le référentiel CSP.",
    "completude": "Part des lignes où l'attribut est renseigné.",
    "heterogeneite": "Conversion des consommations en nombre, et rattachement des compteurs "
                     "à un seul IRIS. La comparaison des échelles est dans la tuile du haut.",
    "doublons": "Paires de valeurs dont la similarité de Levenshtein dépasse le seuil.",
    "coherence": "Part des lignes qui ne contredisent ni leur table, ni une autre source.",
}

LIBELLES_MESURES = {
    "Conformite_Code_Postal": "Code postal",
    "Conformite_Referentiel_CSP_Brute": "CSP brute",
    "Conformite_Referentiel_CSP_Normalisee": "CSP après correspondance",
    "Echelle_Conversion_Numerique": "Conversion en nombre",
    "Granularite_Rues_Multi_IRIS": "Rues à un seul IRIS",
    "Granularite_Consommations_IRIS_Ambigu": "Compteurs à IRIS non ambigu",
    "Coherence_Salaire_Min_Moyen_Max": "Salaire min ≤ moyen ≤ max",
    "Coherence_Adresse_Personne_Compteur": "Adresse liée à un compteur",
    "Coherence_Rue_Compteur_IRIS": "Rue présente dans IRIS",
    "Coherence_CSP_Identite_Paris_Evry": "Même CSP à Paris et à Évry",
}
LIBELLES_TABLES = {
    "Consommation_Paris": "Paris",
    "Consommation_Evry": "Évry",
    "Population_Paris": "Paris",
    "Population_Evry": "Évry",
    "IRIS": "Référentiel",
    "CSP": "Référentiel",
    "Population_Paris;Population_Evry": "Paris et Évry",
    "Consommation_Paris;Consommation_Evry": "Paris et Évry",
    "Population;Consommation": "Toutes les tables",
}
# Provenance de chaque mesure : table(s) et colonne(s) lues, {t} = table testée.
SOURCES_MESURES = {
    "Conformite_Code_Postal": "{t}.Code_Postal",
    "Conformite_Referentiel_CSP_Brute": "{t}.CSP → CSP.ID_CSP",
    "Conformite_Referentiel_CSP_Normalisee": "{t}.CSP → Correspondance_CSP → CSP.ID_CSP",
    "Echelle_Conversion_Numerique": "{t}.NB_KW_Jour",
    "Granularite_Rues_Multi_IRIS": "IRIS.ID_Rue → IRIS.ID_IRIS",
    "Granularite_Consommations_IRIS_Ambigu": "{t}.Nom_Rue → IRIS.ID_IRIS",
    "Coherence_Salaire_Min_Moyen_Max": "CSP.Salaire_Min, Salair_Moyen, Salaire_Max",
    "Coherence_Adresse_Personne_Compteur": "{t}.Adresse ↔ {c}",
    "Coherence_Rue_Compteur_IRIS": "{t}.Nom_Rue → IRIS.ID_Rue",
    "Coherence_CSP_Identite_Paris_Evry": "Population_Paris.CSP ↔ Population_Evry.CSP",
}
LIBELLES_ATTRIBUTS = {
    "NB_KW_Jour": "Consommation",
    "ID_Adr": "Identifiant du compteur",
    "Adresse": "Adresse",
    "Salaire_Moyen": "Salaire moyen",
    "Salair_Moyen": "Salaire moyen",
}

# Lignes de l'hétérogénéité affichées dans la tuile, pas dans le graphique.
MESURES_ECHELLE = ("Echelle_Ratio_Medianes_Paris_Evry", "Echelle_Meme_Echelle_Paris_Evry")

ETAT_ATTEINT = "100 %"
ETAT_SOUS = "Moins de 100 %"
COULEURS_ETATS = {ETAT_ATTEINT: "#0ca30c", ETAT_SOUS: "#ec835a"}
ENCRE = "#0b0b0b"
ENCRE_SECONDAIRE = "#52514e"
GRIS_AVANT = "#8a8984"
GRILLE = "#e1e0d9"
AXE = "#c3c2b7"


# --- Chargement ---------------------------------------------------------------

def trouver_audit(nom_fichier, dossier, racine):
    """Priorite au CSV produit par le DAG ; pour les sources, sinon une copie a la racine du projet."""
    candidats = [racine / dossier / nom_fichier]
    if racine == RESULTATS:
        candidats.append(RACINE / nom_fichier)
    for chemin in candidats:
        if chemin.is_file():
            return chemin
    return None


def charger_audits(racine):
    donnees, sources, absents = {}, [], []
    for cle, (nom_fichier, dag) in AUDITS.items():
        chemin = trouver_audit(nom_fichier, cle, racine)
        if chemin is None:
            absents.append((nom_fichier, dag))
            continue
        donnees[cle] = pd.read_csv(chemin, encoding="utf-8-sig")
        sources.append((nom_fichier, chemin, datetime.fromtimestamp(chemin.stat().st_mtime)))
    return donnees, sources, absents


def charger_bilans():
    """Concatene les bilans avant/apres des DAG d'amelioration deja lances."""
    fichiers = sorted(BILANS.glob("bilan_*.csv")) if BILANS.is_dir() else []
    if not fichiers:
        return None
    return pd.concat([pd.read_csv(f, encoding="utf-8-sig", dtype=str) for f in fichiers],
                     ignore_index=True).fillna("")


# --- Mise en forme ------------------------------------------------------------

def nombre(valeur, decimales=2):
    """Format francais : 1 590 ; 58,33 ; 100."""
    # float() : Seuil_Alerte melange du texte et des nombres, pandas le lit donc en texte.
    texte = f"{float(valeur):,.{decimales}f}".replace(",", " ").replace(".", ",")
    return texte.rstrip("0").rstrip(",") if "," in texte else texte


def pct(valeur):
    return f"{nombre(valeur)} %"


def valeur_lisible(texte):
    """Nombre au format francais, texte laisse tel quel."""
    try:
        return nombre(float(texte))
    except (TypeError, ValueError):
        return texte


def table_lisible(table):
    return LIBELLES_TABLES.get(table, table)


def pluriel(nb, mot):
    return f"{nb} {mot}{'s' if nb > 1 else ''}"


def source_mesure(nom, table):
    """« Consommation_Paris.Code_Postal » : table et colonne(s) d'où vient la mesure."""
    modele = SOURCES_MESURES.get(nom, "{t}")
    return modele.format(t=table, c=table.replace("Population", "Consommation"))


def avec_source(libelles, sources):
    """Libellé lisible sur la 1re ligne, provenance sur la 2e (séparées par « | »)."""
    return pd.DataFrame({"libelle": libelles, "source": sources,
                         "mesure": [f"{l}|{s}" for l, s in zip(libelles, sources)]})


def lignes_conformite(df):
    """Format commun conformite / heterogeneite / coherence : mesure, taux, detail."""
    lignes = avec_source(
        [f"{LIBELLES_MESURES.get(m, m)} · {table_lisible(t)}" for m, t in zip(df["Nom_Mesure"], df["Table_Testee"])],
        [source_mesure(m, t) for m, t in zip(df["Nom_Mesure"], df["Table_Testee"])])
    lignes["taux"] = df["Taux_Conformite_Pct"].values
    lignes["detail"] = [f"{pluriel(int(e), 'ligne')} en écart sur {int(n)}"
                        for e, n in zip(df["Nb_Erreurs"], df["Nb_Lignes_Total"])]
    return lignes


def lignes_completude(df):
    lignes = avec_source(
        [f"{LIBELLES_ATTRIBUTS.get(a, a)} · {table_lisible(t)}"
         for a, t in zip(df["attribut_audite"], df["table_auditee"])],
        [f"{t}.{'Salair_Moyen' if a == 'Salaire_Moyen' else a}"
         for a, t in zip(df["attribut_audite"], df["table_auditee"])])
    lignes["taux"] = df["taux_completude_pct"].values
    lignes["detail"] = [f"{nombre(m)} % de valeurs manquantes" for m in df["taux_valeurs_manquantes_pct"]]
    return lignes


def preparer(audits):
    """Lignes de chaque graphique, a partir des CSV d'audit."""
    lignes = {}
    if "conformite" in audits:
        lignes["conformite"] = lignes_conformite(audits["conformite"])
    if "completude" in audits:
        lignes["completude"] = lignes_completude(audits["completude"])
    if "heterogeneite" in audits:
        h = audits["heterogeneite"]
        lignes["heterogeneite"] = lignes_conformite(h[~h["Nom_Mesure"].isin(MESURES_ECHELLE)])
    if "coherence" in audits:
        lignes["coherence"] = lignes_conformite(audits["coherence"])
    return lignes


# --- Graphiques et tuiles -----------------------------------------------------

def graphique_taux(lignes, avant=None):
    """Barres horizontales de 0 a 100 %, une par mesure, valeur affichee au bout.

    avant : lignes de l'audit des sources ; leur taux est marque par un trait gris.
    Une mesure sans ligne testee (taux vide, ex. aucune personne dans les deux villes
    apres dedoublonnage) n'a pas de sens en pourcentage : elle n'est pas tracee.
    """
    df = lignes.dropna(subset=["taux"]).copy()
    if avant is not None:
        df = df.merge(avant[["mesure", "taux"]].rename(columns={"taux": "taux_avant"}),
                      on="mesure", how="left")
    df["etat"] = df["taux"].map(lambda t: ETAT_ATTEINT if t >= 100 else ETAT_SOUS)
    df["valeur"] = df["taux"].map(pct)
    # Deux lignes par étiquette : le libellé, puis la table et la colonne d'origine.
    y = alt.Y("mesure:N", sort=None, title=None,
              axis=alt.Axis(labelLimit=320, labelColor=ENCRE_SECONDAIRE, labelFontSize=12,
                            labelLineHeight=15, labelExpr="split(datum.label, '|')",
                            ticks=False, domainColor=AXE))
    infobulle = [alt.Tooltip("libelle:N", title="Mesure"), alt.Tooltip("source:N", title="Table.colonne"),
                 alt.Tooltip("valeur:N", title="Taux"), alt.Tooltip("detail:N", title="Détail")]
    if avant is not None:
        infobulle.append(alt.Tooltip("taux_avant:Q", title="Avant amélioration (%)", format=".2f"))
    barres = alt.Chart(df).mark_bar(size=18, cornerRadiusEnd=4).encode(
        x=alt.X("taux:Q", title=None, scale=alt.Scale(domain=[0, 100], nice=False),
                axis=alt.Axis(values=[0, 25, 50, 75, 100], labelColor=ENCRE_SECONDAIRE,
                              gridColor=GRILLE, domainColor=AXE, tickColor=AXE,
                              labelExpr="datum.value + ' %'")),
        y=y,
        color=alt.Color("etat:N", title=None,
                        scale=alt.Scale(domain=list(COULEURS_ETATS), range=list(COULEURS_ETATS.values())),
                        legend=alt.Legend(orient="bottom", labelColor=ENCRE_SECONDAIRE, labelFontSize=12)),
        tooltip=infobulle,
    )
    calques = [barres]
    if avant is not None:
        # Trait gris : valeur avant amélioration, pour voir le chemin parcouru.
        calques.append(alt.Chart(df.dropna(subset=["taux_avant"])).mark_tick(
            color=GRIS_AVANT, thickness=3, size=26).encode(x="taux_avant:Q", y=y, tooltip=infobulle))
    calques.append(alt.Chart(df).mark_text(align="left", dx=6, color=ENCRE, fontSize=13).encode(
        x="taux:Q", y=y, text="valeur:N", tooltip=infobulle))
    # La marge de droite garde la place des valeurs, a toutes les largeurs d'ecran.
    return alt.layer(*calques).properties(
        height=len(df) * 44 + 10, padding={"left": 5, "top": 5, "bottom": 5, "right": 62},
    ).configure_view(stroke=None)


def tuile(colonne, titre, valeur, ok, message, delta=None, delta_color="normal"):
    with colonne.container(border=True):
        st.metric(titre, valeur, delta=delta, delta_color=delta_color)
        st.markdown(f"{':material/check_circle:' if ok else ':material/warning:'} {message}")


def ecart_points(apres, avant):
    """Écart en points de pourcentage, pour la flèche des tuiles."""
    if avant is None or pd.isna(avant) or pd.isna(apres):
        return None
    ecart = float(apres) - float(avant)
    # Tiret simple : Streamlit ne reconnaît pas le signe moins typographique.
    return f"{'+' if ecart >= 0 else '-'}{nombre(abs(ecart))} pts vs sources" if ecart else "Inchangé"


def tuile_taux(colonne, titre, lignes, avant=None):
    sous = int((lignes["taux"] < 100).sum())
    plus_bas = lignes["taux"].min()
    delta = ecart_points(plus_bas, avant["taux"].min()) if avant is not None else None
    tuile(colonne, f"{titre}, taux le plus bas", pct(plus_bas), sous == 0,
          f"{pluriel(sous, 'mesure')} sur {lignes['taux'].notna().sum()} sous 100 %",
          delta=delta, delta_color="off" if delta == "Inchangé" else "normal")


def ligne_mesure(df, nom):
    """Ligne d'une mesure, absente si une mediane n'est pas calculable."""
    if df is None:
        return None
    lignes = df[df["Nom_Mesure"] == nom]
    return lignes.iloc[0] if len(lignes) else None


def meme_echelle(heterogeneite):
    """(oui/non, rapport des medianes, seuil) depuis le CSV d'heterogeneite."""
    meme = ligne_mesure(heterogeneite, "Echelle_Meme_Echelle_Paris_Evry")
    ratio = ligne_mesure(heterogeneite, "Echelle_Ratio_Medianes_Paris_Evry")
    if meme is None:
        return None
    ok = str(meme["Valeur_Observee"]).strip().lower() == "true"
    return ok, ratio


# --- Sections -----------------------------------------------------------------

def section(cle, titre):
    st.subheader(titre)
    st.caption(EXPLICATIONS[cle])


def afficher_tuiles(audits, lignes, avant_audits, avant_lignes):
    tuiles = st.columns(5)
    avant = avant_lignes or {}
    if "conformite" in lignes:
        tuile_taux(tuiles[0], "Conformité", lignes["conformite"], avant.get("conformite"))
    if "completude" in lignes:
        tuile_taux(tuiles[1], "Complétude", lignes["completude"], avant.get("completude"))
    echelle = meme_echelle(audits.get("heterogeneite"))
    if echelle is not None:
        ok, ratio = echelle
        detail = (f"Rapport des médianes : {nombre(ratio['Valeur_Observee'])} "
                  f"{'≤' if ok else '>'} {nombre(ratio['Seuil_Alerte'], 0)}") if ratio is not None else ""
        delta = None
        if avant_audits is not None and meme_echelle(avant_audits.get("heterogeneite")) is not None:
            delta = f"Sources : {'Oui' if meme_echelle(avant_audits['heterogeneite'])[0] else 'Non'}"
        tuile(tuiles[2], "Même échelle Paris / Évry", "Oui" if ok else "Non", ok, detail,
              delta=delta, delta_color="off")
    if "doublons" in audits:
        d = audits["doublons"]
        nb = int(d["nb_doublons_detectes"].sum())
        delta = None
        if avant_audits is not None and "doublons" in avant_audits:
            ecart = nb - int(avant_audits["doublons"]["nb_doublons_detectes"].sum())
            delta = f"{ecart:+d} vs sources" if ecart else "Inchangé"
        tuile(tuiles[3], "Doublons sémantiques", nombre(nb, 0), nb == 0,
              f"Sur {nombre(d['nb_paires_testees'].sum(), 0)} paires testées",
              delta=delta, delta_color="off" if delta == "Inchangé" else "inverse")
    if "coherence" in lignes:
        tuile_taux(tuiles[4], "Cohérence", lignes["coherence"], avant.get("coherence"))


def afficher_doublons(doublons):
    section("doublons", "Doublons sémantiques")
    vue = pd.DataFrame({
        "Table": doublons["table_auditee"].str.replace(";", " + "),
        "Colonnes": doublons["attributs_audites"].str.replace(";", " + "),
        "Comparés si même": doublons["cle_regroupement"],
        "Paires testées": doublons["nb_paires_testees"],
        "Doublons": [str(d) if p else "Aucune paire à comparer" for d, p in
                     zip(doublons["nb_doublons_detectes"], doublons["nb_paires_testees"])],
    })
    st.dataframe(vue, hide_index=True, width="stretch")
    st.caption(f"Seuil de similarité : {nombre(doublons['seuil_similarite'].iloc[0])}. "
               "La dernière ligne compare Paris et Évry réunis, sans exiger la même adresse.")


def afficher_restes(lignes, doublons, ameliorees):
    """Liste des mesures encore sous 100 %, avec leur detail."""
    st.subheader("Ce qui reste sous 100 %" if ameliorees else "Mesures sous 100 %")
    restes = []
    titres = {"conformite": "Conformité", "completude": "Complétude",
              "heterogeneite": "Hétérogénéité", "coherence": "Cohérence"}
    for cle, titre in titres.items():
        if cle in lignes:
            for _, l in lignes[cle].dropna(subset=["taux"]).iterrows():
                if l["taux"] < 100:
                    restes.append(f"- **{titre}** · {l['libelle']} : **{pct(l['taux'])}** "
                                  f"({l['detail']}) — `{l['source']}`")
    if doublons is not None and int(doublons["nb_doublons_detectes"].sum()):
        restes.append(f"- **Doublons** : **{int(doublons['nb_doublons_detectes'].sum())}** "
                      "paires au-dessus du seuil")
    if restes:
        st.markdown("\n".join(restes))
        if ameliorees:
            st.caption("Ce qui reste demande une information absente des données (adresses, IRIS "
                       "de certaines rues, salaires des CSP 7 et 8) ou n'est pas un défaut (une rue qui traverse deux IRIS) : "
                       "voir le README.")
    else:
        st.success("Toutes les mesures sont à 100 %.")


def afficher_bilans():
    """Bilans des DAG d'amelioration, un onglet par dimension."""
    st.subheader("Améliorations : avant / après")
    st.caption("Chaque DAG `amelioration_*` mesure lui-même sa dimension avant et après correction. "
               "Les corrections sont faites dans des copies (`dags/data/ameliore/`) ; les sources "
               "restent intactes.")
    bilans = charger_bilans()
    if bilans is None:
        st.info("Aucun bilan : lancez `pipeline_qualite` ou les DAG `amelioration_*`.")
        return
    dimensions = [d for d in ORDRE_DIMENSIONS if d in set(bilans["Dimension"])]
    dimensions += sorted(set(bilans["Dimension"]) - set(dimensions))
    for onglet, dimension in zip(st.tabs(dimensions), dimensions):
        with onglet:
            b = bilans[bilans["Dimension"] == dimension]
            vue = pd.DataFrame({
                "Mesure": b["Mesure"],
                "Table": b["Table"].map(table_lisible),
                "Avant": b["Avant"].map(valeur_lisible),
                "Après": b["Apres"].map(valeur_lisible),
                "Objectif": b["Objectif"],
                "Atteint": b["Atteint"].map({"Oui": "✅ Oui", "Non": "⚠️ Non"}).fillna(b["Atteint"]),
            })
            st.dataframe(vue, hide_index=True, width="stretch", height=35 * (len(vue) + 1) + 3)


# --- Page ---------------------------------------------------------------------

def afficher():
    st.set_page_config(page_title="Qualité des données", layout="wide")
    st.title("Qualité des données")
    st.write("Consommation électrique et population de Paris et d'Évry-Courcouronnes.")
    vue = st.radio("Données affichées", list(VUES), horizontal=True)
    ameliorees = VUES[vue] == RESULTATS_AMELIOREES
    if ameliorees:
        st.info("**Après amélioration** : ré-audit des copies corrigées (`dags/data/ameliore/`). "
                "Les flèches des tuiles et les traits gris des graphiques donnent la valeur "
                "de l'audit des sources.", icon=":material/auto_fix_high:")
    else:
        st.info("**Sources d'origine** : audit des fichiers fournis, avant toute correction.",
                icon=":material/inventory_2:")

    audits, sources, absents = charger_audits(VUES[vue])
    for nom_fichier, dag in absents:
        conseil = (f"Lancez `pipeline_qualite`, ou le DAG `{dag}` avec la configuration "
                   '`{"donnees": "ameliorees"}`.' if ameliorees else f"Lancez le DAG `{dag}`.")
        st.warning(f"`{nom_fichier}` est introuvable. {conseil}")
    if not audits:
        st.stop()
    lignes = preparer(audits)

    # En vue « après », l'audit des sources sert de point de comparaison.
    avant_audits = avant_lignes = None
    if ameliorees:
        avant_audits = charger_audits(RESULTATS)[0]
        avant_lignes = preparer(avant_audits)
    avant = avant_lignes or {}

    afficher_tuiles(audits, lignes, avant_audits, avant_lignes)

    gauche, droite = st.columns(2)
    if "conformite" in lignes:
        with gauche:
            section("conformite", "Conformité")
            st.altair_chart(graphique_taux(lignes["conformite"], avant.get("conformite")),
                            theme=None, width="stretch")
    if "completude" in lignes:
        with droite:
            section("completude", "Complétude")
            st.altair_chart(graphique_taux(lignes["completude"], avant.get("completude")),
                            theme=None, width="stretch")

    gauche, droite = st.columns(2)
    if "heterogeneite" in lignes:
        with gauche:
            section("heterogeneite", "Hétérogénéité et granularité")
            st.altair_chart(graphique_taux(lignes["heterogeneite"], avant.get("heterogeneite")),
                            theme=None, width="stretch")
    if "doublons" in audits:
        with droite:
            afficher_doublons(audits["doublons"])

    gauche, droite = st.columns(2)
    if "coherence" in lignes:
        with gauche:
            section("coherence", "Cohérence")
            st.altair_chart(graphique_taux(lignes["coherence"], avant.get("coherence")),
                            theme=None, width="stretch")
    with droite:
        afficher_restes(lignes, audits.get("doublons"), ameliorees)

    # Le bilan avant/après n'a de sens qu'une fois les améliorations faites.
    if ameliorees:
        afficher_bilans()

    with st.expander("Données détaillées"):
        for cle, df in audits.items():
            st.markdown(f"**{AUDITS[cle][0]}**")
            st.dataframe(df, hide_index=True, width="stretch")

    st.caption("Fichiers lus : " + " · ".join(
        f"`{chemin.relative_to(RACINE).as_posix()}` ({date:%d/%m/%Y %H:%M})" for _, chemin, date in sources))


afficher()
