# Régularité des TGV par liaison — pipeline Big Data sur Onyxia

## Auteurs
- Ralijaona Aina
- Lyagoubi Zyad

## Prérequis
- Un compte sur le Datalab Onyxia (`onyxia.adm.adaltas.cloud`) et son bucket S3 personnel.
- Un service **Jupyter-pyspark** lancé depuis le catalogue (Spark 4, Python, pandas inclus). Ressources suffisantes : 2 CPU, 4 Gi de RAM.
- Le service doit avoir été lancé **depuis moins de 12 h** : passé ce délai, le jeton S3 injecté par Onyxia expire et Spark renvoie `403 Forbidden`.
- Un compte GitHub (jeton d'accès personnel pour `git push`).

## Dataset
| | |
|---|---|
| Nom | Régularité mensuelle TGV par liaisons (AQST), SNCF Voyageurs |
| URL | https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons |
| Licence | Open Data Commons Open Database License (ODbL) |
| Téléchargé le | 27/11/2026 (fichier CSV, séparateur `;`) |
| Taille | 2,77 Mo — 12 907 lignes, 26 colonnes, janvier 2018 à septembre 2026 |

## Problématique
Quelles liaisons TGV sont les moins ponctuelles à l'arrivée, chaque année de 2018 à 2026 ?
Quelle cause de retard domine sur chacune d'elles ?
Le classement est-il stable dans le temps ?

## Chemins S3
| Données | Chemin |
|---|---|
| Brutes | `s3a://user-a-ralijaona-ece/bigdata_project/raw/regularite-mensuelle-tgv-aqst.csv` |
| Nettoyées (Parquet, partitionné par année) | `s3a://user-a-ralijaona-ece/bigdata_project/processed/clean/annee=YYYY/` |
| Dataset final (Parquet) | `s3a://user-a-ralijaona-ece/bigdata_project/processed/final/` |

## Reproduction
1. **Données brutes** : télécharger le CSV depuis l'URL ci-dessus, puis le déposer dans `bigdata_project/raw/` du bucket, via « Stockage de données » sur Onyxia ou depuis un terminal :
   ```bash
   mc cp regularite-mensuelle-tgv-aqst.csv s3/user-a-ralijaona-ece/bigdata_project/raw/
   ```
2. **Code** : dans le terminal du service Jupyter-pyspark :
   ```bash
   cd ~/work && git clone https://github.com/ainaralijaona/bigdata_project.git
   ```
3. **Exécution** : ouvrir `bigdata_project/src/pipeline_tgv.ipynb` et exécuter les cellules dans l'ordre (Kernel → Restart & Run All) :

   | Cellule | Rôle |
   |---|---|
   | 1 | Session Spark locale, lecture du CSV depuis S3 |
   | 2 et 2 bis | Diagnostic qualité (lignes concernées par chaque anomalie) |
   | 3 | Nettoyage, écriture en Parquet dans `processed/clean/` |
   | 4 | Agrégation et classement des liaisons, écriture dans `processed/final/` |
   | 5 | Mesure comparative : même requête sur le CSV et sur le Parquet |
   | 6 | Vérification indépendante : recalcul complet avec pandas, comparaison ligne à ligne |

   Pour un autre compte, remplacer `user-a-ralijaona-ece` par son bucket dans la variable `BASE` et dans le chemin de la cellule 1.
4. **Relance** : les écritures utilisent `mode("overwrite")`, donc relancer tout le notebook régénère `processed/` sans rien supprimer à la main. Durée totale : environ une minute.

**Points d'attention**
- La session Spark est créée avec `spark.hadoop.fs.s3a.path.style.access=true` : sans cette option, le certificat du serveur S3 ne correspond pas et la lecture échoue (`SSLPeerUnverifiedException`). Elle doit être posée avant la création de la session ; en cas de doute, redémarrer le noyau.
- Spark tourne en mode `local[*]` dans le conteneur Jupyter, ce qui évite de créer des exécuteurs Kubernetes soumis au quota du namespace.
- Erreur `403 Forbidden` sur S3 : jeton expiré, supprimer le service et en relancer un neuf.
- Service bloqué au démarrage : quota du namespace atteint, supprimer les autres services puis relancer avec moins de ressources.
- Les captures d'exécution sont dans `evidence/`, numérotées dans l'ordre du pipeline.
