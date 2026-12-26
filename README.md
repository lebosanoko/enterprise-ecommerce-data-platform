# Plateforme Data Engineering E-commerce

**Projet de Data Engineering de bout en bout avec Databricks, PySpark, SQL et GitHub Actions.**

Conception d'une plateforme de données de type entreprise permettant d'ingérer, transformer, contrôler et analyser des données e-commerce, avec orchestration automatisée et déploiement CI/CD.

## Présentation du projet

Ce projet consiste à construire une plateforme de données de bout en bout reposant sur l'architecture Medallion (Bronze, Silver et Gold).

Il couvre les principales étapes du cycle de vie de la donnée :

- Ingestion des données brutes.
- Nettoyage et transformation des données.
- Contrôles de qualité et gestion des données rejetées.
- Production d'indicateurs métier et d'analyses.
- Expérimentations de Machine Learning.
- Orchestration des traitements.
- Tests automatisés et déploiement CI/CD.

**Important :** toutes les données utilisées dans ce projet sont synthétiques. Les indicateurs financiers présentés sont illustratifs et ne correspondent pas aux résultats d'une entreprise réelle.

## Tableaux de bord Power BI

Le projet comprend des tableaux de bord Power BI permettant d'explorer les performances commerciales, les clients et les produits.

### Analyse des ventes

![Analyse des ventes](screenshots/sales-performance.png)

### Analyse des clients

![Analyse des clients](screenshots/analyst_client.png)

### Analyse des produits

![Analyse des produits](screenshots/analyst_produits.png)

## Résultats clés du projet

| Indicateur | Résultat |
|---|---:|
| Lignes ingérées en Bronze | 30 012 |
| Lignes transformées en Silver | 30 000 |
| Lignes dans la table Gold `fact_sales` | 56 300 |
| Contrôles qualité réussis | 6 / 6 |
| Exécutions de tâches réussies | 6 / 6 |
| Taux de réussite des exécutions suivies | 100 % |
| Commandes livrées | 21 549 |
| Chiffre d'affaires net livré | 20 729 362,32 € |
| Marge brute livrée | 7 348 926,81 € |
| Taux de marge brute | 35,45 % |

Les mesures Power BI ont été rapprochées des valeurs de référence calculées dans la couche Gold de Databricks.

## Architecture technique

```mermaid
flowchart TD
    A["Données e-commerce CSV synthétiques"] --> B["Couche Bronze"]
    B --> C["Couche Silver"]
    C --> D["Couche Gold"]
    C --> Q["Tables de quarantaine"]
    D --> E["Analyses métier et KPI"]
    C --> F["Expérimentations Machine Learning"]
    G["Databricks Workflows"] --> B
    G --> C
    G --> D
    G --> H["Contrôles qualité"]
    I["GitHub Actions CI/CD"] --> J["Databricks Asset Bundles"]
    J --> G
```

## Technologies utilisées

| Domaine | Technologies |
|---|---|
| Plateforme Data | Databricks |
| Traitement des données | Apache Spark, PySpark |
| Langage de requête | SQL |
| Architecture | Medallion Architecture |
| Qualité des données | PySpark, règles de validation, tables de quarantaine |
| Visualisation | Power BI |
| Machine Learning | PySpark MLlib |
| Développement | Python |
| Tests | Pytest |
| CI/CD | GitHub Actions |
| Déploiement | Databricks Asset Bundles |
| Versioning | Git, GitHub |

## Architecture des données

### 1. Bronze – Ingestion des données brutes

Six jeux de données CSV synthétiques sont ingérés dans la couche Bronze :

- Customers
- Products
- Orders
- Order Items
- Inventory
- Payments

Les données sources sont conservées avec des métadonnées d'ingestion afin de faciliter leur traçabilité.

### 2. Silver – Nettoyage et transformation

La couche Silver applique plusieurs traitements :

- Suppression des doublons.
- Gestion des valeurs manquantes.
- Validation des règles métier.
- Contrôle des types et de la cohérence des données.
- Mise en quarantaine des enregistrements invalides.

Les données rejetées, notamment les produits, lignes de commande et paiements invalides, sont conservées dans des tables dédiées plutôt que supprimées silencieusement.

### 3. Gold – Analyses et indicateurs métier

La couche Gold met à disposition des tables analytiques et des indicateurs destinés aux besoins métier :

- Performances des ventes par statut de commande.
- Évolution mensuelle des ventes.
- Ventes par catégorie de produits.
- Ventes par canal.
- Performance des clients.
- Performance des produits.

## Qualité des données et supervision

La plateforme intègre des mécanismes de contrôle et de suivi :

- Détection des doublons.
- Vérification des valeurs manquantes.
- Détection des quantités et montants invalides.
- Gestion des données en quarantaine.
- Suivi des exécutions du pipeline.
- Suivi des durées et des échecs de traitement.

L'historique des exécutions des workflows Databricks permet de suivre le fonctionnement de la plateforme.

Sur l'historique validé, les six exécutions de tâches suivies ont réussi, sans échec, et les six contrôles qualité ont été validés.

## Expérimentations Machine Learning

Un volet Machine Learning explore la prédiction du risque d'annulation et de retour des commandes.

Les expérimentations comprennent :

- Régression logistique.
- Random Forest.
- Pondération des classes.
- Séparation aléatoire et chronologique des jeux d'entraînement et de test.
- Évaluation avec Precision, Recall, F1-score, ROC-AUC et PR-AUC.

**Retour d'expérience :** les modèles ont présenté des performances prédictives limitées, proches d'un classement aléatoire. Ce constat souligne l'importance de la qualité des données, de la pertinence des variables et d'une évaluation réaliste avant toute mise en production.

## Orchestration des traitements

Un workflow Databricks orchestre quatre tâches séquentielles :

1. `01_Bronze_Ingestion` – ingestion des données brutes.
2. `02_Silver_Transformation` – nettoyage et transformation.
3. `03_Gold_Analytics` – génération des tables analytiques.
4. `04_Data_Quality_Checks` – exécution des contrôles qualité.

Le workflow est planifié quotidiennement à **07 h 00 (Europe/Paris)**.

Les quatre tâches ont été exécutées avec succès lors de la validation du pipeline.

## Automatisation CI/CD

GitHub Actions automatise les étapes de validation et de déploiement :

1. Récupération du dépôt GitHub.
2. Configuration de Python.
3. Vérification de la syntaxe Python.
4. Exécution des tests automatisés avec Pytest.
5. Validation du bundle Databricks.
6. Déploiement du bundle sur Databricks.

Le déploiement est déclenché par les modifications publiées sur la branche `main`, selon la configuration du workflow.

Les informations d'authentification Databricks sont gérées à l'aide des GitHub Secrets.

## Structure du dépôt

```text
enterprise-ecommerce-data-platform/
│
├── .github/
│   └── workflows/
│       ├── ci.yml
│       ├── cd.yml
│       ├── bind-job.yml
│       ├── plan.yml
│       └── deploy.yml
│
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_analytics.py
│   └── 04_data_quality_checks.py
│
├── data/
├── sql/
├── screenshots/
├── docs/
├── src/
│   └── data_quality.py
│
├── tests/
│   └── test_data_quality.py
│
└── databricks.yml
```

## Installation et exécution

### Prérequis

- Un workspace Databricks.
- Databricks CLI.
- Python 3.11 ou version ultérieure.
- Un compte GitHub.

### 1. Cloner le dépôt

```bash
git clone https://github.com/lebosanoko/enterprise-ecommerce-data-platform.git

cd enterprise-ecommerce-data-platform
```

### 2. Installer les dépendances et lancer les tests

```bash
pip install pytest
python -m pytest tests/ -v
```

### 3. Valider le bundle Databricks

```bash
databricks bundle validate --target dev
```

### 4. Déployer sur Databricks

Après avoir configuré les informations d'authentification Databricks de manière sécurisée :

```bash
databricks bundle deploy --target dev
```

## Bonnes pratiques d'ingénierie mises en œuvre

- Séparation des couches de données brutes, nettoyées et analytiques.
- Définition explicite des règles de qualité.
- Mise en quarantaine des données invalides plutôt que leur suppression silencieuse.
- Orchestration séquentielle des traitements.
- Tests automatisés Python.
- Gestion des notebooks avec Git.
- Configuration des jobs et de l'infrastructure sous forme de code.
- Automatisation du processus CI/CD.

## Améliorations envisagées

- Ajouter des tests d'intégration automatisés pour les transformations Spark.
- Renforcer l'authentification avec un compte de service dédié et OAuth.
- Améliorer les performances prédictives du modèle avec des données plus représentatives.
- Développer les mécanismes de supervision et d'alertes.
- Étendre le déploiement à des environnements de développement et de production distincts.

## Auteur

**Projet de portfolio Data Engineering**

Technologies : Databricks · PySpark · Python · SQL · Power BI · GitHub Actions · CI/CD

GitHub : https://github.com/lebosanoko