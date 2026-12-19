# Enterprise E-commerce – Synthetic CSV Dataset

Jeu de données synthétique pour un projet Databricks Lakehouse d'entreprise.
Aucune donnée personnelle réelle n'est utilisée : les noms sont fictifs et les e-mails utilisent example.com.

## Fichiers
- customers.csv : référentiel clients (customer_id)
- products.csv : catalogue produits (product_id)
- orders.csv : commandes (order_id, customer_id)
- order_items.csv : lignes de commande (order_item_id, order_id, product_id)
- payments.csv : paiements (payment_id, order_id)
- inventory.csv : photographie de stock au 2025-12-31 (product_id, warehouse_id)

## Volumes
- customers : 5 008 lignes (8 doublons ajoutés)
- products : 500 lignes
- orders : 30 012 lignes (12 doublons ajoutés)
- order_items : environ 60 000 lignes
- payments : 30 000 lignes
- inventory : 5 000 lignes

## Période
Commandes et inscriptions couvrent principalement 2021–2025 ; les commandes couvrent 2023–2025.
La table inventory est un snapshot au 2025-12-31.

## Anomalies volontairement introduites pour les exercices de Data Quality
- customers : villes manquantes et doublons
- products : catégories manquantes et coûts négatifs
- orders : canaux de vente manquants et doublons
- order_items : quantités nulles et remises manquantes
- payments : montants négatifs

## Relations
customers.customer_id -> orders.customer_id
orders.order_id -> order_items.order_id
orders.order_id -> payments.order_id
products.product_id -> order_items.product_id
products.product_id -> inventory.product_id

## Note
Données 100 % synthétiques, créées pour l'apprentissage. Les anomalies sont intentionnelles et doivent être détectées/corrigées dans la couche Silver.
