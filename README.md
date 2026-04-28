# Big Data Pipeline — Hadoop & Spark

Projet complet Big Data réalisé dans le cadre du module
Big Data à l'ISAMM (2025/2026).

## Technologies utilisées
- Apache Hadoop 3.2.1 (cluster Docker)
- Apache Spark 3.3.2 + PySpark
- Docker & Docker Compose
- Python 3, Flask, Matplotlib
- Dataset : Brazilian E-Commerce (1.5M lignes)

## Architecture
- Cluster Hadoop : 1 NameNode + 3 DataNodes sur Docker
- MapReduce sur 4 millions de lignes (purchases.txt)
- Analyse PySpark sur dataset Olist (Kaggle)
- Dashboard web Flask

## KPIs analysés
- KPI 1 : Chiffre d affaires mensuel
- KPI 2 : Top 10 categories de produits
- KPI 3 : Satisfaction clients par etat

## Comment lancer
1. cd hadoop-cluster && docker-compose up -d
2. python3 spark-analysis/analyse.py
3. python3 web-app/app.py
4. Ouvrir http://localhost:5000
