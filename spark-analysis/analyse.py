import findspark
findspark.init('/opt/spark')

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, count, avg, round, month, year, col
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import os

# Créer le dossier pour les graphiques
os.makedirs('/home/eya/projet_bigdata/static', exist_ok=True)

#  Initialiser Spark 
spark = SparkSession.builder \
    .appName("Brazilian_Ecommerce_Analysis") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print(" Spark initialisé !")

#  Charger les données

path = 'file:///home/eya/brazilian-ecommerce/'
orders = spark.read.csv(path + 'olist_orders_dataset.csv', header=True, inferSchema=True)
items = spark.read.csv(path + 'olist_order_items_dataset.csv', header=True, inferSchema=True)
reviews = spark.read.csv(path + 'olist_order_reviews_dataset.csv', header=True, inferSchema=True)
customers = spark.read.csv(path + 'olist_customers_dataset.csv', header=True, inferSchema=True)
products = spark.read.csv(path + 'olist_products_dataset.csv', header=True, inferSchema=True)
category_trans = spark.read.csv(path + 'product_category_name_translation.csv', header=True, inferSchema=True)

print(" Données chargées !")
print("Nombre de commandes :", orders.count())
print("Nombre de produits commandés :", items.count())
print("Nombre d'avis :", reviews.count())

#  Nettoyage 
orders_clean = orders.filter(col('order_status') == 'delivered') \
                     .filter(col('order_purchase_timestamp').isNotNull())

items_clean = items.filter(col('price').isNotNull()) \
                   .filter(col('price') > 0)

reviews_clean = reviews.filter(col('review_score').isNotNull())

print(" Données nettoyées !")
print("Commandes livrées :", orders_clean.count())

# KPI 1 — CA par mois
print("\n KPI 1 : Chiffre d'affaires par mois")

orders_items = orders_clean.join(items_clean, 'order_id', 'inner')

ca_par_mois = orders_items \
    .withColumn('mois', month('order_purchase_timestamp')) \
    .withColumn('annee', year('order_purchase_timestamp')) \
    .groupBy('annee', 'mois') \
    .agg(round(sum('price'), 2).alias('chiffre_affaires')) \
    .orderBy('annee', 'mois')

ca_par_mois.show(20)

# Graphique KPI 1
ca_pd = ca_par_mois.toPandas()
ca_pd['periode'] = ca_pd['annee'].astype(str) + '-' + ca_pd['mois'].astype(str).str.zfill(2)
ca_pd = ca_pd.sort_values('periode')

plt.figure(figsize=(14, 6))
plt.bar(ca_pd['periode'], ca_pd['chiffre_affaires'], color='steelblue')
plt.title('Chiffre d\'affaires mensuel — Brazilian E-Commerce', fontsize=14)
plt.xlabel('Mois')
plt.ylabel('CA (R$)')
plt.xticks(rotation=45, ha='right')
plt.tight_layout()
plt.savefig('/home/eya/projet_bigdata/static/kpi1_ca_mois.png')
plt.close()
print(" Graphique KPI 1 sauvegardé !")


# KPI 2 — Top 10 catégories
print("\n KPI 2 : Top 10 catégories de produits")

items_products = items_clean.join(products, 'product_id', 'inner') \
                            .join(category_trans, 'product_category_name', 'left')

top_categories = items_products \
    .groupBy('product_category_name_english') \
    .agg(count('order_id').alias('nb_commandes'),
         round(sum('price'), 2).alias('ca_total')) \
    .orderBy('nb_commandes', ascending=False) \
    .limit(10)

top_categories.show()

# Graphique KPI 2
cat_pd = top_categories.toPandas()

plt.figure(figsize=(12, 6))
plt.barh(cat_pd['product_category_name_english'], cat_pd['nb_commandes'], color='coral')
plt.title('Top 10 catégories de produits — Nombre de commandes', fontsize=14)
plt.xlabel('Nombre de commandes')
plt.ylabel('Catégorie')
plt.tight_layout()
plt.savefig('/home/eya/projet_bigdata/static/kpi2_top_categories.png')
plt.close()
print(" Graphique KPI 2 sauvegardé !")

# KPI 3 — Satisfaction clients
print("\n KPI 3 : Satisfaction clients par état")

orders_customers = orders_clean.join(customers, 'customer_id', 'inner')
satisfaction = orders_customers.join(reviews_clean, 'order_id', 'inner')

satisfaction_etat = satisfaction \
    .groupBy('customer_state') \
    .agg(round(avg('review_score'), 2).alias('note_moyenne'),
         count('review_id').alias('nb_avis')) \
    .orderBy('note_moyenne', ascending=False) \
    .limit(10)

satisfaction_etat.show()

# Graphique KPI 3
sat_pd = satisfaction_etat.toPandas()

plt.figure(figsize=(12, 6))
bars = plt.bar(sat_pd['customer_state'], sat_pd['note_moyenne'], color='mediumseagreen')
plt.title('Note moyenne de satisfaction par état brésilien', fontsize=14)
plt.xlabel('État')
plt.ylabel('Note moyenne (/5)')
plt.ylim(0, 5)
for bar, note in zip(bars, sat_pd['note_moyenne']):
    plt.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.05,
             str(note), ha='center', fontsize=9)
plt.tight_layout()
plt.savefig('/home/eya/projet_bigdata/static/kpi3_satisfaction.png')
plt.close()
print(" Graphique KPI 3 sauvegardé !")

print("\n Analyse complète terminée !")
spark.stop()
