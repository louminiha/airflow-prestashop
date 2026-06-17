from datetime import datetime, timedelta
import os

import pandas as pd
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from prestashop_extractor import (
    extract_carts,
    extract_customers,
    extract_orders,
    extract_products,
    extract_satisfaction_data,
    extract_stock,
)
from report import send_daily_report
import sqlalchemy

POSTGRES_USER = os.environ.get("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "mimi")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "host.docker.internal")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "prestashop_bi_db")

def transform_and_cross_data():
    """Logique de transformation (Croisement et Schéma en Étoile)"""
    print("Début de la transformation...")
    df_orders = pd.read_csv("/opt/airflow/config/raw_orders.csv")
    
    df_carts = pd.read_csv("/opt/airflow/config/raw_carts.csv")
    df_reviews = pd.read_csv("/opt/airflow/config/raw_reviews.csv")
    df_products = pd.read_csv("/opt/airflow/config/raw_products.csv")
    df_stock = pd.read_csv("/opt/airflow/config/raw_stock.csv")
    # regrrouper tous les stocks par produit pour avoir la quantité totale en stock
    # df_stock = df_stock.groupby("id_product", as_index=False)["quantity"].sum()
    df_stock = df_stock.drop_duplicates(subset= "id_product", keep= "first")
    # --- PRÉPARATION DES TYPES ---
    df_orders["id_product"] = df_orders["id_product"].astype(int)
    df_orders["id_customer"] = df_orders["id_customer"].astype(int)
    df_reviews["product_id"] = df_reviews["product_id"].astype(int)
    df_reviews["client_id"] = df_reviews["client_id"].astype(int)
    df_stock["id_product"] = df_stock["id_product"].astype(int)
    step1 = pd.merge(
        df_orders,
        df_reviews,
        left_on=["id_product", "id_customer"],
        right_on=["product_id", "client_id"],
        how="left",
    )

    step2 = pd.merge(
        step1,
        df_products[["id", "price", "wholesale_price", "name"]],
        left_on="id_product",
        right_on="id",
        how="left",
    )
    step2["marge_vente_obtenue"] = step2["product_quantity"].astype(float) * (
        step2["price"].astype(float) - step2["wholesale_price"].astype(float)
    )
    step3 = pd.merge(
        step2,
        df_stock[["id_product", "quantity"]],
        left_on="id_product",
        right_on="id_product",
        how="left",
    )
    # step4 = pd.merge(
    #     step3,
    #     df_carts[["id_cart", "id_cart_row"]],
    #     left_on="id_cart",
    #     right_on="id_cart",
    #     how="left",
    # )
    step4 = pd.merge(
        step3,
        df_carts[["id_cart", "id_product", "id_product_attribute", "id_cart_row"]],
        on=["id_cart", "id_product", "id_product_attribute"],
        how="left",
    )
    # --- FACT_VENTES FINAL ---
    base = step4.copy()

    fact_ventes_final = pd.DataFrame({
        "id_vente_detail_key": base["id_order_detail"],
        "id_vente_key": base["id_order"],
        "date_key": pd.to_datetime(base["date_add"]).dt.strftime("%Y%m%d"),
        "customer_key": base["id_customer"],
        "id_cart_key": base["id_cart"],
        "id_cart_detail_key": base["id_cart_row"],
        "product_key": base["id_product"],
        "quantite_vendue": base["product_quantity"],
        "montant_vente_ht": base["total_paid_tax_excl"] * base["product_quantity"],
        "marge_vente_obtenue": base["marge_vente_obtenue"],
        "note_satisfaction": base["note_satisfaction"],
        "stock_actuel": base["quantity"]
    })
    fact_ventes_final.to_csv("/opt/airflow/config/fact_ventes.csv", index=False)

    # --- FACT_PANIERS ---
    paniers_abandonnees = df_carts[~df_carts["id_cart"].isin(df_orders["id_cart"])]
    fact_abandon_final = pd.DataFrame(
        {
            "id_panier_detail_key": paniers_abandonnees["id_cart_row"],
            "id_panier_key": paniers_abandonnees["id_cart"],
            "date_key": pd.to_datetime(paniers_abandonnees["date_add"]).dt.strftime(
                "%Y%m%d"
            ),
            "customer_key": paniers_abandonnees["id_customer"],
            "product_key": paniers_abandonnees["id_product"],
            "quantite": paniers_abandonnees["quantity"],
        }
    )
    fact_abandon_final.to_csv(
        "/opt/airflow/config/fact_paniers_abandonnes.csv", index=False
    )
    print("Transformations terminées.")


def load_to_bi_warehouse():
    """Chargement des données extraites dans l'entrepôt PostgreSQL"""
    print("Début du chargement dans PostgreSQL...")
    
    connection_string = f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    engine = sqlalchemy.create_engine(connection_string)
    
    print("Nettoyage complet de la base de données (DROP & CREATE SCHEMA)...")
    with engine.connect() as conn:
        with conn.execution_options(isolation_level="AUTOCOMMIT") as autoc_conn:
            autoc_conn.execute(sqlalchemy.text("DROP SCHEMA IF EXISTS public CASCADE;"))
            autoc_conn.execute(sqlalchemy.text("CREATE SCHEMA public;"))
            autoc_conn.execute(sqlalchemy.text("GRANT ALL ON SCHEMA public TO public;"))
    print("Base de données vidée avec succès.")

    # Liste des couples (Nom du fichier CSV, Nom de la table SQL cible)
    files_to_load = [
            ('raw_orders.csv', 'stg_prestashop_orders', 'id_order_detail'),
            ('raw_carts.csv', 'stg_prestashop_carts', 'id_cart_row'), 
            ('raw_products.csv', 'stg_prestashop_products', 'id'),
            ('raw_stock.csv', 'stg_prestashop_stock', 'id'),
            ('raw_customers.csv', 'stg_prestashop_customers', 'id'),
            ('raw_reviews.csv', 'stg_satisfaction_reviews', 'id_review'),
            ('fact_ventes.csv', 'fact_ventes', 'id_vente_detail_key'),
            ('fact_paniers_abandonnes.csv', 'fact_paniers_abandonnes', 'id_panier_detail_key')
        ]
    
    input_dir = '/opt/airflow/config'
    
    for file_name, table_name, pk_column in files_to_load:
        file_path = os.path.join(input_dir, file_name)
        
        if os.path.exists(file_path):
            print(f"Chargement de {file_name} vers la table {table_name}...")
            df = pd.read_csv(file_path)
            
            df.to_sql(table_name, engine, if_exists='replace', index=False)
            
            if pk_column and pk_column in df.columns:
                print(f"Définition de la clé primaire '{pk_column}' sur {table_name}...")
                with engine.connect() as conn:
                    with conn.execution_options(isolation_level="AUTOCOMMIT") as autoc_conn:
                        # On force la colonne à être NOT NULL (obligatoire pour une PK) puis on ajoute la PK
                        autoc_conn.execute(sqlalchemy.text(f"ALTER TABLE {table_name} ALTER COLUMN {pk_column} SET NOT NULL;"))
                        autoc_conn.execute(sqlalchemy.text(f"ALTER TABLE {table_name} ADD PRIMARY KEY ({pk_column});"))
            
            print(f"Table {table_name} mise à jour avec succès ({len(df)} lignes).")
        else:
            print(f" ⚠️ Fichier ignoré (introuvable) : {file_path}")
            
    print(" Chargement dans l'entrepôt BI terminé avec succès !")


# CONFIGURATION DU DAG
default_args = {
    "owner": "miharisoa",
    "depends_on_past": False,
    "start_date": datetime(2026, 6, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "pipeline_prestashop_clean",
    default_args=default_args,
    description="Pipeline BI PrestaShop granulaire et parallèle",
    schedule="@daily",
    catchup=False,
) as dag:
    # 1. Déclaration des Tâches d'Extraction (Tournent en parallèle)
    task_extract_orders = PythonOperator(
        task_id="extract_orders", python_callable=extract_orders
    )

    task_extract_carts = PythonOperator(
        task_id="extract_carts", python_callable=extract_carts
    )

    task_extract_products = PythonOperator(
        task_id="extract_products", python_callable=extract_products
    )

    task_extract_stock = PythonOperator(
        task_id="extract_stock", python_callable=extract_stock
    )

    task_extract_customers = PythonOperator(
        task_id="extract_customers", python_callable=extract_customers
    )

    task_extract_satisfaction = PythonOperator(
        task_id="extract_satisfaction", python_callable=extract_satisfaction_data
    )

    # 2. Tâches de Transformation et Chargement
    task_transform = PythonOperator(
        task_id="transform_and_cross", python_callable=transform_and_cross_data
    )

    task_load = PythonOperator(
        task_id="load_to_warehouse", python_callable=load_to_bi_warehouse
    )

    extractions = [
        task_extract_orders,
        task_extract_carts,
        task_extract_products,
        task_extract_stock,
        task_extract_customers,
        task_extract_satisfaction,
    ]

    # 3. Rapport par email
    task_send_report = PythonOperator(
        task_id="send_report", python_callable=send_daily_report
    )

    extractions >> task_transform >> task_load >> task_send_report
