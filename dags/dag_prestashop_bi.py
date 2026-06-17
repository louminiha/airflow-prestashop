from datetime import datetime, timedelta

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


def transform_and_cross_data():
    """Logique de transformation (Croisement et Schéma en Étoile)"""
    print("Début de la transformation...")
    df_orders = pd.read_csv("/opt/airflow/config/raw_orders.csv")
    df_carts = pd.read_csv("/opt/airflow/config/raw_carts.csv")
    df_reviews = pd.read_csv("/opt/airflow/config/raw_reviews.csv")
    df_products = pd.read_csv("/opt/airflow/config/raw_products.csv")

    # --- PRÉPARATION DES TYPES ---
    df_orders["id_product"] = df_orders["id_product"].astype(int)
    df_orders["id_customer"] = df_orders["id_customer"].astype(int)
    df_reviews["product_id"] = df_reviews["product_id"].astype(int)
    df_reviews["client_id"] = df_reviews["client_id"].astype(int)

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

    # --- FACT_VENTES FINAL ---
    fact_ventes_final = pd.DataFrame(
        {
            "id_vente_key": step2["id_order"],
            "date_key": pd.to_datetime(step2["date_add"]).dt.strftime("%Y%m%d"),
            "customer_key": step2["id_customer"],
            "id_cart_key": step2["id_cart"],
            "product_key": step2["id_product"],
            "quantite_vendue": step2["product_quantity"],
            "montant_vente_ht": step2["total_paid_tax_excl"]
            * step2["product_quantity"],
            "marge_vente_obtenue": step2["marge_vente_obtenue"],
            "note_satisfaction": step2["note_satisfaction"],
        }
    )
    fact_ventes_final.to_csv("/opt/airflow/config/fact_ventes.csv", index=False)

    # --- FACT_PANIERS ---
    paniers_abandonnees = df_carts[~df_carts["id_cart"].isin(df_orders["id_cart"])]
    fact_abandon_final = pd.DataFrame(
        {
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
    print("Chargement dans l'entrepôt BI terminé.")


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
