# from scipy import io
import io
import os

import pandas as pd
import prestashop_extractor
import requests

# PRESTASHOP_URL = "http://192.168.1.102/prestashop_8.2.6/api"
PRESTASHOP_URL = "http://host.docker.internal/prestashop_8.2.6/api"
API_KEY = "4GLI83VS3KMC3ZCGJV2USMCBR3BGRZML"
SATISFACTION_API_URL = "http://host.docker.internal:8000/reviews"


def get_session():
    session = requests.Session()
    session.auth = (API_KEY, "")
    session.headers.update({"Accept": "application/json", "Host": "localhost"})
    return session


def extract_orders():
    """Extraction des commandes et détails associés"""
    print("Extraction des commandes en cours...")
    session = get_session()
    url = f"{PRESTASHOP_URL}/orders"

    # Préparation des paramètres
    params = {"display": "full", "output_format": "JSON"}

    print(f"Requête API Orders sur : {url}")
    print(f"Authentification utilisée: {session.auth[0][:4]}...")

    response = session.get(url, params=params, timeout=60)
    if response.status_code in [301, 302]:
        redirect_url = response.headers.get("Location")
        print(f"PrestaShop a tenté de rediriger vers : {redirect_url}")
        fixed_url = redirect_url.replace("localhost", "host.docker.internal")
        print(f"Redirection corrigée forcée vers : {fixed_url}")
        response = session.get(fixed_url, timeout=60)
    print(f"URL complète de la requête : {response.url}")
    print(f"Statut de la réponse : {response.status_code}")
    print(f"Début de la réponse text : {response.text[:200]}")

    # Gestion propre des erreurs HTTP
    if response.status_code != 200:
        raise Exception(f"Erreur API Orders ({response.status_code}): {response.text}")

    print(f"Chemin du module prestashop_extractor: {prestashop_extractor.__file__}")

    data = response.json()
    orders_data = data.get("orders", [])

    if isinstance(orders_data, dict):
        orders_list = [orders_data]
    elif isinstance(orders_data, list):
        orders_list = orders_data
    else:
        orders_list = []  # Cas où c'est une chaîne vide ou None

    detailed_orders = []

    for order in orders_list:
        associations = order.get("associations", {})
        order_rows = (
            associations.get("order_rows", []) if isinstance(associations, dict) else []
        )

        if isinstance(order_rows, dict):
            order_rows = [order_rows]

        if order_rows:
            for row in order_rows:
                detailed_orders.append(
                    {
                        "id_order": order.get("id"),
                        "id_order_detail": row.get("id"),
                        "id_cart": order.get("id_cart"),
                        "id_customer": order.get("id_customer"),
                        "date_add": order.get("date_add"),
                        "total_paid_tax_excl": order.get("total_paid_tax_excl"),
                        "id_product": row.get("product_id"),
                        "id_product_attribute": row.get("product_attribute_id"),
                        "product_quantity": row.get("product_quantity"),
                    }
                )

    if detailed_orders:
        df = pd.DataFrame(detailed_orders)

        output_dir = "/opt/airflow/config"
        os.makedirs(output_dir, exist_ok=True)

        output_path = os.path.join(output_dir, "raw_orders.csv")
        df.to_csv(output_path, index=False)
        print(f"Fichier raw_orders.csv enregistré avec succès ({len(df)} lignes).")
    else:
        print("Aucune commande ou détail de commande trouvé.")


def extract_carts():
    """Extraction des paniers complets"""
    print("Extraction des paniers en cours...")
    session = get_session()
    url = f"{PRESTASHOP_URL}/carts?display=full&output_format=JSON"
    response = session.get(url)
    if response.status_code == 200:
        carts_list = response.json().get("carts", [])
        detailed_carts = []
        indice = 1
        for cart in carts_list:
            associations = cart.get("associations", {})
            cart_rows = associations.get("cart_rows", [])
            if cart_rows:
                for row in cart_rows:
                    indice += 1
                    detailed_carts.append(
                        {
                            "id_cart": cart.get("id"),
                            "id_cart_row":indice,
                            "id_customer": cart.get("id_customer"),
                            "id_product_attribute": row.get("id_product_attribute"),
                            "date_add": cart.get("date_add"),
                            "id_product": row.get("id_product"),
                            "quantity": row.get("quantity"),
                        }
                    )
            indice += 1
        pd.DataFrame(detailed_carts).to_csv(
            "/opt/airflow/config/raw_carts.csv", index=False
        )
        print("Fichier raw_carts.csv enregistré.")
    else:
        raise Exception(f"Erreur API Carts: {response.status_code}")


def extract_products():
    """Extraction du catalogue de produits"""
    print("Extraction des produits en cours...")
    session = get_session()
    url = f"{PRESTASHOP_URL}/products?display=full&output_format=JSON"
    response = session.get(url)
    if response.status_code == 200:
        df_products = pd.DataFrame(response.json().get("products", []))
        columns = ["id", "name", "price", "wholesale_price", "active"]
        df_products = df_products[[c for c in columns if c in df_products.columns]]
        df_products.to_csv("/opt/airflow/config/raw_products.csv", index=False)
        print("Fichier raw_products.csv enregistré.")
    else:
        raise Exception(f"Erreur API Products: {response.status_code}")


def extract_stock():
    """Extraction de l'état des stocks physiques"""
    print("Extraction des stocks en cours...")
    session = get_session()
    url = f"{PRESTASHOP_URL}/stock_availables?display=full&output_format=JSON"
    response = session.get(url)
    if response.status_code == 200:
        df_stock = pd.DataFrame(response.json().get("stock_availables", []))
        df_stock.to_csv("/opt/airflow/config/raw_stock.csv", index=False)
        print("Fichier raw_stock.csv enregistré.")
    else:
        raise Exception(f"Erreur API Stock: {response.status_code}")


def extract_customers():
    """Extraction des comptes clients"""
    print("Extraction des clients en cours...")
    session = get_session()
    url = f"{PRESTASHOP_URL}/customers?display=full&output_format=JSON"
    response = session.get(url)
    if response.status_code == 200:
        df_customers = pd.DataFrame(response.json().get("customers", []))
        columns_cust = ["id", "firstname", "lastname", "email", "active"]
        df_customers = df_customers[
            [c for c in columns_cust if c in df_customers.columns]
        ]
        df_customers.to_csv("/opt/airflow/config/raw_customers.csv", index=False)
        print("Fichier raw_customers.csv enregistré.")
    else:
        raise Exception(f"Erreur API Customers: {response.status_code}")


def extract_satisfaction_data():
    """Extraction de la Source B (Appel API qui renvoie du JSON et conversion en CSV)"""
    print("Appel de l'API de satisfaction client...")
    try:
        response = requests.get(SATISFACTION_API_URL, timeout=30)

        print(f"Statut de la réponse Satisfaction : {response.status_code}")
        if response.status_code != 200:
            raise Exception(
                f"Erreur API Satisfaction (Code {response.status_code}): {response.text}"
            )

        json_data = response.json()

        df_satisfaction = pd.DataFrame(json_data)
        # on genere un pk pour le dataframe
        df_satisfaction.insert(0, "id_review", range(1, len(df_satisfaction) + 1))
        output_dir = "/opt/airflow/config"
        os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, "raw_reviews.csv")

        df_satisfaction.to_csv(output_path, index=False)
        print(
            f"Fichier converti et enregistré sous {output_path} ({len(df_satisfaction)} avis récupérés)."
        )

    except Exception as e:
        print(f"Échec de l'extraction ou de la conversion de la satisfaction : {e}")
        raise e
