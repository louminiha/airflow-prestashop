"""Email report module for the PrestaShop BI pipeline."""

import os
import smtplib
from datetime import datetime
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

import pandas as pd

REPORT_DIR = "/opt/airflow/config"

SMTP_HOST = os.environ.get("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT = int(os.environ.get("SMTP_PORT", 587))
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
REPORT_RECIPIENT = os.environ.get("REPORT_RECIPIENT", "")
REPORT_SENDER = os.environ.get("REPORT_SENDER", SMTP_USER)


def _load_data():
    """Load all generated CSV files into DataFrames."""
    data = {}
    files = {
        "fact_ventes": "fact_ventes.csv",
        "fact_paniers": "fact_paniers_abandonnes.csv",
        "raw_products": "raw_products.csv",
        "raw_customers": "raw_customers.csv",
        "raw_stock": "raw_stock.csv",
        "raw_reviews": "raw_reviews.csv",
    }
    for key, filename in files.items():
        path = os.path.join(REPORT_DIR, filename)
        if os.path.exists(path):
            data[key] = pd.read_csv(path)
        else:
            data[key] = pd.DataFrame()
    return data


def _compute_summary(data: dict) -> dict:
    """Compute summary statistics from the pipeline output."""
    summary = {
        "date": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "total_orders": 0,
        "total_revenue": 0.0,
        "total_margin": 0.0,
        "total_units_sold": 0,
        "unique_customers": 0,
        "avg_satisfaction": None,
        "abandoned_carts": 0,
        "abandoned_cart_items": 0,
        "top_products": [],
        "low_stock_count": 0,
    }

    fv = data.get("fact_ventes", pd.DataFrame())
    if not fv.empty:
        summary["total_orders"] = int(fv["id_vente_key"].nunique())
        summary["total_revenue"] = round(float(fv["montant_vente_ht"].sum()), 2)
        summary["total_margin"] = round(float(fv["marge_vente_obtenue"].sum()), 2)
        summary["total_units_sold"] = int(fv["quantite_vendue"].sum())
        summary["unique_customers"] = int(fv["customer_key"].nunique())

        # Top 5 products by revenue
        prod_rev = (
            fv.groupby("product_key")["montant_vente_ht"]
            .sum()
            .sort_values(ascending=False)
            .head(5)
        )
        # Try to map product IDs to names
        products = data.get("raw_products", pd.DataFrame())
        if (
            not products.empty
            and "id" in products.columns
            and "name" in products.columns
        ):
            name_map = dict(zip(products["id"], products["name"]))
        else:
            name_map = {}
        for pid, rev in prod_rev.items():
            summary["top_products"].append(
                {
                    "id": int(pid),
                    "name": name_map.get(pid, f"Produit #{pid}"),
                    "revenue": round(float(rev), 2),
                }
            )

    # Satisfaction
    reviews = data.get("raw_reviews", pd.DataFrame())
    if not reviews.empty and "note_satisfaction" in reviews.columns:
        summary["avg_satisfaction"] = round(
            float(reviews["note_satisfaction"].mean()), 1
        )

    # Abandoned carts
    fp = data.get("fact_paniers", pd.DataFrame())
    if not fp.empty:
        summary["abandoned_carts"] = int(fp["id_panier_key"].nunique())
        summary["abandoned_cart_items"] = int(fp["quantite"].sum())

    # Low stock (< 5 units)
    stock = data.get("raw_stock", pd.DataFrame())
    if not stock.empty and "quantity" in stock.columns:
        summary["low_stock_count"] = int((stock["quantity"] < 5).sum())

    return summary


def _build_html(summary: dict) -> str:
    """Build an HTML email body from the summary."""
    top_products_rows = ""
    for p in summary["top_products"]:
        top_products_rows += f"""
        <tr>
            <td style="padding:6px 12px;border-bottom:1px solid #eee;">{p["name"]}</td>
            <td style="padding:6px 12px;border-bottom:1px solid #eee;text-align:right;">{p["revenue"]:,.2f} €</td>
        </tr>"""

    satisfaction_display = (
        f"{summary['avg_satisfaction']} / 5"
        if summary["avg_satisfaction"] is not None
        else "N/A"
    )

    html = f"""
    <html>
    <body style="font-family:Arial,sans-serif;color:#333;max-width:640px;margin:0 auto;">
        <h2 style="color:#2c3e50;border-bottom:2px solid #3498db;padding-bottom:8px;">
            Rapport quotidien — Pipeline PrestaShop BI
        </h2>
        <p style="color:#7f8c8d;">Généré le {summary["date"]}</p>

        <h3 style="color:#2c3e50;">Ventes</h3>
        <table style="width:100%;border-collapse:collapse;margin-bottom:20px;">
            <tr>
                <td style="padding:8px 12px;background:#f8f9fa;font-weight:bold;">Commandes</td>
                <td style="padding:8px 12px;background:#f8f9fa;text-align:right;">{summary["total_orders"]}</td>
            </tr>
            <tr>
                <td style="padding:8px 12px;font-weight:bold;">Chiffre d'affaires (HT)</td>
                <td style="padding:8px 12px;text-align:right;">{summary["total_revenue"]:,.2f} €</td>
            </tr>
            <tr>
                <td style="padding:8px 12px;background:#f8f9fa;font-weight:bold;">Marge totale</td>
                <td style="padding:8px 12px;background:#f8f9fa;text-align:right;">{summary["total_margin"]:,.2f} €</td>
            </tr>
            <tr>
                <td style="padding:8px 12px;font-weight:bold;">Unités vendues</td>
                <td style="padding:8px 12px;text-align:right;">{summary["total_units_sold"]}</td>
            </tr>
            <tr>
                <td style="padding:8px 12px;background:#f8f9fa;font-weight:bold;">Clients uniques</td>
                <td style="padding:8px 12px;background:#f8f9fa;text-align:right;">{summary["unique_customers"]}</td>
            </tr>
        </table>

        <h3 style="color:#2c3e50;">Top 5 Produits (par CA)</h3>
        <table style="width:100%;border-collapse:collapse;margin-bottom:20px;">
            <thead>
                <tr style="background:#3498db;color:#fff;">
                    <th style="padding:8px 12px;text-align:left;">Produit</th>
                    <th style="padding:8px 12px;text-align:right;">CA (€)</th>
                </tr>
            </thead>
            <tbody>
                {top_products_rows if top_products_rows else '<tr><td colspan="2" style="padding:8px 12px;">Aucune donnée</td></tr>'}
            </tbody>
        </table>

        <h3 style="color:#2c3e50;">Paniers abandonnés</h3>
        <table style="width:100%;border-collapse:collapse;margin-bottom:20px;">
            <tr>
                <td style="padding:8px 12px;background:#f8f9fa;font-weight:bold;">Paniers abandonnés</td>
                <td style="padding:8px 12px;background:#f8f9fa;text-align:right;">{summary["abandoned_carts"]}</td>
            </tr>
            <tr>
                <td style="padding:8px 12px;font-weight:bold;">Articles dans paniers abandonnés</td>
                <td style="padding:8px 12px;text-align:right;">{summary["abandoned_cart_items"]}</td>
            </tr>
        </table>

        <h3 style="color:#2c3e50;">Satisfaction &amp; Stock</h3>
        <table style="width:100%;border-collapse:collapse;margin-bottom:20px;">
            <tr>
                <td style="padding:8px 12px;background:#f8f9fa;font-weight:bold;">Note moyenne</td>
                <td style="padding:8px 12px;background:#f8f9fa;text-align:right;">{satisfaction_display}</td>
            </tr>
            <tr>
                <td style="padding:8px 12px;font-weight:bold;">Produits en stock faible (&lt; 5)</td>
                <td style="padding:8px 12px;text-align:right;">{summary["low_stock_count"]}</td>
            </tr>
        </table>

        <hr style="border:none;border-top:1px solid #eee;margin:24px 0;">
        <p style="color:#95a5a6;font-size:12px;">
            Ce rapport a été généré automatiquement par le pipeline Airflow PrestaShop BI.
        </p>
    </body>
    </html>
    """
    return html


def _attach_file(msg: MIMEMultipart, filepath: str):
    """Attach a file to the email message."""
    if not os.path.exists(filepath):
        return
    with open(filepath, "rb") as f:
        part = MIMEBase("application", "octet-stream")
        part.set_payload(f.read())
    encoders.encode_base64(part)
    part.add_header(
        "Content-Disposition", f"attachment; filename={os.path.basename(filepath)}"
    )
    msg.attach(part)


def send_daily_report():
    """Main entry point: compute summary and send the email report."""
    print("Préparation du rapport quotidien...")

    data = _load_data()
    summary = _compute_summary(data)
    html_body = _build_html(summary)

    msg = MIMEMultipart()
    msg["From"] = REPORT_SENDER
    msg["To"] = REPORT_RECIPIENT
    msg["Subject"] = f"📊 Rapport PrestaShop BI — {datetime.now().strftime('%Y-%m-%d')}"
    msg.attach(MIMEText(html_body, "html"))

    for csv_name in ["fact_ventes.csv", "fact_paniers_abandonnes.csv"]:
        _attach_file(msg, os.path.join(REPORT_DIR, csv_name))

    print(f"Envoi du rapport à {REPORT_RECIPIENT} via {SMTP_HOST}:{SMTP_PORT}...")
    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
            server.starttls()
            server.login(SMTP_USER, SMTP_PASSWORD)
            server.send_message(msg)
        print("Rapport envoyé avec succès.")
    except Exception as e:
        print(f"Échec de l'envoi du rapport : {e}")
        raise
