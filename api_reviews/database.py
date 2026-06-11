import csv
import os

CSV_FILE = "reviews.csv"

def init_csv():
    if not os.path.exists(CSV_FILE):
        with open(CSV_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "product_id",
                "client_id",
                "note_satisfaction"
            ])

def save_review(review):
    with open(CSV_FILE, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            review.product_id,
            review.client_id,
            review.note_satisfaction
        ])

def get_reviews():
    reviews = []

    with open(CSV_FILE, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            reviews.append({
                "product_id": int(row["product_id"]),
                "client_id": int(row["client_id"]),
                "note_satisfaction": float(row["note_satisfaction"])
            })

    return reviews