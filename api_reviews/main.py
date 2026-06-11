from fastapi import FastAPI
from database import get_reviews, save_review
from schemas import Review
import csv
import os

app = FastAPI()

CSV_FILE = "reviews.csv"

if not os.path.exists(CSV_FILE):
    with open(CSV_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["product_id", "client_id", "note"])

@app.post("/reviews")
def add_review(review: Review):

    save_review(review)

    return {
        "message": "Review enregistrée"
    }
    
@app.get("/reviews")
def read_reviews():

    return get_reviews()