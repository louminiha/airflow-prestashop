from pydantic import BaseModel

class Review(BaseModel):
    product_id: int
    client_id: int
    note: int