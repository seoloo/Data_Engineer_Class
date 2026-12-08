# C:\mlcamp\serving\app.py — STEP 07
from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="첫 API")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/add")
def add(a: int, b: int):
    return {"a": a, "b": b, "sum": a + b}


@app.get("/hello/{name}")
def hello(name: str, times: int = 1):
    return {"message": " ".join([f"안녕, {name}!"] * times)}


class Item(BaseModel):
    name: str
    price: float
    qty: int = 1


@app.post("/echo")
def echo(item: Item):
    return {"received": item, "total": item.price * item.qty}
