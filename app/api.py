from flask import Flask, request
from app.service import login

app = Flask(__name__)

@app.post("/login")
def login_route():
    return {"ok": login(request.form["email"], request.form["password"])}
