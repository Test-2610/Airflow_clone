from app.db import find_user

def login(email, password):
    user = find_user(email)
    return user[2] == password
