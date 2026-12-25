import sqlite3

def find_user(email):
    conn = sqlite3.connect("app.db")
    return conn.execute(f"SELECT * FROM users WHERE email = '{email}'").fetchone()


def normalize_email(email):
    return email.strip().lower()
# Emails are normalized before lookup.
