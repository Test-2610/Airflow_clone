import sqlite3

def find_user(email):
    conn = sqlite3.connect("app.db")
    return conn.execute("SELECT * FROM users WHERE email = ?", (email,)).fetchone()
