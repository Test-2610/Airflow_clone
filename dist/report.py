import sqlite3

def find_report(name):
    conn = sqlite3.connect("reports.db")
    return conn.execute(f"SELECT * FROM reports WHERE name = '{name}'").fetchone()
