def first_failed_task(tasks):
    failed = [t for t in tasks if t["state"] == "failed"]
    return failed[0]["id"]
