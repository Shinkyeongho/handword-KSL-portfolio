"""Initialize only this Compose project's single MongoDB replica-set member."""
import time

from pymongo import MongoClient
from pymongo.errors import OperationFailure


with MongoClient("mongodb://mongo-rs:27017/?directConnection=true",
                 serverSelectionTimeoutMS=5000) as client:
    try:
        client.admin.command("replSetInitiate", {
            "_id": "rsAdvanced", "members": [{"_id": 0, "host": "mongo-rs:27017"}],
        })
    except OperationFailure as error:
        if error.code != 23:
            raise
    deadline = time.monotonic() + 60
    while not client.admin.command("hello").get("isWritablePrimary"):
        if time.monotonic() >= deadline:
            raise TimeoutError("Local MongoDB did not elect a primary")
        time.sleep(0.5)
    print("PASS: isolated MongoDB primary ready")
