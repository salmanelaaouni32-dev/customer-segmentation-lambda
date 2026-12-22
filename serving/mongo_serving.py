import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from pymongo import MongoClient, ReplaceOne
from pymongo.collection import Collection


def get_mongo_db():
    mongo_uri = os.getenv("MONGO_URI")
    if not mongo_uri:
        user = os.getenv("MONGO_INITDB_ROOT_USERNAME", "admin")
        password = os.getenv("MONGO_INITDB_ROOT_PASSWORD", "secret")
        host = os.getenv("MONGO_HOST", "mongodb")
        port = os.getenv("MONGO_PORT", "27017")
        mongo_uri = f"mongodb://{user}:{password}@{host}:{port}/"

    db_name = os.getenv("MONGO_DB_NAME", "customer_segmentation")
    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    return client[db_name]


def ensure_indexes(db) -> None:
    db["profil_temps_reel"].create_index("user_id", unique=True)
    db["profil_batch"].create_index("user_id", unique=True)


def upsert_stream_profiles(records: List[Dict[str, Any]]) -> None:
    if not records:
        return

    db = get_mongo_db()
    ensure_indexes(db)

    rt_col: Collection = db["profil_temps_reel"]
    batch_col: Collection = db["profil_batch"]
    now_iso = datetime.now(timezone.utc).isoformat()

    user_ids = [int(r["user_id"]) for r in records]
    existing_rt = {
        doc["user_id"]: doc
        for doc in rt_col.find({"user_id": {"$in": user_ids}})
    }
    existing_batch = {
        doc["user_id"]: doc
        for doc in batch_col.find({"user_id": {"$in": user_ids}})
    }

    operations: List[ReplaceOne] = []

    for rec in records:
        uid = int(rec["user_id"])
        new_seg = int(rec["segment_id"])

        prev_rt = existing_rt.get(uid)
        prev_batch = existing_batch.get(uid)

        prev_seg: Optional[int] = None
        if prev_rt is not None and prev_rt.get("segment_id") is not None:
            prev_seg = int(prev_rt["segment_id"])
        elif prev_batch is not None and prev_batch.get("segment_id") is not None:
            prev_seg = int(prev_batch["segment_id"])

        migration_history = list(prev_rt.get("migration_history", [])) if prev_rt else []
        segment_changed = prev_seg is not None and prev_seg != new_seg

        if segment_changed:
            migration_history.append(
                {
                    "from_segment_id": prev_seg,
                    "to_segment_id": new_seg,
                    "migrated_at": now_iso,
                    "window_end": rec.get("window_end"),
                }
            )

        doc = {
            "user_id": uid,
            "segment_id": new_seg,
            "previous_segment_id": prev_seg if segment_changed else (prev_rt.get("previous_segment_id") if prev_rt else None),
            "segment_changed": segment_changed,
            "centroid_distance": float(rec.get("centroid_distance", 0.0)),
            "window_start": rec.get("window_start"),
            "window_end": rec.get("window_end"),
            "stream_metrics": rec.get("stream_metrics", {}),
            "migration_history": migration_history,
            "updated_at": now_iso,
        }

        operations.append(ReplaceOne({"user_id": uid}, doc, upsert=True))

    if operations:
        rt_col.bulk_write(operations, ordered=False)


def get_merged_profile(user_id: int) -> Dict[str, Any]:
    db = get_mongo_db()
    batch_doc = db["profil_batch"].find_one({"user_id": int(user_id)}, {"_id": 0})
    rt_doc = db["profil_temps_reel"].find_one({"user_id": int(user_id)}, {"_id": 0})

    if not batch_doc and not rt_doc:
        return {"user_id": int(user_id), "found": False}

    active_segment = rt_doc["segment_id"] if rt_doc and rt_doc.get("segment_id") is not None else (batch_doc or {}).get("segment_id")
    source_priority = "streaming" if rt_doc else "batch"

    return {
        "user_id": int(user_id),
        "found": True,
        "active_segment_id": active_segment,
        "source_priority": source_priority,
        "batch_profile": batch_doc,
        "realtime_profile": rt_doc,
    }