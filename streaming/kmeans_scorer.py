import json
import math
from typing import Dict, List, Optional, Tuple

FEATURE_KEYS: List[str] = [
    "views",
    "carts",
    "purchases",
    "spend_amount",
    "distinct_categories",
    "avg_basket",
    "view_to_purchase_ratio",
    "cart_abandon_rate",
]

DEFAULT_CENTROIDS: Dict[int, List[float]] = {
    0: [1.0, 0.0, 0.0, 0.0, 1.0, 0.0, 1.0, 0.0],
    1: [4.0, 2.0, 0.0, 0.0, 2.0, 0.0, 4.0, 1.0],
    2: [5.0, 3.0, 2.0, 250.0, 3.0, 125.0, 2.5, 0.33],
}


def load_centroids(centroids_path: Optional[str] = None) -> Dict[int, List[float]]:
    if not centroids_path:
        return DEFAULT_CENTROIDS

    with open(centroids_path, "r", encoding="utf-8") as f:
        raw = json.load(f)

    centroids: Dict[int, List[float]] = {}
    for k, vec in raw.items():
        centroids[int(k)] = [float(x) for x in vec]
    return centroids


def euclidean_distance(a: List[float], b: List[float]) -> float:
    return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)))


def assign_nearest_segment(
    features: Dict[str, float],
    centroids: Dict[int, List[float]],
) -> Tuple[int, float]:
    vec = [float(features.get(k, 0.0) or 0.0) for k in FEATURE_KEYS]
    best_segment = -1
    best_dist = float("inf")

    for seg_id, centroid in centroids.items():
        if len(centroid) != len(vec):
            continue
        dist = euclidean_distance(vec, centroid)
        if dist < best_dist:
            best_dist = dist
            best_segment = seg_id

    if best_segment == -1:
        return 0, 0.0
    return best_segment, round(best_dist, 4)