"""Weighted MCA and categorical MFA using exact aggregated trip profiles."""
import argparse
import json
from collections import Counter

from src.v2.bronze import atomic_json, create_spark
from src.v2.behavior import load_year, prepare
from src.v2.business_baseline import snapshot_ref
from src.v2.preflight import ROOT

VERSION = "factorial_v2_v1"
GROUPS = {"behavior": ("vehicle", "duration", "distance"),
          "temporal": ("hour_band", "day_type", "season"),
          "spatial": ("origin_activity", "station_coverage")}
ACTIVE = tuple(v for group in GROUPS.values() for v in group)
SUPPLEMENTARY = ("customer", "behavior_cluster")
MAX_PROFILES = 150000


def origin_tier(trips):
    # Fixed analytical thresholds on 2024 origin-cell counts, not capacity.
    return "high" if trips >= 10000 else "medium" if trips >= 1000 else "low_or_new"


def validate_profiles(rows, expected, cluster_counts):
    keys = set()
    totals = Counter()
    for row in rows:
        key = tuple(row[v] for v in ACTIVE + SUPPLEMENTARY)
        n = row["count"]
        if any(not isinstance(v, str) or not v for v in key) or key in keys or type(n) is not int or n <= 0:
            raise ValueError("Invalid or repeated categorical profile")
        keys.add(key)
        totals[row["behavior_cluster"]] += n
    if len(keys) > MAX_PROFILES or sum(totals.values()) != expected or dict(totals) != cluster_counts:
        raise ValueError("Factorial population does not reconcile")
    return sum(totals.values())


def read_inputs(root):
    source = snapshot_ref(json.loads((root / "artifacts/v2/silver_report.json").read_text()))
    training = json.loads((root / "artifacts/v2/behavior_training.json").read_text())
    behavior = json.loads((root / "artifacts/v2/behavior_report.json").read_text())
    spatial = json.loads((root / "artifacts/v2/spatial_cells_2024.json").read_text())
    if any(x["status"] != "passed" or x["source"] != source for x in (training, behavior, spatial)):
        raise ValueError("Upstream reports not certified")
    if behavior["training"]["model_path"] != training["model_path"]:
        raise ValueError("Behavior model mismatch")
    if spatial["year"] != 2024 or spatial["grid_degrees"] != .005:
        raise ValueError("Unexpected spatial lattice")
    return source, training, behavior, spatial


def extract(spark, root, year):
    from pyspark.sql import functions as F
    from pyspark.ml.feature import StandardScalerModel
    from pyspark.ml.clustering import BisectingKMeansModel
    source, training, behavior, spatial = read_inputs(root)
    df, actual_source, total, verify = load_year(spark, root, year)
    if actual_source != source:
        raise ValueError("Silver snapshot mismatch")
    reference = next(x for x in behavior["years"] if x["year"] == year)
    if reference["eligible_trips"] != total:
        raise ValueError("Behavior volume mismatch")
    model_path = root / training["model_path"]
    if model_path.parent != root / "data/v2/lakehouse/silver/behavior_models":
        raise ValueError("Unexpected behavior model path")
    scaler = StandardScalerModel.load(str(model_path / "scaler"))
    model = BisectingKMeansModel.load(str(model_path / "model"))
    cells = [(r["lat_i"], r["lng_i"], origin_tier(r["trips"])) for r in spatial["cells"]]
    if len({(a,b) for a,b,c in cells}) != len(cells):
        raise ValueError("Repeated geographic cell")
    lookup = spark.createDataFrame(cells, "lat_i int, lng_i int, origin_activity string")
    pred = model.transform(scaler.transform(prepare(df)))
    duration, distance, hour = (F.col(c) for c in ("duration_minutes", "endpoint_distance_km", "start_hour"))
    cat = (pred.withColumn("lat_i", F.floor(F.round(F.col("start_lat_num") / .005, 9)).cast("int"))
           .withColumn("lng_i", F.floor(F.round(F.col("start_lng_num") / .005, 9)).cast("int"))
           .join(F.broadcast(lookup), ["lat_i", "lng_i"], "left")
           .withColumn("origin_activity", F.coalesce(F.col("origin_activity"), F.lit("low_or_new")))
           .withColumn("vehicle", F.col("vehicle_type"))
           .withColumn("duration", F.when(duration < 5, "lt5").when(duration < 15, "5to15")
                       .when(duration < 30, "15to30").otherwise("30plus"))
           .withColumn("distance", F.when(distance < 1, "lt1").when(distance < 3, "1to3")
                       .when(distance < 5, "3to5").otherwise("5plus"))
           .withColumn("hour_band", F.when(hour < 6, "00to06").when(hour < 10, "06to10")
                       .when(hour < 16, "10to16").when(hour < 19, "16to19").otherwise("19to24"))
           .withColumn("day_type", F.when(F.col("is_weekend"), "weekend").otherwise("weekday"))
           .withColumn("station_coverage", F.when(~F.col("dq05_missing_start_station") &
                      ~F.col("dq06_missing_end_station"), "both")
                      .when(F.col("dq05_missing_start_station") & F.col("dq06_missing_end_station"), "neither")
                      .otherwise("one"))
           .withColumn("customer", F.col("customer_type"))
           .withColumn("behavior_cluster", F.concat(F.lit("B"), F.col("prediction").cast("string"))))
    rows = [r.asDict() for r in cat.groupBy(*(ACTIVE + SUPPLEMENTARY)).count().limit(MAX_PROFILES + 1).collect()]
    rows.sort(key=lambda r: tuple(r[v] for v in ACTIVE + SUPPLEMENTARY))
    clusters = {"B" + str(p["cluster"]): p["trips"] for p in reference["profiles"]}
    validate_profiles(rows, reference["scored_trips"], clusters)
    verify()
    result = {"status": "passed", "version": VERSION, "source": source, "year": year,
              "model_path": training["model_path"], "represented_trips": reference["scored_trips"],
              "cluster_counts": clusters, "active": list(ACTIVE), "supplementary": list(SUPPLEMENTARY),
              "profiles": rows}
    atomic_json(root / f"artifacts/v2/factorial_profiles_{year}.json", result)
    print(json.dumps({k:v for k,v in result.items() if k != "profiles"} |
                     {"aggregated_profiles": len(rows)}, indent=2), flush=True)


def decompose(X, w):
    import numpy as np
    C = X.T @ (w[:, None] * X)
    values, vectors = np.linalg.eigh(C)
    order = np.argsort(values)[::-1]
    values, vectors = values[order], vectors[:, order]
    keep = values > 1e-10
    values, vectors = values[keep], vectors[:, keep]
    if not len(values):
        raise ValueError("No positive factorial eigenvalues")
    for j in range(vectors.shape[1]):
        anchor = np.argmax(np.abs(vectors[:,j]))
        if vectors[anchor,j] < 0:
            vectors[:,j] *= -1
    return values, vectors


def indicators(rows, categories):
    import numpy as np
    if any(r[v] not in cats for r in rows for v,cats in categories.items()):
        raise ValueError("Unseen 2025 active category: review before projection")
    return np.column_stack([np.fromiter((r[v] == c for r in rows), dtype=float, count=len(rows))
                            for v,cats in categories.items() for c in cats])


def spectrum(values):
    return [{"axis":i+1, "eigenvalue":float(v), "inertia_pct":float(v/values.sum()*100)}
            for i,v in enumerate(values)]


def supplementary(rows, scores, w):
    import numpy as np
    out = []
    for v in SUPPLEMENTARY:
        for c in sorted({r[v] for r in rows}):
            mask = np.array([r[v] == c for r in rows])
            out.append({"variable":v,"category":c,"trips":sum(r["count"] for r,m in zip(rows,mask) if m),
                        "coordinates":np.average(scores[mask], axis=0, weights=w[mask]).tolist()})
    out.append({"variable":"year","category":"all","trips":sum(r["count"] for r in rows),
                "coordinates":np.average(scores,axis=0,weights=w).tolist()})
    return out


def calculate(a, b):
    import numpy as np
    categories = {v: sorted({r[v] for r in a}) for v in ACTIVE}
    if any(len(c) < 2 for c in categories.values()):
        raise ValueError("Constant active variable in discovery year")
    metadata = [(v,c) for v,cats in categories.items() for c in cats]
    Z, Y = indicators(a,categories), indicators(b,categories)
    w = np.array([r["count"] for r in a],dtype=float)
    t = np.array([r["count"] for r in b],dtype=float)
    w /= w.sum()
    t /= t.sum()
    p = Z.T @ w
    q = len(ACTIVE)
    X = (Z-p)/np.sqrt(q*p)
    X25 = (Y-p)/np.sqrt(q*p)
    values, V = decompose(X,w)
    expected = (len(metadata)-q)/q
    if not np.isclose(values.sum(),expected):
        raise ValueError("MCA inertia identity failed")
    d = min(3,len(values))
    coords = V[:,:d]*np.sqrt(values[:d])/np.sqrt(p/q)[:,None]
    contrib = V[:,:d]**2*100
    cos2 = coords**2/(1/p-1)[:,None]
    if not np.allclose(contrib.sum(axis=0),100) or np.any(cos2.sum(axis=1)>1+1e-8):
        raise ValueError("MCA contributions or cos2 failed")
    mca = {"variables":q,"categories":len(metadata),"total_inertia":float(values.sum()),
           "expected_inertia":expected,"eigenvalues":spectrum(values),
           "categories_detail":[{"variable":v,"category":c,"share_2024":float(p[i]),
                                "share_2025":float(Y[:,i]@t),"coordinates":coords[i].tolist(),
                                "contribution_pct":contrib[i].tolist(),"cos2":cos2[i].tolist()}
                               for i,(v,c) in enumerate(metadata)],
           "supplementary":{"2024":supplementary(a,X@V[:,:d],w),
                            "2025":supplementary(b,X25@V[:,:d],t)}}
    blocks, blocks25, masks, group_weights = [],[],[],[]
    for name, variables in GROUPS.items():
        idx = np.array([i for i,(v,c) in enumerate(metadata) if v in variables])
        local = (Z[:,idx]-p[idx])/np.sqrt(len(variables)*p[idx])
        local25 = (Y[:,idx]-p[idx])/np.sqrt(len(variables)*p[idx])
        ev,_ = decompose(local,w)
        normalized = local/np.sqrt(ev[0])
        ev2,_ = decompose(normalized,w)
        if not np.isclose(ev2[0],1):
            raise ValueError("MFA block normalization failed")
        blocks.append(normalized)
        blocks25.append(local25/np.sqrt(ev[0]))
        masks.append(idx)
        group_weights.append({"group":name,"first_eigenvalue":float(ev[0]),
                              "metric_weight":float(1/ev[0]),"normalized_first_eigenvalue":float(ev2[0])})
    combined = np.column_stack(blocks)
    combined25 = np.column_stack(blocks25)
    ev,V = decompose(combined,w)
    d = min(3,len(ev))
    scores = combined@V[:,:d]
    scores25 = combined25@V[:,:d]
    offset=0
    contributions=[]
    for name,block in zip(GROUPS,blocks):
        width=block.shape[1]
        contributions.append({"group":name,"contribution_pct":((V[offset:offset+width,:d]**2).sum(axis=0)*100).tolist()})
        offset+=width
    if not np.allclose(np.sum([r["contribution_pct"] for r in contributions],axis=0),100):
        raise ValueError("MFA group contributions failed")
    rv={}
    for g,A in zip(GROUPS,blocks):
        rv[g]={}
        for h,B in zip(GROUPS,blocks):
            aa=A.T@(w[:,None]*A)
            bb=B.T@(w[:,None]*B)
            ab=A.T@(w[:,None]*B)
            rv[g][h]=float(np.linalg.norm(ab,"fro")**2/(np.linalg.norm(aa,"fro")*np.linalg.norm(bb,"fro")))
    mfa={"eigenvalues":spectrum(ev),"group_weights":group_weights,
         "group_contributions":contributions,"rv":rv,
         "categories_detail":[{"variable":v,"category":c,
                               "coordinates":np.average(scores[Z[:,i]==1],axis=0,weights=w[Z[:,i]==1]).tolist()}
                              for i,(v,c) in enumerate(metadata)],
         "supplementary":{"2024":supplementary(a,scores,w),"2025":supplementary(b,scores25,t)}}
    return mca,mfa


def fit(root):
    import numpy as np
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from threadpoolctl import threadpool_limits
    source, training, behavior, spatial = read_inputs(root)
    datasets=[]
    for year in (2024,2025):
        obj=json.loads((root/f"artifacts/v2/factorial_profiles_{year}.json").read_text())
        reference=next(x for x in behavior["years"] if x["year"]==year)
        counts={"B"+str(p["cluster"]):p["trips"] for p in reference["profiles"]}
        if (obj["status"]!="passed" or obj["version"]!=VERSION or obj["source"]!=source
                or obj["year"]!=year or obj["model_path"]!=training["model_path"]
                or obj["active"]!=list(ACTIVE) or obj["supplementary"]!=list(SUPPLEMENTARY)):
            raise ValueError("Incompatible factorial input")
        validate_profiles(obj["profiles"],reference["scored_trips"],counts)
        datasets.append(obj)
    with threadpool_limits(limits=2):
        mca,mfa=calculate(*(x["profiles"] for x in datasets))
    result={"status":"passed","version":VERSION,"source":source,"model_path":training["model_path"],
            "discovery_year":2024,"supplementary_year":2025,"groups":GROUPS,
            "population":[{"year":x["year"],"trips":x["represented_trips"],"aggregated_profiles":len(x["profiles"])}
                          for x in datasets],
            "mca":mca,"mfa":mfa,
            "limitations":["Exact frequency-weighted categorical profiles; no individual customer IDs.",
                           "2025 projected using 2024 active category frequencies and axes, not refitted.",
                           "Origin activity tiers use 2024 cell counts: high >=10000, medium >=1000, low or new otherwise.",
                           "Categorical thresholds are analytical, station IDs absent are not inferred.",
                           "Associations and supplementary barycenters are descriptive, not causal."]}
    fig,axes=plt.subplots(1,2,figsize=(15,6))
    for ax, report, title in zip(axes,(mca,mfa),("ACM","AFM")):
        for r in report["categories_detail"]:
            x,y=r["coordinates"][:2]
            ax.scatter(x,y,s=14)
            ax.annotate(r["variable"]+":"+r["category"],(x,y),fontsize=6)
        ax.axhline(0,color="gray",linewidth=.6)
        ax.axvline(0,color="gray",linewidth=.6)
        ax.set_title(title+" — ejes de 2024")
        ax.set_xlabel("Dimensión 1")
        ax.set_ylabel("Dimensión 2")
    fig.tight_layout()
    fig.savefig(root/"artifacts/v2/factorial_axes.png",dpi=160)
    plt.close(fig)
    atomic_json(root/"artifacts/v2/factorial_report.json",result)
    print(json.dumps({"status":"passed","population":result["population"],
                      "mca":{k:v for k,v in mca.items() if k!="categories_detail"},
                      "mfa":{k:v for k,v in mfa.items() if k!="categories_detail"}},indent=2),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--year",type=int,choices=(2024,2025))
    mode.add_argument("--fit",action="store_true")
    args=parser.parse_args()
    if args.fit:
        fit(ROOT)
    else:
        spark=create_spark()
        try:
            spark.conf.set("spark.sql.shuffle.partitions","64")
            extract(spark,ROOT,args.year)
        finally:
            spark.stop()


if __name__=="__main__":
    main()
