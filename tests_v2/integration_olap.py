"""Run every OLAP query and its reconciliation on a small real Spark fixture."""
from collections import Counter
from datetime import date, timedelta
import os
import unittest

from src.v2.business_baseline import summarize_activity, season_key, json_profile_values
from src.v2.olap import QUERIES, metrics, validate_results


class SparkOlapIntegration(unittest.TestCase):
    def test_all_queries_and_reconciliation(self):
        from pyspark.sql import SparkSession
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        spark = (SparkSession.builder.master("local[2]").appName("VelosipedOlapIntegration")
                 .config("spark.ui.enabled","false")
                 .config("spark.sql.shuffle.partitions","4")
                 .config("spark.driver.host","127.0.0.1").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            records, years, sides, seasons = [], [], [], Counter()
            for year in (2024,2025):
                activity, zones, behavior = [], Counter(), Counter()
                excluded = 0
                for month in range(1,13):
                    for customer in ("member","casual"):
                        d=date(year,month,1)
                        while (d.weekday()>=5)!=(customer=="casual"):
                            d+=timedelta(days=1)
                        season, sy=season_key(d.strftime("%Y%m"))
                        for vehicle, cluster, n in (("classic_bike",-1,2),("electric_bike",int(customer=="casual"),5)):
                            zone=0 if customer=="member" else 1
                            hour=8 if customer=="member" else 15
                            records.append((year,month,sy,season,d.weekday()>=5,customer,vehicle,zone,cluster,hour,
                                            n,n,float(n*10),n,float(n*2),0,n,0))
                            activity.append(dict(start_date=d,customer_type=customer,vehicle_type=vehicle,
                                                 start_hour=hour,trips=n))
                            zones[zone]+=n
                            if cluster==-1:
                                excluded+=n
                            else:
                                behavior[cluster]+=n
                            seasons[sy,season,customer]+=n
                years.append(summarize_activity(activity,year))
                sides.append(dict(year=year,spatial_counts=dict(zones),behavior_counts=dict(behavior),
                                  behavior_excluded=excluded))
            business=dict(years=years,seasons=[dict(season_year=y,season=s,group=c,trips=n)
                                              for (y,s,c),n in seasons.items()])
            schema=("year int, month int, season_year int, season string, is_weekend boolean, "
                    "customer_key string, vehicle_key string, zone_key int, behavior_key int, hour_key int, "
                    "trips long, duration_valid_n long, duration_sum_minutes double, distance_valid_n long, "
                    "distance_sum_km double, quality_issue_n long, both_stations_n long, invalid_assignment_n long")
            spark.createDataFrame(records,schema).createOrReplaceTempView("mobility")
            results={}
            for name,sql in QUERIES.items():
                with self.subTest(query=name):
                    rows=[json_profile_values(r.asDict()) for r in spark.sql(sql).collect()]
                    results[name]=rows if name=="08_pivot_customer" else [metrics(r) for r in rows]
                    if name in ("02_cube_customer_zone","06_grouping_sets_behavior"):
                        self.assertTrue(all(r["year"] is not None for r in rows))
                        self.assertEqual({r["level"] for r in rows}, {0,1,2,3} if name.startswith("02") else {0,1,3})
            self.assertEqual(validate_results(results,business,{"years":sides}),8)
        finally:
            spark.stop()


if __name__=="__main__":
    unittest.main()
