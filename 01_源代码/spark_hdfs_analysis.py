#!/usr/bin/env python3
"""Analyze HDFS-cleaned rental data with course-taught Spark SQL DataFrame operations.

Outputs (written to HDFS /rental-project/analysis/):
- village_by_district   : 城中村分行政区均值汇总（10 区）
- community_by_district : 小区分行政区均值汇总（10 区）
- village_by_street     : 城中村分街道单间均值汇总
- community_by_street   : 小区分街道均值汇总
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, round as spark_round, trim, when

HDFS_BASE = 'hdfs://127.0.0.1:9000/rental-project'

spark = (
    SparkSession.builder
    .appName('RentalReferenceSparkHDFS')
    .getOrCreate()
)

src = f'{HDFS_BASE}/clean/cleaned_rentals.csv'
df = spark.read.option('header', True).option('inferSchema', True).csv(src)

# Course-taught filter, groupBy, agg, when, and orderBy operations.
village = df.filter(
    (col('kind') == 'village')
    & col('district').isNotNull()
    & (col('district') != '-')
)
community = df.filter(
    (col('kind') == 'community')
    & col('district').isNotNull()
    & (col('district') != '-')
)

va = (
    village.groupBy('district')
    .agg(
        count('name').alias('sample_count'),
        spark_round(avg('城中村单间租金'), 2).alias('studio_avg'),
        spark_round(avg('城中村一房一厅租金'), 2).alias('one_bed_avg'),
        spark_round(avg('城中村两房租金'), 2).alias('two_bed_avg'),
        spark_round(avg('城中村三房及以上租金'), 2).alias('three_bed_plus_avg'),
    )
    .orderBy(col('studio_avg').desc())
)

ca = (
    community.groupBy('district')
    .agg(
        count('name').alias('sample_count'),
        spark_round(avg(when(col('小区低密度租金') > 0, col('小区低密度租金'))), 2).alias('low_density_avg'),
        spark_round(avg(when(col('小区多层租金') > 0, col('小区多层租金'))), 2).alias('midrise_avg'),
        spark_round(avg(when(col('小区高层租金') > 0, col('小区高层租金'))), 2).alias('highrise_avg'),
    )
    .orderBy(col('highrise_avg').desc())
)

# Street-level aggregations for finer-grained validation in MLlib KMeans.
valid_street = col('street').isNotNull() & (trim(col('street')) != '') & (trim(col('street')) != '-')
vs = (
    village.filter(valid_street)
    .groupBy('district', 'street')
    .agg(
        count('name').alias('sample_count'),
        spark_round(avg('城中村单间租金'), 2).alias('studio_avg'),
    )
    .orderBy(col('studio_avg').desc())
)

cs = (
    community.filter(valid_street)
    .groupBy('district', 'street')
    .agg(
        count('name').alias('sample_count'),
        spark_round(avg(when(col('小区低密度租金') > 0, col('小区低密度租金'))), 2).alias('low_density_avg'),
        spark_round(avg(when(col('小区多层租金') > 0, col('小区多层租金'))), 2).alias('midrise_avg'),
        spark_round(avg(when(col('小区高层租金') > 0, col('小区高层租金'))), 2).alias('highrise_avg'),
    )
    .orderBy(col('highrise_avg').desc())
)

print('=== Village by district ===')
va.show(20, False)
print('=== Community by district ===')
ca.show(20, False)
print(f'=== Summary counts === village_by_district={va.count()}, community_by_district={ca.count()}, village_by_street={vs.count()}, community_by_street={cs.count()}')
print('=== Village by street (Top 10) ===')
vs.show(10, False)
print('=== Community by street (Top 10) ===')
cs.show(10, False)

out_base = f'{HDFS_BASE}/analysis'
va.coalesce(1).write.mode('overwrite').option('header', True).csv(f'{out_base}/village_by_district')
ca.coalesce(1).write.mode('overwrite').option('header', True).csv(f'{out_base}/community_by_district')
vs.coalesce(1).write.mode('overwrite').option('header', True).csv(f'{out_base}/village_by_street')
cs.coalesce(1).write.mode('overwrite').option('header', True).csv(f'{out_base}/community_by_street')

spark.stop()
