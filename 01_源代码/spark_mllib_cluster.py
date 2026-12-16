#!/usr/bin/env python3
"""Spark MLlib KMeans clustering of Shenzhen districts by rental structure.

Input : 02_数据/village_by_district.csv, 02_数据/community_by_district.csv
Output: 02_数据/district_kmeans.csv  (10 districts with cluster label)
Method: VectorAssembler -> StandardScaler -> KMeans (k=3), a course-taught
        Spark MLlib unsupervised learning workflow.
"""
import csv
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BASE = Path(__file__).resolve().parent.parent
OUT = BASE / '02_数据' / 'district_kmeans.csv'

spark = (SparkSession.builder
         .appName('RentalDistrictKMeans')
         .master('local[*]')
         .getOrCreate())

v = spark.read.option('header', True).option('inferSchema', True).csv(
    str(BASE / '02_数据' / 'village_by_district.csv'))
c = spark.read.option('header', True).option('inferSchema', True).csv(
    str(BASE / '02_数据' / 'community_by_district.csv'))

v = v.select(
    col('district'),
    col('sample_count').alias('village_samples'),
    col('studio_avg'), col('one_bed_avg'), col('two_bed_avg'),
    col('three_bed_plus_avg'))
c = c.select(
    col('district'),
    col('sample_count').alias('community_samples'),
    col('low_density_avg'), col('midrise_avg'), col('highrise_avg'))

features = [
    'studio_avg', 'one_bed_avg', 'two_bed_avg', 'three_bed_plus_avg',
    'low_density_avg', 'midrise_avg', 'highrise_avg'
]

data = v.join(c, on='district', how='inner')
assembler = VectorAssembler(inputCols=features, outputCol='features_raw')
scaler = StandardScaler(inputCol='features_raw', outputCol='features',
                        withMean=True, withStd=True)
kmeans = KMeans(featuresCol='features', predictionCol='cluster', k=3,
                seed=42, maxIter=50)

pipeline = Pipeline(stages=[assembler, scaler, kmeans])
model = pipeline.fit(data)
result = model.transform(data)

# KMeans cluster ids are arbitrary; order clusters by the sum of their
# standardized centers (higher = overall higher rent level).
# The last stage is the fitted KMeansModel; the scaler center is zero-mean.
km = model.stages[-1]
centers = [list(map(float, row)) for row in km.clusterCenters()]
ranked = sorted(range(len(centers)), key=lambda i: sum(centers[i]), reverse=True)
labels = {ranked[0]: '核心租金区', ranked[1]: '中间租金区', ranked[2]: '外围租金区'}

# Map cluster ids to human-readable labels with a small UDF.
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
label_udf = udf(lambda x: labels[int(x)], StringType())
result = result.withColumn('cluster_label', label_udf(col('cluster')))

out_cols = ['district', 'cluster', 'cluster_label', 'village_samples',
            'community_samples'] + features
rows = result.select(*out_cols).orderBy('cluster_label', 'district').collect()

with OUT.open('w', encoding='utf-8-sig', newline='') as f:
    w = csv.writer(f)
    w.writerow(out_cols)
    for row in rows:
        w.writerow([row[x] for x in out_cols])

print('=== KMeans cluster centers (standardized features) ===')
for i, ctr in enumerate(centers):
    print(i, labels[i], [round(x, 3) for x in ctr])
print('=== District clusters ===')
for row in rows:
    print(row['district'], row['cluster_label'], 'village_n=', row['village_samples'],
          'community_n=', row['community_samples'])
print('output=', OUT)
spark.stop()
