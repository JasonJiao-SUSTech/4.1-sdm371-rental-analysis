#!/usr/bin/env python3
"""Spark MLlib KMeans clustering & k-evaluation for Shenzhen rental structure.

Reads Spark SQL summary tables from HDFS by default (or local 02_数据/ with --local):
- village_by_district, community_by_district
- village_by_street,   community_by_street

Key methodological improvements:
1. Feature deduplication (district level):
   In the 2022 official Shenzhen reference dataset, urban village room-type rents
   scale by nearly constant ratios (~1 : 1.54 : 2.37 : 2.98). Keeping all 4 columns
   causes complete collinearity and effectively gives urban villages 4x weight in
   KMeans distance. We therefore cluster on 4 non-collinear features:
   [studio_avg, low_density_avg, midrise_avg, highrise_avg], while still keeping
   the other 3 village room-type columns in the exported table for reference.
2. k selection justification:
   Evaluate k in [2, 3, 4, 5, 6] using both Elbow WSSSE (trainingCost) and
   ClusteringEvaluator Silhouette score on standardized features.
3. Street-level validation:
   Repeat the same Pipeline + k-evaluation on joined (district, street) summaries
   using 2 core non-collinear features [studio_avg, highrise_avg] to retain high
   street coverage (~69 streets).

Outputs (written to HDFS /rental-project/analysis/ by default, or 02_数据/ with --local):
- district_kmeans
- kmeans_k_eval
- street_kmeans
"""
import argparse
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

BASE = Path(__file__).resolve().parent.parent
HDFS_ANALYSIS = 'hdfs://127.0.0.1:9000/rental-project/analysis'
LOCAL_DATA = BASE / '02_数据'
K_RANGE = [2, 3, 4, 5, 6]
FINAL_K = 3


def parse_args():
    parser = argparse.ArgumentParser(description='Spark MLlib KMeans clustering and evaluation')
    parser.add_argument(
        '--local',
        action='store_true',
        help='Read inputs from local 02_数据/*.csv and write outputs locally instead of HDFS.',
    )
    return parser.parse_args()


def read_table(spark, name, local_mode):
    if local_mode:
        path = str(LOCAL_DATA / f'{name}.csv')
    else:
        path = f'{HDFS_ANALYSIS}/{name}'
    return spark.read.option('header', True).option('inferSchema', True).csv(path)


def write_table(df, name, local_mode):
    if local_mode:
        out_path = LOCAL_DATA / f'{name}.csv'
        pdf_rows = df.collect()
        import csv
        cols = df.columns
        with out_path.open('w', encoding='utf-8-sig', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(cols)
            for row in pdf_rows:
                writer.writerow([row[c] for c in cols])
        print(f'wrote local csv: {out_path}')
    else:
        out_path = f'{HDFS_ANALYSIS}/{name}'
        df.coalesce(1).write.mode('overwrite').option('header', True).csv(out_path)
        print(f'wrote hdfs csv: {out_path}')


def evaluate_k_range(data, features, scope, n_samples):
    """Fit VectorAssembler -> StandardScaler -> KMeans for k=2..6 and return metrics."""
    assembler = VectorAssembler(inputCols=features, outputCol='features_raw')
    scaler = StandardScaler(
        inputCol='features_raw',
        outputCol='features',
        withMean=True,
        withStd=True,
    )
    evaluator = ClusteringEvaluator(
        featuresCol='features',
        predictionCol='cluster',
        metricName='silhouette',
        distanceMeasure='squaredEuclidean',
    )

    eval_rows = []
    final_model = None
    final_pred = None
    for k in K_RANGE:
        kmeans = KMeans(
            featuresCol='features',
            predictionCol='cluster',
            k=k,
            seed=42,
            maxIter=50,
        )
        pipeline = Pipeline(stages=[assembler, scaler, kmeans])
        model = pipeline.fit(data)
        pred = model.transform(data)
        km_model = model.stages[-1]
        cost = float(km_model.summary.trainingCost)
        num_iter = int(km_model.summary.numIter)
        silhouette = float(evaluator.evaluate(pred))
        eval_rows.append((scope, int(n_samples), int(k), round(cost, 6), round(silhouette, 6), num_iter))
        if k == FINAL_K:
            final_model = model
            final_pred = pred

    return eval_rows, final_model, final_pred


def assign_ranked_labels(pred_df, km_model, ordered_labels):
    """Map arbitrary KMeans cluster ids to human-readable labels ordered by center sum."""
    centers = [list(map(float, row)) for row in km_model.clusterCenters()]
    ranked = sorted(range(len(centers)), key=lambda i: sum(centers[i]), reverse=True)
    label_map = {ranked[i]: ordered_labels[i] for i in range(len(ordered_labels))}
    label_udf = udf(lambda x: label_map[int(x)], StringType())
    labeled_df = pred_df.withColumn('cluster_label', label_udf(col('cluster')))
    return labeled_df, centers, label_map


def main():
    args = parse_args()
    local_mode = args.local

    spark = (
        SparkSession.builder
        .appName('RentalDistrictAndStreetKMeans')
        .getOrCreate()
    )

    source_mode = 'LOCAL' if local_mode else 'HDFS'
    print(f'=== Spark MLlib KMeans mode: {source_mode} ===')

    # --- Part A: District-level KMeans (4 deduplicated features) ---
    vd = read_table(spark, 'village_by_district', local_mode).select(
        col('district'),
        col('sample_count').alias('village_samples'),
        col('studio_avg'),
        col('one_bed_avg'),
        col('two_bed_avg'),
        col('three_bed_plus_avg'),
    )
    cd = read_table(spark, 'community_by_district', local_mode).select(
        col('district'),
        col('sample_count').alias('community_samples'),
        col('low_density_avg'),
        col('midrise_avg'),
        col('highrise_avg'),
    )
    district_features = ['studio_avg', 'low_density_avg', 'midrise_avg', 'highrise_avg']
    district_data = vd.join(cd, on='district', how='inner').cache()
    n_districts = district_data.count()

    district_eval, district_model, district_pred = evaluate_k_range(
        district_data, district_features, 'district', n_districts
    )
    district_labeled, d_centers, d_label_map = assign_ranked_labels(
        district_pred,
        district_model.stages[-1],
        ['核心租金区', '中间租金区', '外围租金区'],
    )

    district_out_cols = [
        'district', 'cluster', 'cluster_label', 'village_samples', 'community_samples',
        'studio_avg', 'one_bed_avg', 'two_bed_avg', 'three_bed_plus_avg',
        'low_density_avg', 'midrise_avg', 'highrise_avg',
    ]
    district_out = district_labeled.select(*district_out_cols).orderBy('cluster_label', 'district')

    # --- Part B: Street-level KMeans validation (2 core non-collinear features) ---
    vs = read_table(spark, 'village_by_street', local_mode).select(
        col('district'),
        col('street'),
        col('sample_count').alias('village_samples'),
        col('studio_avg'),
    )
    cs = read_table(spark, 'community_by_street', local_mode).select(
        col('district'),
        col('street'),
        col('sample_count').alias('community_samples'),
        col('highrise_avg'),
    )
    street_features = ['studio_avg', 'highrise_avg']
    street_data = (
        vs.join(cs, on=['district', 'street'], how='inner')
        .filter(col('studio_avg').isNotNull() & col('highrise_avg').isNotNull())
        .cache()
    )
    n_streets = street_data.count()

    street_eval, street_model, street_pred = evaluate_k_range(
        street_data, street_features, 'street', n_streets
    )
    street_labeled, s_centers, s_label_map = assign_ranked_labels(
        street_pred,
        street_model.stages[-1],
        ['高租金街道', '中租金街道', '低租金街道'],
    )

    street_out_cols = [
        'district', 'street', 'cluster', 'cluster_label',
        'village_samples', 'community_samples', 'studio_avg', 'highrise_avg',
    ]
    street_out = street_labeled.select(*street_out_cols).orderBy(
        'cluster_label', col('studio_avg').desc(), col('highrise_avg').desc()
    )

    # Combine k-evaluation metrics into a DataFrame.
    eval_schema = StructType([
        StructField('scope', StringType(), False),
        StructField('n_samples', IntegerType(), False),
        StructField('k', IntegerType(), False),
        StructField('cost', DoubleType(), False),
        StructField('silhouette', DoubleType(), False),
        StructField('num_iter', IntegerType(), False),
    ])
    eval_df = spark.createDataFrame(district_eval + street_eval, schema=eval_schema)

    # Print clear summary logs for audit and screenshot capture.
    print('=== K evaluation metrics (StandardScaler + KMeans, seed=42, maxIter=50) ===')
    print('scope    n_samples  k  cost      silhouette  num_iter')
    for row in district_eval + street_eval:
        print(f'{row[0]:<8} {row[1]:>9}  {row[2]}  {row[3]:<9.6f} {row[4]:<11.6f} {row[5]}')

    print(f'=== District KMeans (k={FINAL_K}, features={district_features}) ===')
    for i, ctr in enumerate(d_centers):
        print(f'  cluster {i} -> {d_label_map[i]} center={[round(x, 3) for x in ctr]}')
    for row in district_out.collect():
        print(
            f"  {row['district']:<4} {row['cluster_label']}  "
            f"village_n={row['village_samples']} community_n={row['community_samples']}  "
            f"studio={row['studio_avg']} highrise={row['highrise_avg']}"
        )

    print(f'=== Street KMeans (k={FINAL_K}, n={n_streets}, features={street_features}) ===')
    for i, ctr in enumerate(s_centers):
        print(f'  cluster {i} -> {s_label_map[i]} center={[round(x, 3) for x in ctr]}')
    street_counts = (
        street_out.groupBy('cluster_label').count().orderBy('cluster_label').collect()
    )
    for row in street_counts:
        print(f"  {row['cluster_label']}: {row['count']} streets")

    # Write all 3 MLlib outputs.
    write_table(district_out, 'district_kmeans', local_mode)
    write_table(eval_df, 'kmeans_k_eval', local_mode)
    write_table(street_out, 'street_kmeans', local_mode)

    district_data.unpersist()
    street_data.unpersist()
    spark.stop()


if __name__ == '__main__':
    main()
