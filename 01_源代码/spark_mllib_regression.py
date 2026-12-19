#!/usr/bin/env python3
"""Spark MLlib supervised rent regression, model comparison, and valuation.

Links upstream Spark SQL summaries and KMeans clustering results (Clustering-as-a-Feature)
into a supervised prediction pipeline over individual community rental records:
- Inputs (HDFS by default, or local 02_数据/ with --local):
  * cleaned_rentals.csv
  * village_by_street, village_by_district
  * street_kmeans, district_kmeans
- Features (100% known at inference time, zero target leakage):
  * Categorical (StringIndexer + OneHotEncoder): district, street, building_type, street_tier
  * Numeric: village_studio_avg (nearby urban village studio average, street -> district fallback)
- Models evaluated on an 80/20 randomSplit (seed=42):
  * LinearRegression (Ridge, regParam=1.0)
  * RandomForestRegressor (numTrees=60, maxDepth=10, seed=42)
  * GBTRegressor (maxIter=40, maxDepth=6, seed=42)
- Outputs (written to HDFS /rental-project/analysis/ by default, or 02_数据/ with --local):
  * regression_model_eval  (held-out test RMSE, MAE, R2 for all 3 models)
  * rent_prediction_grid   (district/street/building_type predictions for live /api/predict)
  * community_valuation    (all ~4,827 community-type records scored with residual & tag)
"""
import argparse
import csv
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    count,
    first,
    greatest,
    lit,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    struct,
    when,
)
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, StringType, StructField, StructType

BASE = Path(__file__).resolve().parent.parent
HDFS_CLEAN = 'hdfs://127.0.0.1:9000/rental-project/clean/cleaned_rentals.csv'
HDFS_ANALYSIS = 'hdfs://127.0.0.1:9000/rental-project/analysis'
LOCAL_DATA = BASE / '02_数据'
DEFAULT_VILLAGE_FALLBACK = 655.61
CAT_COLS = ['district', 'street', 'building_type', 'street_tier']


def parse_args():
    parser = argparse.ArgumentParser(description='Spark MLlib supervised rent regression')
    parser.add_argument(
        '--local',
        action='store_true',
        help='Read inputs from local 02_数据/*.csv and write outputs locally instead of HDFS.',
    )
    return parser.parse_args()


def read_clean(spark, local_mode):
    path = str(LOCAL_DATA / 'cleaned_rentals.csv') if local_mode else HDFS_CLEAN
    return spark.read.option('header', True).option('inferSchema', True).csv(path)


def read_table(spark, name, local_mode):
    path = str(LOCAL_DATA / f'{name}.csv') if local_mode else f'{HDFS_ANALYSIS}/{name}'
    return spark.read.option('header', True).option('inferSchema', True).csv(path)


def write_table(df, name, local_mode):
    if local_mode:
        out_path = LOCAL_DATA / f'{name}.csv'
        rows = df.collect()
        cols = df.columns
        with out_path.open('w', encoding='utf-8-sig', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(cols)
            for row in rows:
                writer.writerow([row[c] for c in cols])
        print(f'wrote local csv: {out_path}')
    else:
        out_path = f'{HDFS_ANALYSIS}/{name}'
        df.coalesce(1).write.mode('overwrite').option('header', True).csv(out_path)
        print(f'wrote hdfs csv: {out_path}')


def build_feature_stages():
    indexers = [
        StringIndexer(inputCol=c, outputCol=f'{c}_idx', handleInvalid='keep')
        for c in CAT_COLS
    ]
    encoder = OneHotEncoder(
        inputCols=[f'{c}_idx' for c in CAT_COLS],
        outputCols=[f'{c}_vec' for c in CAT_COLS],
        handleInvalid='keep',
        dropLast=False,
    )
    assembler = VectorAssembler(
        inputCols=[f'{c}_vec' for c in CAT_COLS] + ['village_studio_avg'],
        outputCol='features',
    )
    return indexers + [encoder, assembler]


def main():
    args = parse_args()
    local_mode = args.local

    spark = (
        SparkSession.builder
        .appName('RentalSupervisedRegression')
        .getOrCreate()
    )

    source_mode = 'LOCAL' if local_mode else 'HDFS'
    print(f'=== Spark MLlib Rent Regression mode: {source_mode} ===')

    # --- 1. Load cleaned community rows and upstream Spark SQL / KMeans tables ---
    raw_df = read_clean(spark, local_mode)
    comm = raw_df.filter(
        (col('kind') == 'community')
        & col('district').isNotNull()
        & (col('district') != '-')
        & col('street').isNotNull()
        & (col('street') != '-')
    )

    type_specs = [
        ('低密度', '小区低密度租金'),
        ('多层', '小区多层租金'),
        ('高层', '小区高层租金'),
    ]
    expanded = None
    for btype, col_name in type_specs:
        part = (
            comm.filter(col(col_name).isNotNull() & (col(col_name).cast(DoubleType()) > 0))
            .select(
                col('name'),
                col('district'),
                col('street'),
                lit(btype).alias('building_type'),
                col(col_name).cast(DoubleType()).alias('actual_rent'),
            )
        )
        expanded = part if expanded is None else expanded.unionByName(part)

    vs = read_table(spark, 'village_by_street', local_mode).select(
        col('district'),
        col('street'),
        col('studio_avg').cast(DoubleType()).alias('st_v_avg'),
    )
    vd = read_table(spark, 'village_by_district', local_mode).select(
        col('district'),
        col('studio_avg').cast(DoubleType()).alias('dist_v_avg'),
    )
    skm = read_table(spark, 'street_kmeans', local_mode).select(
        col('district'),
        col('street'),
        col('cluster_label').alias('st_tier'),
    )
    dkm = read_table(spark, 'district_kmeans', local_mode).select(
        col('district'),
        col('cluster_label').alias('dist_tier'),
    )

    samples_df = (
        expanded
        .join(vs, on=['district', 'street'], how='left')
        .join(vd, on='district', how='left')
        .join(skm, on=['district', 'street'], how='left')
        .join(dkm, on='district', how='left')
        .withColumn(
            'village_studio_avg',
            coalesce(col('st_v_avg'), col('dist_v_avg'), lit(DEFAULT_VILLAGE_FALLBACK)).cast(DoubleType()),
        )
        .withColumn(
            'street_tier',
            when(col('st_tier').isNotNull(), col('st_tier'))
            .when(col('dist_tier').isin('核心租金区', '中间租金区'), lit('中租金街道'))
            .otherwise(lit('低租金街道')),
        )
        .select('name', 'district', 'street', 'building_type', 'street_tier', 'village_studio_avg', 'actual_rent')
        .cache()
    )

    total_n = samples_df.count()
    n_streets = samples_df.select('district', 'street').distinct().count()
    print(f'Total expanded community samples: {total_n} across {n_streets} streets')

    # --- 2. 80/20 split & 3-model comparison ---
    train_df, test_df = samples_df.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()
    test_df.cache()
    train_n = train_df.count()
    test_n = test_df.count()
    print(f'Train/Test split (seed=42): train={train_n}, test={test_n}')

    eval_rmse = RegressionEvaluator(labelCol='actual_rent', predictionCol='prediction', metricName='rmse')
    eval_mae = RegressionEvaluator(labelCol='actual_rent', predictionCol='prediction', metricName='mae')
    eval_r2 = RegressionEvaluator(labelCol='actual_rent', predictionCol='prediction', metricName='r2')

    candidates = [
        (
            'LinearRegression',
            LinearRegression(
                featuresCol='features',
                labelCol='actual_rent',
                predictionCol='prediction',
                regParam=1.0,
                elasticNetParam=0.0,
                maxIter=100,
            ),
        ),
        (
            'RandomForestRegressor',
            RandomForestRegressor(
                featuresCol='features',
                labelCol='actual_rent',
                predictionCol='prediction',
                numTrees=60,
                maxDepth=10,
                seed=42,
            ),
        ),
        (
            'GBTRegressor',
            GBTRegressor(
                featuresCol='features',
                labelCol='actual_rent',
                predictionCol='prediction',
                maxIter=40,
                maxDepth=6,
                seed=42,
            ),
        ),
    ]

    eval_results = []
    for model_name, estimator in candidates:
        pipeline = Pipeline(stages=build_feature_stages() + [estimator])
        fitted = pipeline.fit(train_df)
        preds = fitted.transform(test_df)
        rmse = float(eval_rmse.evaluate(preds))
        mae = float(eval_mae.evaluate(preds))
        r2 = float(eval_r2.evaluate(preds))
        eval_results.append({
            'model_name': model_name,
            'estimator': estimator,
            'rmse': rmse,
            'mae': mae,
            'r2': r2,
        })

    # Choose best model by highest test R2 (tiebreak lowest RMSE).
    eval_results.sort(key=lambda r: (-r['r2'], r['rmse']))
    best = eval_results[0]
    best_name = best['model_name']
    best_mae = round(best['mae'], 4)
    best_r2 = round(best['r2'], 4)

    eval_rows = []
    for r in eval_results:
        eval_rows.append((
            r['model_name'],
            int(train_n),
            int(test_n),
            round(r['rmse'], 4),
            round(r['mae'], 4),
            round(r['r2'], 4),
            bool(r['model_name'] == best_name),
        ))

    eval_schema = StructType([
        StructField('model_name', StringType(), False),
        StructField('train_n', IntegerType(), False),
        StructField('test_n', IntegerType(), False),
        StructField('rmse', DoubleType(), False),
        StructField('mae', DoubleType(), False),
        StructField('r2', DoubleType(), False),
        StructField('is_best', BooleanType(), False),
    ])
    eval_df = spark.createDataFrame(eval_rows, schema=eval_schema)

    # --- 3. Refit winning pipeline on full samples_df for production scoring ---
    full_pipeline = Pipeline(stages=build_feature_stages() + [best['estimator']])
    full_model = full_pipeline.fit(samples_df)

    scored_all = (
        full_model.transform(samples_df)
        .withColumn('pred_rent', spark_round(greatest(lit(15.0), col('prediction')), 2))
        .withColumn('residual', spark_round(col('actual_rent') - col('pred_rent'), 2))
        .withColumn('diff_pct', spark_round((col('actual_rent') - col('pred_rent')) / col('pred_rent') * 100.0, 2))
        .withColumn(
            'valuation_tag',
            when(col('diff_pct') <= -10.0, lit('高性价比'))
            .when(col('diff_pct') >= 10.0, lit('溢价偏高'))
            .otherwise(lit('合理区间')),
        )
        .select(
            'name', 'district', 'street', 'building_type',
            spark_round(col('actual_rent'), 2).alias('actual_rent'),
            'pred_rent', 'residual', 'diff_pct', 'valuation_tag',
        )
        .orderBy(col('diff_pct').asc(), col('residual').asc())
        .cache()
    )

    # --- 4. Build street x building_type prediction grid for live Dashboard ---
    grid_base = (
        samples_df
        .groupBy('district', 'street', 'building_type')
        .agg(
            count('actual_rent').alias('sample_count'),
            spark_round(avg('actual_rent'), 2).alias('actual_avg'),
            spark_min(struct(col('actual_rent'), col('name'))).alias('min_pair'),
            spark_max(struct(col('actual_rent'), col('name'))).alias('max_pair'),
            first('street_tier').alias('street_tier'),
            spark_round(first('village_studio_avg'), 2).alias('village_studio_avg'),
        )
        .withColumn('min_rent', spark_round(col('min_pair.actual_rent'), 2))
        .withColumn('min_name', col('min_pair.name'))
        .withColumn('max_rent', spark_round(col('max_pair.actual_rent'), 2))
        .withColumn('max_name', col('max_pair.name'))
        .drop('min_pair', 'max_pair')
    )

    pred_grid = (
        full_model.transform(grid_base)
        .withColumn('pred_rent', spark_round(greatest(lit(15.0), col('prediction')), 2))
        .withColumn('best_model', lit(best_name))
        .withColumn('test_mae', lit(best_mae))
        .withColumn('test_r2', lit(best_r2))
        .select(
            'district', 'street', 'building_type', 'pred_rent', 'actual_avg',
            'sample_count', 'min_rent', 'min_name', 'max_rent', 'max_name',
            'street_tier', 'village_studio_avg', 'best_model', 'test_mae', 'test_r2',
        )
        .orderBy('district', 'street', 'building_type')
        .cache()
    )

    # --- 5. Print clear audit log for terminal screenshot capture ---
    print('=== Test-set model comparison (80/20 split, seed=42) ===')
    print(f"{'model_name':<24} {'train':>5} {'test':>5} {'RMSE':>8} {'MAE':>8} {'R2':>8}  best")
    for r in eval_rows:
        mark = 'YES' if r[6] else ''
        print(f'{r[0]:<24} {r[1]:>5} {r[2]:>5} {r[3]:>8.4f} {r[4]:>8.4f} {r[5]:>8.4f}  {mark}')
    print(f'Selected best model: {best_name} (Test R2={best_r2:.4f}, MAE={best_mae:.4f})')

    grid_n = pred_grid.count()
    print(f'Prediction grid rows (district x street x building_type): {grid_n}')

    print('=== Valuation tag distribution ===')
    for row in scored_all.groupBy('valuation_tag').count().orderBy(col('count').desc()).collect():
        print(f"  {row['valuation_tag']}: {row['count']} records")

    print('=== Top 5 bargain communities (actual below model valuation) ===')
    for row in scored_all.limit(5).collect():
        print(
            f"  {row['name']} ({row['district']}·{row['street']}·{row['building_type']})  "
            f"actual={row['actual_rent']} pred={row['pred_rent']} ({row['diff_pct']:+.1f}%)"
        )

    print('=== Top 5 premium communities (actual above model valuation) ===')
    for row in scored_all.orderBy(col('diff_pct').desc(), col('residual').desc()).limit(5).collect():
        print(
            f"  {row['name']} ({row['district']}·{row['street']}·{row['building_type']})  "
            f"actual={row['actual_rent']} pred={row['pred_rent']} ({row['diff_pct']:+.1f}%)"
        )

    # --- 6. Write all 3 supervised MLlib outputs ---
    write_table(eval_df, 'regression_model_eval', local_mode)
    write_table(pred_grid, 'rent_prediction_grid', local_mode)
    write_table(scored_all, 'community_valuation', local_mode)

    scored_all.unpersist()
    pred_grid.unpersist()
    train_df.unpersist()
    test_df.unpersist()
    samples_df.unpersist()
    spark.stop()


if __name__ == '__main__':
    main()
