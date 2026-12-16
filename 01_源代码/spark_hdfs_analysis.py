#!/usr/bin/env python3
"""Analyze real HDFS-cleaned rental data with taught Spark SQL DataFrame operations."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col,avg,count,when,round as spark_round

spark=(SparkSession.builder.appName('RentalReferenceSparkHDFS').master('local[*]').getOrCreate())
src='hdfs://127.0.0.1:9000/rental-project/clean/cleaned_rentals.csv'
df=spark.read.option('header',True).option('inferSchema',True).csv(src)
# Course-taught filter, groupBy, agg, and orderBy operations.
village=df.filter((col('kind')=='village') & col('district').isNotNull())
community=df.filter((col('kind')=='community') & col('district').isNotNull() & (col('district')!='-'))
va=village.groupBy('district').agg(count('name').alias('sample_count'),spark_round(avg('城中村单间租金'),2).alias('studio_avg'),spark_round(avg('城中村一房一厅租金'),2).alias('one_bed_avg'),spark_round(avg('城中村两房租金'),2).alias('two_bed_avg'),spark_round(avg('城中村三房及以上租金'),2).alias('three_bed_plus_avg')).orderBy(col('studio_avg').desc())
ca=community.groupBy('district').agg(count('name').alias('sample_count'),spark_round(avg(when(col('小区低密度租金')>0,col('小区低密度租金'))),2).alias('low_density_avg'),spark_round(avg(when(col('小区多层租金')>0,col('小区多层租金'))),2).alias('midrise_avg'),spark_round(avg(when(col('小区高层租金')>0,col('小区高层租金'))),2).alias('highrise_avg')).orderBy(col('highrise_avg').desc())
print('=== Village by district ===');va.show(20,False)
print('=== Community by district ===');ca.show(20,False)
va.coalesce(1).write.mode('overwrite').option('header',True).csv('hdfs://127.0.0.1:9000/rental-project/analysis/village_by_district')
ca.coalesce(1).write.mode('overwrite').option('header',True).csv('hdfs://127.0.0.1:9000/rental-project/analysis/community_by_district')

spark.stop()
