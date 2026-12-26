#!/usr/bin/env python3
"""Train a Spark ML rainfall-anomaly classifier, or score Kafka stream events."""
import argparse, json, os, urllib.parse, urllib.request
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier

LAT,LON=-6.2088,106.8456
FEATURES=['precipitation_mm','temperature_c','humidity_pct','wind_kmh','hour_sin','hour_cos']
SCHEMA=StructType([StructField('event_id',StringType()),StructField('timestamp',StringType()),
 StructField('temperature_c',DoubleType()),StructField('humidity_pct',DoubleType()),
 StructField('precipitation_mm',DoubleType()),StructField('wind_kmh',DoubleType()),
 StructField('city',StringType()),StructField('source',StringType())])

def historical_rows(start,end):
    q=urllib.parse.urlencode({'latitude':LAT,'longitude':LON,'start_date':start,'end_date':end,
      'hourly':'temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m','timezone':'Asia/Jakarta'})
    req=urllib.request.Request('https://archive-api.open-meteo.com/v1/archive?'+q,headers={'User-Agent':'Kestrel-Rainfall-Lab/1.0'})
    with urllib.request.urlopen(req,timeout=90) as r: obj=json.load(r)
    h=obj['hourly']; out=[]
    for i,t in enumerate(h['time']):
        out.append((t,float(h['temperature_2m'][i] or 0),float(h['relative_humidity_2m'][i] or 0),
          float(h['precipitation'][i] or 0),float(h['wind_speed_10m'][i] or 0)))
    return out

def with_features(df):
    hour=F.hour(F.to_timestamp('timestamp'))
    return (df.withColumn('hour_sin',F.sin(hour*F.lit(2*3.141592653589793/24)))
      .withColumn('hour_cos',F.cos(hour*F.lit(2*3.141592653589793/24))))

def train(spark,path):
    rows=historical_rows(os.getenv('RAIN_START','2022-01-01'),os.getenv('RAIN_END','2025-12-31'))
    if len(rows)<500: raise RuntimeError('Historical Open-Meteo response is too small to train.')
    schema='timestamp string, temperature_c double, humidity_pct double, precipitation_mm double, wind_kmh double'
    df=spark.createDataFrame(rows,schema).na.drop()
    # Operational definition: label the top 5% of hourly rainfall in training history as anomaly.
    threshold=df.approxQuantile('precipitation_mm',[0.95],0.001)[0]
    train_df=with_features(df).withColumn('label',(F.col('precipitation_mm')>=F.lit(threshold)).cast('double'))
    assembler=VectorAssembler(inputCols=FEATURES,outputCol='features',handleInvalid='skip')
    rf=RandomForestClassifier(featuresCol='features',labelCol='label',predictionCol='prediction',
      probabilityCol='probability',numTrees=80,maxDepth=8,seed=42)
    model=Pipeline(stages=[assembler,rf]).fit(train_df)
    model.write().overwrite().save(path)
    print(json.dumps({'model_path':path,'training_rows':len(rows),'anomaly_threshold_mm':threshold,
                      'positive_definition':'historical 95th percentile hourly precipitation'}))

def stream(spark,model_path,bootstrap,source_topic,result_topic,checkpoint):
    model=PipelineModel.load(model_path)
    raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',bootstrap)
      .option('subscribe',source_topic).option('startingOffsets','latest').load())
    parsed=raw.select(F.from_json(F.col('value').cast('string'),SCHEMA).alias('e')).select('e.*').na.drop()
    scored=model.transform(with_features(parsed))
    result=scored.select(F.col('event_id').cast('string').alias('key'),
      F.to_json(F.struct('event_id','timestamp','city','precipitation_mm','temperature_c','humidity_pct',
        'wind_kmh','prediction','probability')).alias('value'))
    q=(result.writeStream.format('kafka').option('kafka.bootstrap.servers',bootstrap)
      .option('topic',result_topic).option('checkpointLocation',checkpoint).outputMode('append').start())
    print('scoring Kafka topic',source_topic,'→',result_topic,'with Spark ML model',model_path)
    q.awaitTermination()

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('mode',choices=['train','stream'])
    ap.add_argument('--model',default='/opt/kestrel/models/rainfall-rf'); ap.add_argument('--bootstrap',default=os.getenv('KAFKA_BOOTSTRAP','localhost:29092'))
    ap.add_argument('--source-topic',default='rainfall.raw'); ap.add_argument('--result-topic',default='rainfall.predictions')
    ap.add_argument('--checkpoint',default='/opt/kestrel/checkpoints/rainfall-ml')
    a=ap.parse_args(); spark=SparkSession.builder.appName('Kestrel-Rainfall-ML').getOrCreate(); spark.sparkContext.setLogLevel('WARN')
    try:
        if a.mode=='train': train(spark,a.model)
        else: stream(spark,a.model,a.bootstrap,a.source_topic,a.result_topic,a.checkpoint)
    finally: spark.stop()
if __name__=='__main__': main()
