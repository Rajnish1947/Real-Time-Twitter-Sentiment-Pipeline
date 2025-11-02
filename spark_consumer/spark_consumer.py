from pyspark.sql import SparkSession
from pyspark.streaming import StreamingContext
from pyspark.streaming.kafka import KafkaUtils
import json
from utils.sentiment_analysis import get_sentiment
from utils.aws_s3_upload import upload_to_s3

spark = SparkSession.builder.appName("TwitterSentiment").getOrCreate()
sc = spark.sparkContext
ssc = StreamingContext(sc, 5)

kafkaStream = KafkaUtils.createStream(ssc, 'localhost:2181', 'spark-streaming', {'twitter_topic': 1})

def process_message(message):
    tweet_json = json.loads(message[1])
    text = tweet_json.get("text", "")
    sentiment = get_sentiment(text)
    data = {"tweet": text, "sentiment": sentiment}
    print("💬", data)
    upload_to_s3(data)

kafkaStream.foreachRDD(lambda rdd: rdd.foreach(process_message))

ssc.start()
ssc.awaitTermination()
