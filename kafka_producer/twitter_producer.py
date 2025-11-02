from kafka import KafkaProducer
import json
import tweepy
from tweepy import Stream, StreamListener
from utils.config import *

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

class TweetListener(StreamListener):
    def on_data(self, data):
        tweet = json.loads(data)
        if 'text' in tweet:
            text = tweet['text']
            producer.send(KAFKA_TOPIC, value={"text": text})
            print("📤 Sent Tweet:", text[:80])
        return True

    def on_error(self, status):
        print("❌ Error:", status)

auth = tweepy.OAuth1UserHandler(API_KEY, API_SECRET, ACCESS_TOKEN, ACCESS_SECRET)
stream = Stream(auth, TweetListener())
stream.filter(track=['data engineer', 'AI', 'AWS'], languages=['en'])
