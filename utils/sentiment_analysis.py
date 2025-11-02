from textblob import TextBlob

def get_sentiment(text):
    """Return sentiment polarity score between -1 and 1"""
    try:
        return TextBlob(text).sentiment.polarity
    except:
        return 0.0
