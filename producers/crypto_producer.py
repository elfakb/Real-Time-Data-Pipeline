import yfinance as yf
import json 
import time 
import random 
from kafka import KafkaProducer
from datetime import datetime

#kafla producer settings
producer = KafkaProducer(
    bootstrap_servers = ['localhost:9092'],
    value_serializer = lambda x: json.dumps(x).encode('utf-8'),
    api_version= (0,10,1),
    acks='all',
    retries=3
)

topic_name = 'crypto-prices'
symbol = 'BTC-USD'
#cretae topic in kafka
#docker exec -it kafka kafka-topics --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic crypto_prices

print(f"Starting Data Stream: {symbol} (Yahoo Finance Based)")
print(f"Target Topic: {topic_name}")
print("-" * 50)

def fetch_data():
    ticker= yf.Ticker(symbol)
    #yahoo finance ticker(stock) object
    while True:
        try:
            try:
                 #real time data fetch 
                real_price = ticker.fast_info['last_price']
                if real_price is None: raise ValueError("No price")
            except:
                real_price = ticker.history(period = '1d')['Close'].iloc[-1]# daily close price today- yesterday
            
            #simulate second exchange
            noise = random.uniform(-0.002, 0.002)
            simulated_price = real_price * (1 + noise)

            spread = abs(real_price - simulated_price)
            timestamp = datetime.now().isoformat()

            data = {
                'timestamp': timestamp,
                'symbol': 'BTC/USDT',
                'exchange_a': 'Binance',
                'price_a': round(real_price,2),
                'exchange_b': 'Kraken',
                'price_b': round(simulated_price,2),
                'spread': round(spread,2),
                'arbitrage_opportunity': spread > 50 #if spread > 50 dollar alert
            }

            producer.send(topic_name, value= data)
            print(f"BTC: {real_price:.2f}$ | spread: {spread:.2f}$ | {'ALERT' if spread > 50 else ''}")
            time.sleep(3)

        except Exception as e:
            print(f"ERROR: {str(e)}")
            time.sleep(2)

if __name__ == "__main__":
    fetch_data()