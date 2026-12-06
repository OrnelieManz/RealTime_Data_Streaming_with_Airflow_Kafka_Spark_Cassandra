import pandas as pd
import six
import sys
import os

from datetime import datetime
from airflow import DAG
#from airflow.providers.standard.operators.python import PythonOperator
#for kafka image, if the last version is not working try version 7.4.0
from airflow.operators.python import PythonOperator

if sys.version_info >= (3,12,0):
    sys.modules['kafka.vendor.six.moves'] = six.moves

default_args = {
    'owner': 'Ornelie',
    'start_date': datetime(2025,1,1,00,00)
}

def retrieve_data():
    import os
    import requests
    api_key = os.environ["FINANCIAL_DATA_API_KEY"]
    
    response = requests.get(
        "https://financialdata.net/api/v1/commodity-prices",
        params={
            "identifier": "ZC",
            "key": api_key
        },
        timeout=30
    )

    response.raise_for_status()
    response = response.json()
    return response

def format_data(res, retrieval_type):
    if retrieval_type == 'latest':
        data = {}
        data['trading_symbol'] = res[0]['trading_symbol']
        data['date'] = res[0]['date']
        data['open'] = res[0]['open']
        data['high'] = res[0]['high']
        data['low'] = res[0]['low']
        data['close'] = res[0]['close']
        data['volume'] = res[0]['volume']
    elif retrieval_type == 'all':
        data = {}
        data['trading_symbol'] = [i['trading_symbol'] for i in res]
        data['date'] = [i['date'] for i in res]
        data['open'] = [i['open'] for i in res]
        data['high'] = [i['high'] for i in res]
        data['low'] = [i['low'] for i in res]
        data['close'] = [i['close'] for i in res]
        data['volume'] = [i['volume'] for i in res]
    
    return data  

#results = retrieve_data()
#df = pd.DataFrame(format_data(results,'latest'), index=[0])
#print(df.head())
#print(json.dumps(res, indent=3))

def stream_data():
    import json
    from kafka import KafkaProducer
    import time
    import logging
    
    producer = KafkaProducer(bootstrap_servers=['broker:29092'], max_block_ms=5000)
    current_time = time.time()

    while True:
        if time.time() > current_time + 60:
            break
        try:
            res = retrieve_data()
            res = format_data(res, retrieval_type='latest')
            producer.send('Daily_Zinc_data', json.dumps(res).encode('utf-8'))
        except Exception as e:
            logging.error(f'An error occured: {e}')
            continue



with DAG('commodities_daily_data_streaming',
         default_args = default_args,
         schedule='@daily',
         catchup=False) as dag:
    
    streaming_task = PythonOperator(
        task_id = 'stream_data_from_api',
        python_callable = stream_data
    )


stream_data()
    
