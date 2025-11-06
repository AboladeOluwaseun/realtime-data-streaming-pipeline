from datetime import datetime
from airflow import DAG
# from airflow.providers.standard.operators.python import PythonOperator
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'maxibrain',
    'start_date': datetime(2025, 11, 3, 10, 0),
}


def get_data():
    import requests
    

    res = requests.get('https://randomuser.me/api/')
    res = res.json()
    res =res['results'][0]
    return res


def format_data(res):
    data = {}
    location = res['location']
    data['first_name'] = res['name']['first']
    data['last_name'] = res['name']['last']
    data['gender'] = res['gender']
    data['address'] = f"{location['street']['number']} {location['street']['name']}, {location['city']}, {location['state']}, {location['country']}, {location['postcode']}"
    data['postcode'] = location['postcode']
    data['email'] = res['email']
    data['dob'] = res['dob']['date']
    data['registered_date'] = res['registered']['date']
    data['phone'] = res['phone']
    data['picture'] = res['picture']['medium']

    return data

def stream_data():
    import json
    from kafka import KafkaProducer
    import time
    import logging
    init_time= time.time()
    producer = KafkaProducer(
        bootstrap_servers = 'kafka:29092',
        max_block_ms = 5000,
    )
    
    # print(json.dumps(res, indent =3))
    while True:
        if time.time() > init_time + 60:
            break
        try:
            res = get_data()
            res = format_data(res)
            producer.send('users_created', json.dumps(res).encode('utf-8'))
        except Exception as e:
            logging.error(f'An error occures: {e}')
            continue
    
    
with DAG(
    'user_automation',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=True,
) as dag:
    streaming_task = PythonOperator(
        task_id = 'stream_data_from_api',
        python_callable = stream_data
    )

# stream_data()