from confluent_kafka import Consumer
import requests
import json
from mock_server_test.mock_server import app

mock_url="http://localhost:3001/sms"
varta_url="http://varta:5000/sms"

headers={
    "Content-Type":"application/json",
    "my-api-key":"27432c5a1e4c8777219d507ce6e588a8",
    "name":"M.Shijin"
}

def runconsumer():
    consumer=Consumer({
        'bootstrap.servers':'localhost:9092',
        'group.id':'consumer-group1'
        # 'auto.offset.reset':'earliest'
    })
    topic="test-topic"
    consumer.subscribe([topic])
 
    print("Consumer started......")


    while True:
        raw=consumer.poll(1) # timeout of 1 second
        if raw is None:
            continue
        if raw.error():
            print(f"Consumer error: {raw.error()}")
            continue
        # print(f"Received raw message: {raw}")
        # print(f"Received raw.value message: {raw.value().decode('utf-8')}")
        # print(f"This is my raw header:  {dict(raw.headers()).get('endpoint').decode('utf-8')}")


        if (dict(raw.headers()).get('endpoint').decode('utf-8'))=="/test/sms":

            msg=raw.value().decode('utf-8')
            data=json.loads(msg)
            # print(f"this is my data: {data}")
            response=requests.post(mock_url, headers=headers, json=data)
            print(f"Mock Server Response:  {response.text}")
            # print(f"Mock Server Response: {response.status_code}, {response.json()}")

        elif (dict(raw.headers()).get('endpoint').decode('utf-8'))=="/prod/sms":
            msg=raw.value().decode('utf-8')
            data=json.loads(msg)
            response=requests.post(varta_url,headers=headers,json=data )
            print(f"Varta Server Response:  {response.json().get('message')}  {response.json()}")

        else:
            return
            
 
if __name__=="__main__":
    runconsumer()
