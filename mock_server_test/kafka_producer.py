from locust import User, task, between, events,constant
from confluent_kafka import Producer
import gevent
import json
import time
from faker import Faker

fake = Faker()


headers=[('endpoint', '/test/sms')]
# headers=[('endpoint', '/prod/sms')]

target_messages = 10000
total_messages=0



class kafkaProducer(User):

    wait_time = constant(1)

    def on_start(self):
        self.producer = Producer({'bootstrap.servers': "localhost:9092"})
        self.topic = "test-topic"



    def delivery_report(self, err, msg, start_time):
        total_time = int((time.time() - start_time) * 1000)

        if err is not None:
            print('sent')
            events.request.fire(
                request_type="Kafka",
                name="Delivery Report",
                response_time=total_time,
                response_length=0,
                exception=Exception(f"Message delivery failed: {err}"),
            )
        else:
            events.request.fire(
                request_type="Kafka",
                name="Delivery Report",
                response_time=total_time,
                response_length=len(msg.value()),
                exception=None,
            )


    @task
    def produce_message(self):
        start_time=time.time()

        global total_messages
        if total_messages >= target_messages:
            # print("Target messages reached. Stopping the indivisual user.")
            self.stop(True)
            return

        payload={
            "message_id":fake.uuid4(),
            "to":fake.phone_number(),
            "from":fake.phone_number(),
            "body":fake.text(max_nb_chars=100)
        }
        
        value=json.dumps(payload).encode('utf-8')

        try:
            self.producer.produce(self.topic, key="Producer", value=value, headers=headers, callback=lambda err, msg: self.delivery_report(err, msg, start_time))# wait for the acknowledgement
            self.producer.poll(0) 
            
            total_messages += 1

            events.request.fire(
                request_type="Kafka",
                name="Produce Message",
                response_time=int((time.time() - start_time) * 1000),
                response_length=len("Test Messages"),
                exception=None,
            )
        
        except Exception as e:
            total_time = int((time.time() - start_time) * 1000)
            events.request.fire(
                request_type="Kafka",
                name="Produce Message",
                response_time=total_time,
                response_length=0,
                exception=e,
            )

    def on_stop(self):
            self.producer.flush()
