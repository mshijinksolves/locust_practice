from urllib import response
from flask import Flask, request, jsonify
import uuid
from datetime import datetime
import random
import secrets
import psycopg2

def get_db_connection():
    conn=psycopg2.connect(
        host="localhost",
        database="credential_db",
        user="myuser",
        password="mypassword",
        port="5432"
    )
    return conn



app=Flask(__name__)

status_options=["queued","sending","sent","failed","delivered","undelivered"]


# Route that checks api key it exists , it runs before any request id accessible

@app.before_request

def check_api_key():
    if request.endpoint in ('register','index'):
        return None
    
    api_key=request.headers.get("my-api-key")
    name=request.headers.get("name")

    if not api_key:
        return jsonify({"error": "Your Api key is missing, Please provide a valid api-key"}), 401
    
    conn=get_db_connection()
    curr=conn.cursor()

    curr.execute("Select * from api_credentials where api_key=%s",(api_key,))
    user=curr.fetchone()

    if not user:
        return jsonify({"error":" Invalid API Key"}), 403
    if user[1]!=name:
        return jsonify({"error":"Your registered API_KEY does not match with your name:"}),403
    
    conn.commit()
    conn.close()

    return None
    

@app.route('/', methods=['GET'])
def index():
    return "Welcome to the SMS Mock Server"


# route for registering a API_KEY
@app.route('/register',methods={'POST'})
def register():

    data=request.get_json()
    name=data.get("name")

    if not name:
        return jsonify({"error":"Name is required, Please mention your name"}), 400
    
    api_key=secrets.token_hex(16)
 
    conn=get_db_connection()
    curr=conn.cursor()


    curr.execute("INSERT INTO api_credentials (name, api_key) VALUES (%s, %s)",(name, api_key))
    conn.commit()
    conn.close()

    return jsonify({"name":name, "api_key":api_key}), 201


    

@app.route('/sms', methods=['POST'])

def sms():

    msg = request.get_json() #get json body

    print(f"Received SMS data from the consumer: {msg}")

    return "Response from the Mock Server running at localhost:3000"


    # response = {
    # "sid": str(uuid.uuid4()),  # fake Twilio SID
    # "date_created": datetime.utcnow().isoformat(),
    # "date_updated": datetime.utcnow().isoformat(),
    # "date_sent":None,
    # "account_sid": str(uuid.uuid4()),
    # "to":msg.get("to"),
    # "from":msg.get("from"),
    # "body":msg.get("body"),
    # "status": random.choice(status_options)        # like Twilio's initial status
    # }

    # return jsonify(response), 200


if __name__ == '__main__':
    app.run(port=3001)