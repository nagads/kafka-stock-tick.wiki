# Setting up Aiven Kafka For Real time Stock Ticks

**Objective**: In this blog, we will be setting up Aiven provisioned Kafka to store real time price and other stock information. At the end of this article, you will be familiar with

1. Creating Kafka Service in Aiven
2. Creating Kafka Topic
3. Writing a Kafka client program to pull real time stock information and post to Aiven Kafka
4. Integrating Kafka Service metrics with Aiven InfluxDB timeseries database and Grafana


***

## 1. Creating Kafka Service in Aiven

Aiven makes it a breeze to set up Kafka Service. Sign up for free account and select the region closest to us and a start up plan to start with.

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/img3.png)

Once the service is created, we download Access Key, Access Certificate and CA Certificate files. We will be using them in subsequent steps
![](https://github.com/nagads/kafka-stock-tick/blob/master/images/img4.png)

We make sure that Kafka REST is enabled. This will help us to fetch and view messages on Aiven console.

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/img5.png)

***


## 2. Creating Kafka Topic

In this step, we will be creating Kafka Topic stock-ticks. This is where our client will be posting real time messages to.

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/img6.png)


***


## 3. Writing Kafka Client Program in Python

We would like to give Kafka a spin with the most volatile and real time data. Well, whats more volatile than Bitcoin these days?

We sign up for finnhub.io, (a finance information portal which consolidates information from stock/crypto exchanges) and get its free api key. 

As we are aware, Websocket protocol is the best fit to fetch real time information. 

Here is the code snippet from **finnhubquote.py** to fetch information using websocket. Please initialize token variable with your finnub apikey.




`if __name__ == "__main__":
    websocket.enableTrace(True)
    ws = websocket.WebSocketApp("wss://ws.finnhub.io?token="+token,
                              on_message = on_message,
                              on_error = on_error,
                              on_close = on_close)
    ws.on_open = on_open
    ws.run_forever()`



Subscribe to get Bitcoin real time price from BINANCE exchange.

`def on_open(ws):
   #ws.send('{"type":"subscribe","symbol":"AAPL"}')
    #s.send('{"type":"subscribe","symbol":"AMZN"}')
    ws.send('{"type":"subscribe","symbol":"BINANCE:BTCUSDT"}')
   #ws.send('{"type":"subscribe","symbol":"IC MARKETS:1"}')`




Communicating from python to Aiven Kafka is very easy. Place cert files downloaded in Step 1 in the certs folder of this project.
Below snippet in **finnhubquote.py** initializes Kafka Producer.

`
producer = KafkaProducer(
    bootstrap_servers="kafka-stock-tick-sample-koride-7a85.aivencloud.com:20158",
    #bootstrap_servers="<INSTANCE_NAME>-<PROJECT_NAME>.aivencloud.com:<PORT>",
    security_protocol="SSL",
    ssl_cafile=folderName+"ca.pem",
    ssl_certfile=folderName+"service.cert",
    ssl_keyfile=folderName+"service.key",
    value_serializer=lambda v: json.dumps(v).encode('ascii'),
    key_serializer=lambda v: json.dumps(v).encode('ascii')

)

`


Finally, we will enrich finnhub information with a unique id which will serve as our unique key and add an ISO format timestamp to help us consume and analyze messages.



`def on_message(ws, message):
    uuidgen = str(uuid.uuid4())
    timestamp = datetime.datetime.utcnow().isoformat()
    result = json.loads(message)
    result["timestamp"] = timestamp
    #result["uuid"] = uuidgen
    #message = "{\"timestamp\":"+timestamp+message+"}"
    print("key: "+uuidgen)
    #print("value: ")
    print(json.dumps(result))
    producer.send("stock-ticks",
                  key={"key": uuidgen},
                  value={"message": json.dumps(result)}
                  )
    producer.flush()`


Do note that we have made a liberal use of json.load and json.dump for back and forth transformation from string to json and vice versa.



Please note that kafka producer finally converts json objects to json strings for both key and value attributes. This is done using key_serializer and value_serializer and abstracted from us.


Thats it. Now we can run finnhubquote.py and relish the volatility of Bitcoin price from Aiven Kafka Console.


![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image9.png)

Do note that Kafka is able to store messages coming in realtime.



***


## 4. Integrating Kafka Service metrics with Aiven InfluxDB timeseries database and Grafana

In this step, we would like to delve deeper into metrics ok Kafka. Aiven by default provides this information in Metrics tab, but we would love to see if we can wire this up with InfluxDB timeseries db and Grafana, for deeper insights.

We proceed to Kafka Service, Service Integrations section and create InfluxDB service for integration

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image10.png)

Then we proceed to create a Grafana Service

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image11.png)

The idea is to send kafka metrics to Influxdb which in turn becomes a datasource to Grafana

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image12.png)


This is how it looks the service console would look like after the set up.

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image13.png)

We proceed to Grafana console after noting down URL and credentials from Services console.

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image15.png)

However we may find that Grafana shows no information. Lets check if Grafana is wired correctly with InfluxDB

We test DataSource configuration in Grafana console and see that we have a Bad Request  error.

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image16.png)


To fix this, copy InfluxDB password from Service Console->Influx DB Service

Paste it in Grafana->Data Source Configuration->Influx DB Details->Password

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image17.png)

Now we can see the message that DataSource is working.

Now lets see if Grafana displays our Kafka Metrics

![](https://github.com/nagads/kafka-stock-tick/blob/master/images/image18.png)



### Wow thats beautiful. Isnt it?

### Please note I have omitted information on latest versions of InfluxDB and purpose/advantages of timeseries database for brevity. Lets save it for our next article.

### Till then.. stay safe, stay open, with Aiven.





