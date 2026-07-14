import json

from kafka import KafkaConsumer

from hdfs import InsecureClient


consumer = KafkaConsumer(

    "news",

    bootstrap_servers="kafka:9092",

    value_deserializer=lambda x: json.loads(x.decode()),

    auto_offset_reset="earliest"

)

client = InsecureClient(

    "http://namenode:9870",

    user="root"

)

try:

    client.makedirs("/news")

except:

    pass

for message in consumer:

    article = message.value

    filename = "/news/news.json"

    try:

        old = client.read(filename).decode()

    except:

        old = ""

    old += json.dumps(article) + "\n"

    client.write(

        filename,

        data=old,

        overwrite=True

    )

    print(article)