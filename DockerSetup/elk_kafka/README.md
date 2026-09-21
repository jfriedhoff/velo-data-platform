# Elastic stack (ELK) with Kafka added

This dockercompose is based on https://github.com/deviantony/docker-elk
Check the repo for more information

## Installation
1. In a terminal window go to the directory whre this readme.MD file is located
2. Perform this compose command to initialize the stack
```sh
docker compose up setup
```
(the initialization of users might not work but poses no problem)
3. Perform this compose command to start the stack
```sh
docker compose up
```
4. Go to the hosts file in your OS(in Windows located in C:\Windows\System32\drivers\etc\hosts, in Linux /etc/hosts)
5. Add the following line to the hostfile: 
```
172.0.0.1    kafka
```
This translates the kafka hostname to the local IP address.

6. In Pycharm install the Confluent plugin (Confluent is the company behind Kafka)
6. In PyCharm select the Confluent/Kafka icon on the left side and add a new Kafka connection with the following settings:
```
Configuration source: custom
Bootstrap servers: kafka:9092
Authentication : None
```
7. Open the 06_0_Example_KafkaProducer.py file in PyCharm and run it to send some example messages to Kafka topic "demo"

8. Create a consumer with the Pycharm Confluent plugin to read the messages from the topic "demo" to check whether the messages are sent correctly.