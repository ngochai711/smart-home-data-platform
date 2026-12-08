PROFILE ?= ingestion
COMPOSE = docker compose --profile $(PROFILE)

.PHONY: up down reset ps logs topics mqtt-test

up:            ## Start services of the selected profile
	$(COMPOSE) up -d

down:          ## Stop services, keep data
	$(COMPOSE) down

reset:         ## Stop services and DELETE all data volumes
	$(COMPOSE) down -v

ps:            ## Show service status
	$(COMPOSE) ps

logs:          ## Follow logs of all services
	$(COMPOSE) logs -f

topics:        ## List Kafka topics
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

mqtt-test:     ## Publish one test message to MQTT
	docker exec mosquitto sh -c 'mosquitto_pub -h localhost -u "$$MQTT_USERNAME" -P "$$MQTT_PASSWORD" -t home/test/ping -m hello'
