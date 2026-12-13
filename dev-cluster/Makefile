FLINK := $(abspath ..)
SQL_CLIENT := docker compose exec sql-gateway bin/sql-client.sh gateway --endpoint localhost:8083

.PHONY: build up reload down demo sql logs

# Build the planner jar (planner + the two modules that package it), in a JDK 17 container.
build:
	docker run --rm --user $$(id -u):$$(id -g) -e HOME=/tmp \
	  -v $$HOME/.m2:/tmp/.m2 -v $(FLINK):/flink -w /flink \
	  maven:3.9-eclipse-temurin-17 ./mvnw -B -Duser.home=/tmp \
	  clean package -Dmaven.test.skip=true -Dfast -T1C \
	  -pl flink-table/flink-table-planner,flink-table/flink-table-planner-loader-bundle,flink-table/flink-table-planner-loader

up:
	docker compose up --wait

# Recreate the containers so they pick up a rebuilt jar.
reload:
	docker compose up --wait --force-recreate

down:
	docker compose down

demo:
	$(SQL_CLIENT) -f /opt/flink/sql/demo.sql

sql:
	$(SQL_CLIENT)

# Planner debug output only.
logs:
	docker compose logs -f --no-log-prefix sql-gateway | \
	  awk '/^[0-9]{4}-/ { show = /queryflow/ } show { print; fflush() }'

dev: build reload demo logs
