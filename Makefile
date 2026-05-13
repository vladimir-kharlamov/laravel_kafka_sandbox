SHELL := /bin/sh
DC := docker compose

.PHONY: up build install migrate test shell artisan logs down reset

up:
	$(DC) up -d

build:
	$(DC) build

install:
	$(DC) run --rm app sh -lc 'if [ ! -f .env ]; then cp .env.example .env; fi; composer install --no-interaction; php artisan key:generate --force'

migrate:
	$(DC) exec app php artisan migrate

test:
	$(DC) exec app php artisan test

shell:
	$(DC) exec app sh

artisan:
	$(DC) exec app php artisan

logs:
	$(DC) logs -f

down:
	$(DC) down

reset:
	$(DC) down -v --remove-orphans
