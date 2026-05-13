FROM php:8.2-cli-bookworm

ARG UID=1000
ARG GID=1000

COPY --from=composer:2 /usr/bin/composer /usr/local/bin/composer

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        git \
        libpq-dev \
        librdkafka-dev \
        libzip-dev \
        nodejs \
        npm \
        unzip \
        zip \
        ${PHPIZE_DEPS} \
    && docker-php-ext-install bcmath pcntl pdo_pgsql zip \
    && pecl install rdkafka \
    && docker-php-ext-enable rdkafka \
    && git config --system --add safe.directory /var/www/html \
    && groupadd -g "${GID}" app \
    && useradd -m -u "${UID}" -g app -s /bin/sh app \
    && mkdir -p /home/app/.composer/cache /var/www/html \
    && chown -R app:app /home/app /var/www/html \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /tmp/pear

COPY docker/app/php.ini /usr/local/etc/php/conf.d/app.ini

WORKDIR /var/www/html

USER app
