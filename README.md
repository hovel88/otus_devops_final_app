# Проект микросервисного приложения для сокращения URL-ссылок

За основу идеи микросервисного приложения взят URL Shortener ([тык](https://github.com/asmyasnikov/webinar-jaeger)).

Однако, он переписан полностью с Golang и Rust на Python. Значительно переработан, и обмазан OTLP (opentelemetry) как для трейсинга, так и для сбора метрик.

У URL Shortener всего две функции:

* сократить длинную ссылку из интернета и отдать короткую;
* обратно из короткой ссылки сделать длинную с переходом по определённому http-коду.

В некотором приближении это упрощенный аналог сервисов Bitly.com и Clck.ru.
Концепция очень проста и в целом может быть реализована в пару функций. Но для искусственного усложнения логика разделена на две части:

1. сокращение ссылок — только для пользователей, у которых есть учётная запись в нашей системе
2. удлинение ссылок — общедоступно, без необходимости иметь учётную запись

На самом деле учетных записей всего две и они зашиты в коде сервиса аутентификации, т.е. они нужны только для показа концепции. При логине, создается токен для сессии пользователя. Этот токен сохраняется в Redis со значением времени жизни токена, равным 600 секунд. Далее - токен протухает и удаляется. Пока токен существует, пользователю будет дана возможность производить сокращение URL ссылок. Сценарий начинается, когда пользователь авторизуется. У него есть учётная запись, где хранятся данные. В http-handler приходит юзернейм и пароль. Соответственно, часть сервиса, отвечающая за логин, должна по юзернейму и паролю вернуть короткоживущий токен (такая вот безопасность!).

Итак, пользователь залогинился, получил токен и с этим токеном может прийти в эндпойнт для укорачивания ссылок. Если токен в системе не протух, его пропускают дальше. Если протух, мы должны возвратить unauthenticated или сделать редирект на страницу логина.

Удлинение происходит так: в сервис поступает запрос с коротким URL. В хвосте у него записан hash, по которому мы обращаемся в хранилище (БД PostgreSQL) и ищем оригинальный длинный URL, а потом делаем на него редирект. Если в хранилище по hash ничего не найдено, сервис возвращает ошибку.

Приложение состоит из четырех микросервисов:

* **service_front** — непосредственно фронт сервиса. Представляет собой HTTP-сервер с одной стороны, которые принимает запросы пользователя. И gRPC-клиент с другой тороны, который связывается с другими сервисами в системе
* **service_keeper** — сохраняет записи "короткий хэш"-"длинный URL" в базу PostgreSQL и извлекает данные из БД
* **service_cache** — чтобы иметь возможность быстро получить длинный URL по короткому хэшу. Этот Cache можно было реализовать на стороне **service_front**, но в нашем случае мы намеренно вынесли его в отдельный микросервис
* **service_auth** — микросервис, позволяющий логиниться и получать короткоживущий токен сессии пользователю, чтобы с ней можно было бы пройти в эндпойнт сокращения URL ссылки

## Основные моменты

Необходимо в CI для проекта задать ряд переменных окружения:

| имя в GitLab CI | имя в .gitlab-ci.yml | примечание |
|---|---|---|
| `CI_YC_TOKEN` | **CI_YC_TOKEN** | токен доступа к инфраструктуре YC, он же **YC_TOKEN** из текста ниже |
| `CI_S3_ACCESS_KEY` | **AWS_ACCESS_KEY_ID** | статический ключ для сервисного аккаунта для доступа к S3 Object Storage, он же **ACCESS_KEY** из текста ниже |
| `CI_S3_SECRET_KEY` | **AWS_SECRET_ACCESS_KEY** | токен для сервисного аккаунта для доступа к S3 Object Storage, он же **SECRET_KEY** из текста ниже |
| `CI_SSH_PRIVATE_KEY` | **SSH_PRIVATE_KEY** | приватная часть ключа для доступа к развернутым ВМ |
| `CI_REGISTRY_KEY` | **CI_REGISTRY_KEY** | ключ от сервисного аккаунта для доступа до Container Registry в YC |
| `CI_REGISTRY_TOKEN` | **CI_REGISTRY_TOKEN** | токен для доступа до Container Registry в YC |
| `CI_REGISTRY` | **CI_REGISTRY** | идентификатор Container Registry в YC |

---
---
---

## Запуск в виде контейнеров

Предварительно может потребоваться собрать образ своей версии PostgreSQL БД (со скриптом инициализации таблицы):

```bash
cd db/
docker build -t lachugin88/url-shortener-keeper-db:1 -f Dockerfile.db .
```

Redis (в виде сервиса **auth_redis**) и PostgreSQL (в виде сервиса **keeper_db**) запускаются контейнерами, разворачиваясь через Docker Compose:

```bash
cd db/
docker compose up -d
```

Для работы системы, были подготовлены несколько образов и Docker-файлов для их сборки:

```bash
cd src/
docker build -t lachugin88/url-shortener-keeper:1 -f dockerfiles/Dockerfile.keeper .
docker build -t lachugin88/url-shortener-cache:1  -f dockerfiles/Dockerfile.cache .
docker build -t lachugin88/url-shortener-auth:1   -f dockerfiles/Dockerfile.auth .
docker build -t lachugin88/url-shortener-front:1  -f dockerfiles/Dockerfile.front .
```

Для их разворачивания можно использовать Docker Compose:

```bash
cd src/
docker compose up -d
```

В каталоге `helm/` был создал Helm Chart для каждого сервиса

```bash
cd helm/
helm create url-shortener-keeper-chart
helm create url-shortener-cache-chart
helm create url-shortener-auth-chart
helm create url-shortener-front-chart
```

## Запуск локально на машине

Если вдруг захочется запустить сервисы не в виде контейнеров, а в виде скриптов

### Предварительные требования

* установить Helm на локальной машине по [инструкции](https://helm.sh/docs/intro/install/)
* установить пакет Protobuf Compiler

```bash
sudo apt install protobuf-compiler
```

* установить пакет виртуального окружения (в примере - для python версии 3.8)

```bash
sudo apt install python3.8-venv
```

* создать и активировать новое виртуальное окружение (в примере - для python версии 3.8)

```bash
python3.8 -m venv ~/.virtualenvs/grpc
. ~/.virtualenvs/grpc/bin/activate
```

* установить драйвер для работы с PostrgeSQL

```bash
python -m pip install psycopg2
```

* установить драйвер для работы с Redis

```bash
python -m pip install redis
```

* установить пакеты для работы с gRPC

```bash
python -m pip install grpcio grpcio-tools
```

* установить пакет Сachetools

```bash
python -m pip install cachetools
```

* установить пакет для получения хеша по алгоритму FNV

```bash
python -m pip install fnv
```

* установить необходимые пакеты для OpenTelemetry

```bash
python -m pip install opentelemetry-distro
python -m pip install opentelemetry-exporter-prometheus
python -m pip install opentelemetry-exporter-otlp-proto-grpc
python -m pip install opentelemetry-instrumentation
python -m pip install opentelemetry-instrumentation-logging
python -m pip install opentelemetry-instrumentation-flask
python -m pip install opentelemetry-instrumentation-grpc
```

### Сборка Protobuf для сервисов

В корне проекта выполнить скрипт, который соберет и разложит Protobuf по необходимым каталогам сервисов

```bash
./local_compile_proto.sh
```

### Запуск скриптов

Экземпляры микросервисов можно запустить в виде обычных скриптов следующими командами:

```bash
cd src/
PYTHONPATH=./pb ./service_auth.py
PYTHONPATH=./pb ./service_keeper.py
PYTHONPATH=./pb ./service_cache.py
PYTHONPATH=./pb ./service_front.py
```
