#!/usr/bin/env python3

'''Утилита, которая играет роль импровизированного сервиса для кеша'''

from flask import Flask, make_response, jsonify
from urllib.parse import urlparse
from concurrent import futures
from datetime import datetime
import redis
import uuid
import grpc
import os
import logging
import logging.config

import pb.auth_pb2_grpc as pb_auth_service
import pb.auth_types_pb2 as pb_auth_messages

# ---------------------------------------------------------
# предоставляем метрики

from typing import Iterable
from prometheus_client import generate_latest

# ---------------------------------------------------------
# предоставляем трейсы

from opentelemetry import trace, metrics
from opentelemetry.trace.status import StatusCode
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.metrics import Observation, CallbackOptions
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.instrumentation.grpc import GrpcInstrumentorServer
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.sdk.resources import SERVICE_NAME, Resource



# ---------------------------------------------------------
# получаем необходимые переменные из окружения

_ENV_SERVICE_NAME       = os.environ.get('SERVICE_NAME', "service_auth")
_ENV_TRACE_SRV_ENDPOINT = os.environ.get('TRACE_SRV_ENDPOINT', "localhost:4317")
_ENV_REDIS_ENDPOINT     = os.environ.get('REDIS_ENDPOINT', "redis://@localhost:6379/0")
_ENV_HTTP_PORT          = os.environ.get('HTTP_PORT', 18081)
_ENV_GRPC_PORT          = os.environ.get('GRPC_PORT', 10001)
_ENV_ADDRESS            = os.environ.get('ADDRESS', '0.0.0.0')
_ENV_ADDRESS_GRPC_PORT  = _ENV_ADDRESS + ':' + str(_ENV_GRPC_PORT)
_ENV_ADDRESS_HTTP_PORT  = _ENV_ADDRESS + ':' + str(_ENV_HTTP_PORT)

app = Flask(__name__)
app.config.update(FLASK_ENV="development")

FlaskInstrumentor().instrument_app(app)
GrpcInstrumentorServer().instrument()



# ---------------------------------------------------------
# функции для инициализации системы метрик, логирования и трейсинга

def init_logs():
    """Инициализация системы логирования приложения"""
    LoggingInstrumentor().instrument(set_logging_format=True)
    LoggingInstrumentor().instrument(log_level=logging.DEBUG)
    logging.config.dictConfig({
        'version': 1,
        'formatters': {
            'default': {
                'format': '%(asctime)s %(levelname)s [%(name)s] [%(filename)s:%(lineno)d] [trace_id=%(otelTraceID)s span_id=%(otelSpanID)s resource.service.name=%(otelServiceName)s trace_sampled=%(otelTraceSampled)s] -- %(message)s',
            }
        },
        'handlers': {
            'default': { 
                'class': 'logging.StreamHandler',
                'stream': 'ext://sys.stdout',  # Default is stderr
                'formatter': 'default'
            }
        },
        'root': {
            'level': 'DEBUG',
            'handlers': ['default']
        }
    })

def init_traces(resource):
    """Инициализация трейсера вызовов приложения"""
    logging.getLogger().info("Trace system initializing...")
    processor = BatchSpanProcessor(OTLPSpanExporter(endpoint='http://' + _ENV_TRACE_SRV_ENDPOINT))
    trace.set_tracer_provider(TracerProvider(resource=resource))
    trace.get_tracer_provider().add_span_processor(processor)
    tracer = trace.get_tracer(__name__)
    logging.getLogger().info("Trace system successfully initiated")
    return tracer

def cpu_time_callback(options: CallbackOptions) -> Iterable[Observation]:
    """Одна из функций подсчета метрик приложения"""
    observations = []
    with open("/proc/stat") as procstat:
        procstat.readline()  # skip the first line
        for line in procstat:
            if not line.startswith("cpu"):
                break
            cpu, *states = line.split()
            observations.append(Observation(int(states[0]) // 100, {"cpu": cpu, "state": "user"}))
            observations.append(Observation(int(states[1]) // 100, {"cpu": cpu, "state": "nice"}))
            observations.append(Observation(int(states[2]) // 100, {"cpu": cpu, "state": "system"}))
    return observations

def init_metrics(resource):
    """Инициализация счетчиков приложения"""
    logging.getLogger().info("Metrics system initializing...")
    metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=[PrometheusMetricReader()]))
    meter = metrics.get_meter_provider().get_meter(__name__)
    meter.create_observable_counter(name="system.cpu.time", callbacks=[cpu_time_callback], unit="s", description="CPU time")
    login_request_counter = meter.create_counter(name="login_request_counter", unit="1", description="Number of '/login' requests")
    validate_request_counter = meter.create_counter(name="validate_request_counter", unit="1", description="Number of '/validate' requests")
    logging.getLogger().info("Metrics system successfully initiated")
    return login_request_counter, validate_request_counter



# ---------------------------------------------------------
# функции для http endpoints

@app.route('/metrics', methods = ['GET'])
def handler_metrics():
    """Обработчик monitoring endpoint ('/metrics') для сбора Prometeus-метрик"""
    return generate_latest()

@app.route("/healthz", methods = ['GET'])
def handler_healthz():
    """Обработчик liveness endpoint ('/healthz') для балансировщика"""
    with tracer.start_as_current_span("healthz"):
        return make_response("ok", 200)



# ---------------------------------------------------------
# класс-обработчик gRPC запросов

class AuthService(pb_auth_service.AuthServicer):
    def Login(self, request, context):
        """обработчик запроса авторизации и получения токена сессии"""
        login_counter.add(1)
        with tracer.start_as_current_span("auth_login") as span:
            metadata = dict(context.invocation_metadata())
            print(metadata)
            username = request.user
            password = request.password
            if username not in users:
                resp_data = "user not found"

                logging.getLogger().error("{0}: user = '{1}'".format(resp_data, username))
                span.set_attribute("error", True)
                span.set_attribute("user", username)
                span.add_event("{0}: user = '{1}'".format(resp_data, username))
                span.set_status(StatusCode.ERROR, resp_data)
                return pb_auth_messages.LoginResponse(token="")

            if users[username] != password:
                resp_data = "wrong password"

                logging.getLogger().error("{0}: user = '{1}'".format(resp_data, username))
                span.set_attribute("error", True)
                span.set_attribute("user", username)
                span.add_event("{0}: user = '{1}'".format(resp_data, username))
                span.set_status(StatusCode.ERROR, resp_data)
                return pb_auth_messages.LoginResponse(token="")

            token = str(uuid.uuid4())
            ttl   = 600
            with app.config['redis_connection'] as conn:
                if not conn.set(token, session_id, ex=ttl):
                    resp_data = "cannot store authentication data, internal error"

                    logging.getLogger().info("{0}: user = '{1}'".format(resp_data, username))
                    span.set_attribute("error", True)
                    span.set_attribute("user", username)
                    span.add_event("{0}: user = '{1}'".format(resp_data, username))
                    span.set_status(StatusCode.ERROR, resp_data)
                    return pb_auth_messages.LoginResponse(token="")
                else:
                    present_date   = datetime.now()
                    unix_timestamp = datetime.timestamp(present_date)
                    exp_at         = int(unix_timestamp + ttl)

                    resp_data = "user authenticated"

                    logging.getLogger().info("{0}: user = '{1}', token = '{2}', expire_at = '{3}'".format(resp_data, username, token, exp_at))
                    span.set_attribute("user", username)
                    span.set_attribute("token", token)
                    span.set_attribute("expire_at", exp_at)
                    span.add_event("{0}: user = '{1}', token = '{2}', expire_at = '{3}'".format(resp_data, username, token, exp_at))
                    return pb_auth_messages.LoginResponse(token=token, expire_at=exp_at)

    def Validate(self, request, context):
        """обработчик запроса на валидацию токена сессии"""
        validate_counter.add(1)
        with tracer.start_as_current_span("auth_validate") as span:
            metadata = dict(context.invocation_metadata())
            print(metadata)
            token = request.token
            with app.config['redis_connection'] as conn:
                stored_session_id = conn.get(token).decode()
                if not stored_session_id:
                    resp_data = "there is no stored data"

                    logging.getLogger().info("{0}: token = '{1}'".format(resp_data, token))
                    span.set_attribute("error", True)
                    span.set_attribute("token", token)
                    span.add_event("{0}: token = '{1}'".format(resp_data, token))
                    span.set_status(StatusCode.ERROR, resp_data)
                    return pb_auth_messages.ValidateResponse(result="")

                if session_id != stored_session_id:
                    resp_data = "wrong session ID"

                    logging.getLogger().info("{0}: token = '{1}', current sID = '{2}', stored sID = '{3}'".format(resp_data, token, session_id, stored_session_id))
                    span.set_attribute("error", True)
                    span.set_attribute("token", token)
                    span.add_event("{0}: token = '{1}', current sID = '{2}', stored sID = '{3}'".format(resp_data, token, session_id, stored_session_id))
                    span.set_status(StatusCode.ERROR, resp_data)
                    return pb_auth_messages.ValidateResponse(result="")

                resp_data = "token exists"

                logging.getLogger().info("{0}: token = '{1}'".format(resp_data, token))
                span.set_attribute("token", token)
                span.add_event("{0}: token = '{1}'".format(resp_data, token))
                return pb_auth_messages.ValidateResponse(result="ok")



# ---------------------------------------------------------
# запуск приложения

session_id = str(uuid.uuid4())
users = {
    "root": "root",
    "user": "user"
}

init_logs()
resource = Resource.create({SERVICE_NAME: _ENV_SERVICE_NAME})
tracer   = init_traces(resource)
login_counter, validate_counter = init_metrics(resource)

if __name__ == '__main__':
    """Основная функция обработчика сервиса"""
    with tracer.start_span("main") as span:
        logging.getLogger().debug("connecting to REDIS on '{0}'...".format(_ENV_REDIS_ENDPOINT))
        result = urlparse(_ENV_REDIS_ENDPOINT)
        username = result.username
        password = result.password
        hostname = result.hostname
        hostport = result.port or 6379
        database = int(result.path[1:]) or 0
        app.config['redis_connection'] = redis.Redis(username = username,
                                                     password = password,
                                                     host     = hostname,
                                                     port     = hostport,
                                                     db       = database)
        span.add_event("end of creating connection to REDIS on '{0}'".format(_ENV_REDIS_ENDPOINT))

        logging.getLogger().debug("creating gRPC server...")
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        span.add_event("gRPC server created")

        logging.getLogger().debug("registering Auth Service...")
        pb_auth_service.add_AuthServicer_to_server(AuthService(), server)
        span.add_event("Auth Service registered")

        logging.getLogger().debug("starting Auth Service service on '{0}'...".format(_ENV_ADDRESS_GRPC_PORT))
        span.add_event("starting Auth Service service on '{0}'...".format(_ENV_ADDRESS_GRPC_PORT))
        server.add_insecure_port(_ENV_ADDRESS_GRPC_PORT)
        server.start()

    logging.getLogger().debug("starting http endpoints on '{0}'...".format(_ENV_ADDRESS_HTTP_PORT))
    app.run(host=_ENV_ADDRESS, port=_ENV_HTTP_PORT)
