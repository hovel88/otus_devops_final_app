#!/usr/bin/env python3

'''Утилита, которая играет роль импровизированного сервиса для кеша'''

from flask import Flask, make_response, redirect, request
from functools import partial
from datetime import datetime
import grpc
import fnv
import re
import os
import sys
import logging
import logging.config

import pb.storage_pb2_grpc as pb_storage_service
import pb.storage_types_pb2 as pb_storage_messages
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

_ENV_SERVICE_NAME             = os.environ.get('SERVICE_NAME', "service_front")
_ENV_TRACE_SRV_ENDPOINT       = os.environ.get('TRACE_SRV_ENDPOINT', "localhost:4317")
_ENV_AUTH_SRV_GRPC_ENDPOINT   = os.environ.get('AUTH_SRV_GRPC_ENDPOINT', "localhost:10001")
_ENV_CACHE_SRV_GRPC_ENDPOINT  = os.environ.get('CACHE_SRV_GRPC_ENDPOINT', "localhost:10002")
_ENV_KEEPER_SRV_GRPC_ENDPOINT = os.environ.get('KEEPER_SRV_GRPC_ENDPOINT', "localhost:10003")
_ENV_HTTP_PORT                = os.environ.get('HTTP_PORT', 18080)
_ENV_ADDRESS                  = os.environ.get('ADDRESS', '0.0.0.0')
_ENV_ADDRESS_HTTP_PORT        = _ENV_ADDRESS + ':' + str(_ENV_HTTP_PORT)

app = Flask(__name__, static_folder='static')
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
    shorten_request_counter = meter.create_counter(name="shorten_request_counter", unit="1", description="Number of '/shorten' requests")
    hash_request_counter = meter.create_counter(name="hash_request_counter", unit="1", description="Number of '/<hash>' requests")
    logging.getLogger().info("Metrics system successfully initiated")
    return login_request_counter, shorten_request_counter, hash_request_counter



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

@app.route('/', methods = ['GET'])
def handler_index():
    """Обработчик endpoint ('/') для отображения статической страницы"""
    log_request(request)
    with tracer.start_as_current_span("index"):
        response = app.send_static_file("index.html")
        response.headers['Content-Type'] = 'text/html'
        return response

@app.route('/favicon.ico', methods = ['GET'])
def handler_favicon():
    """Обработчик endpoint ('/favicon.ico') для отображения статической страницы"""
    log_request(request)
    with tracer.start_as_current_span("favicon"):
        response = app.send_static_file("favicon.png")
        response.headers['Content-Type'] = 'image/x-icon'
        return response

@app.route("/login", methods = ['POST'])
def handler_login():
    """Обработчик endpoint ('/login') для авторизации"""
    log_request(request)
    login_counter.add(1)
    with tracer.start_as_current_span("login") as span:
        body = request.json
        if 'username' not in body or 'password' not in body:
            resp_data = "cannot get credentials json from body"

            span.set_attribute("error", True)
            span.add_event("{0}: body = '{1}'".format(resp_data, body))
            span.set_status(StatusCode.ERROR, resp_data)
            return make_response(resp_data, 400)

        username = body['username']
        password = body['password']
        if not app.config['auth_srv'].connection_established():
            resp_data = "cannot authenticate in Auth service: connection is not established"
            reconnect_auth_srv()

            logging.getLogger().debug("{0}: username = '{1}'".format(resp_data, username))
            span.add_event("{0}: username = '{1}'".format(resp_data, username))
            return make_response(resp_data, 500)

        response = app.config['auth_srv'].Login(pb_auth_messages.LoginRequest(user=username,password=password))
        if not response:
            resp_data = "cannot authenticate in Auth service: internal error"

            logging.getLogger().debug("{0}: username = '{1}'".format(resp_data, username))
            span.add_event("{0}: username = '{1}'".format(resp_data, username))
            return make_response(resp_data, 500)

        token     = response.token
        expire_at = response.expire_at
        if not token or not expire_at:
        # token, expire_at, ok = Login(username, password)
        # if not ok:
            resp_data = "authentication failed"

            span.set_attribute("error", True)
            span.set_attribute("username", username)
            span.add_event(resp_data)
            span.set_status(StatusCode.ERROR, resp_data)
            return make_response(resp_data, 400)
        else:
            resp_data = "authentication successful"

            span.set_attribute("username", username)
            span.add_event(resp_data)
            response = make_response(resp_data, 200)
            response.set_cookie(key='session_token', value=token, expires=expire_at)
            return response

@app.route("/shorten", methods = ['POST'])
def handler_shorten():
    """Обработчик endpoint ('/shorten') для выполнения минификации URL"""
    log_request(request)
    shorten_counter.add(1)
    with tracer.start_as_current_span("shorten") as span:
        if 'session_token' not in request.cookies:
            resp_data = "session token expected"

            span.set_attribute("error", True)
            span.add_event(resp_data)
            span.set_status(StatusCode.ERROR, resp_data)
            return make_response(resp_data, 401)

        token = request.cookies.get('session_token')
        body = request.data.decode()
        metadata = [('trololo', body)]
        if not app.config['auth_srv'].connection_established():
            resp_data = "cannot authenticate in Auth service: connection is not established"
            reconnect_auth_srv()

            logging.getLogger().debug("{0}: token = '{1}'".format(resp_data, token))
            span.add_event("{0}: token = '{1}'".format(resp_data, token))
            return make_response(resp_data, 500)

        response = app.config['auth_srv'].Validate(pb_auth_messages.ValidateRequest(token=token))
        if not response:
            resp_data = "cannot authenticate in Auth service: internal error"

            logging.getLogger().debug("{0}: token = '{1}'".format(resp_data, token))
            span.add_event("{0}: token = '{1}'".format(resp_data, token))
            return make_response(resp_data, 500)

        ok = response.result
        if not ok:
        # if not Validate(token):
            resp_data = "invalid session token"

            span.set_attribute("error", True)
            span.add_event(resp_data)
            span.set_status(StatusCode.ERROR, resp_data)
            return make_response(resp_data, 401)

        if not is_long_correct(body):
            resp_data = "there is not a valid URL in request"

            span.set_attribute("error", True)
            span.add_event("{0}: body = '{1}'".format(resp_data, body))
            span.set_status(StatusCode.ERROR, resp_data)
            return make_response(resp_data, 400)

        long_url  = body
        short_url = get_hash(long_url)
        if not app.config['keeper_srv'].connection_established():
            resp_data = "cannot put short path in Keeper Storage service: connection is not established"
            reconnect_keeper_srv()

            logging.getLogger().debug("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))
            span.add_event("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))
        else:
            response = app.config['keeper_srv'].Put(pb_storage_messages.PutRequest(long_url=long_url,short_url=short_url), metadata=metadata)
            if not response:
                resp_data = "cannot put short path in Keeper Storage service: internal error"
                logging.getLogger().debug("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))
                span.add_event("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))

        if not app.config['cache_srv'].connection_established():
            resp_data = "cannot put short path in Cache Storage service: connection is not established"
            reconnect_cache_srv()

            logging.getLogger().debug("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))
            span.add_event("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))
        else:
            response = app.config['cache_srv'].Put(pb_storage_messages.PutRequest(long_url=long_url,short_url=short_url), metadata=metadata)
            if not response:
                resp_data = "cannot put short path in Cache Storage service: internal error"
                logging.getLogger().debug("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))
                span.add_event("{0}: '{1}' -> '{2}'".format(resp_data, long_url, short_url))

        resp_data = short_url

        span.set_attribute("long_url", long_url)
        span.set_attribute("short_url", short_url)
        span.add_event("'{0}' is short URL of '{1}'".format(short_url, long_url))
        return make_response(resp_data, 200, {"Content-Type": "application/text"})

@app.route("/<string:path>", methods = ['GET'])
def handler_hash(path):
    """Обработчик endpoint ('/{[0-9a-fA-F]{8}}') для извлечения URL из хэша"""
    log_request(request)
    hash_counter.add(1)
    with tracer.start_as_current_span("hash_" + path) as span:
        data = request.url.split('/')
        short_url = data[len(data)-1]
        metadata = [('ololo', short_url)]
        if not is_short_correct(short_url):
            resp_data = "is not a valid short path in request"
            logging.getLogger().debug("'{0}' {1}".format(short_url, resp_data))

            span.set_attribute("error", True)
            span.add_event("'{0}' {1}".format(short_url, resp_data))
            span.set_status(StatusCode.ERROR, resp_data)
            return make_response(resp_data, 400)

        long_url = ""
        total_errors = {}

        found_in_cache = True
        if not app.config['cache_srv'].connection_established():
            found_in_cache = False
            resp_data = "cannot find short path in Cache Storage service: connection is not established"
            reconnect_cache_srv()

            logging.getLogger().debug("{0}: '{1}'".format(resp_data, short_url))
            span.add_event("{0}: '{1}'".format(resp_data, short_url))
        else:
            response = app.config['cache_srv'].Get(pb_storage_messages.GetRequest(short_url=short_url), metadata=metadata)
            if not response or not response.long_url:
                found_in_cache = False
                resp_data = "cannot find short path in Cache Storage service: internal error"
                logging.getLogger().debug("{0}: '{1}'".format(resp_data, short_url))
                span.add_event("{0}: '{1}'".format(resp_data, short_url))
            else:
                long_url = response.long_url
                resp_data = "short path was found in Cache Storage service"
                logging.getLogger().debug("{0}: '{1}' -> '{2}'".format(resp_data, short_url, long_url))
                span.set_attribute("long_url", long_url)
                span.set_attribute("short_url", short_url)
                span.set_attribute("found_in", "Cache Storage")
                span.add_event("{0}: '{1}' -> '{2}'".format(resp_data, short_url, long_url))

        total_errors['cache'] = resp_data
        if found_in_cache:
            return redirect(long_url, 303)

        found_in_keeper = True
        if not app.config['keeper_srv'].connection_established():
            found_in_keeper = False
            resp_data = "cannot find short path in Keeper Storage service: connection is not established"
            reconnect_keeper_srv()

            logging.getLogger().debug("{0}: '{1}'".format(resp_data, short_url))
            span.add_event("{0}: '{1}'".format(resp_data, short_url))
        else:
            response = app.config['keeper_srv'].Get(pb_storage_messages.GetRequest(short_url=short_url), metadata=metadata)
            if not response or not response.long_url:
                found_in_keeper = False
                resp_data = "cannot find short path in Keeper Storage service: internal error"
                logging.getLogger().debug("{0}: '{1}'".format(resp_data, short_url))
                span.add_event("{0}: '{1}'".format(resp_data, short_url))
            else:
                long_url = response.long_url
                resp_data = "short path was found in Keeper Storage service"
                logging.getLogger().debug("{0}: '{1}' -> '{2}'".format(resp_data, short_url, long_url))
                span.set_attribute("long_url", long_url)
                span.set_attribute("short_url", short_url)
                span.set_attribute("found_in", "Keeper Storage")
                span.add_event("{0}: '{1}' -> '{2}'".format(resp_data, short_url, long_url))

        total_errors['keeper'] = resp_data
        if found_in_keeper:
            return redirect(long_url, 303)

        span.set_attribute("error", True)
        span.set_status(StatusCode.ERROR, "epic fail!")
        return make_response(total_errors, 500)



# ---------------------------------------------------------
# класс-обработчик gRPC запросов

class ServiceClient:
    def __init__(self, service_module, stub_name, host_port, timeout=10):
        self.timeout = timeout
        channel = grpc.insecure_channel(host_port)
        try:
            grpc.channel_ready_future(channel).result(timeout=10)
            self.connected = True
        except grpc.FutureTimeoutError:
            logging.getLogger().error("error connecting to server '{0}'".format(host_port))
            self.connected = False
        if self.connected:
            self.stub = getattr(service_module, stub_name)(channel)

    def __getattr__(self, attr):
        if not self.connected:
            logging.getLogger().error("cannot perform call, service not connected")
        else:
            return partial(self._wrapped_call, self.stub, attr)

    # args[0]: stub,
    # args[1]: function to call,
    # args[3]: Request
    # kwargs: keyword arguments
    def _wrapped_call(self, *args, **kwargs):
        try:
            return getattr(args[0], args[1])(args[2], **kwargs, timeout=self.timeout)
        except grpc.RpcError as e:
            logging.getLogger().error("call '{0}' failed with error: {1}".format(args[1], e.code()))
            raise

    def connection_established(self):
        return self.connected


def log_request(req):
    """Логирует HTTP-запрос"""
    with tracer.start_as_current_span("log_request"):
        logging.getLogger().debug("Visiting page '%s' from %s:%s  (%s)",
            req.url, req.remote_addr, req.environ.get('REMOTE_PORT'), req.method)

def is_short_correct(link):
    """Проверить, что короткий хэш - корректен"""
    return len(short_re.findall(link)) > 0

def is_long_correct(link):
    """Проверить, что обычная URL ссылка - корректна"""
    return len(long_re.findall(link)) > 0

def get_hash(url: str):
    """Получить хэш от URL по алгоритму 32-bit FNV-1a"""
    with tracer.start_as_current_span("get_hash"):
        sum = fnv.hash(url.encode(), algorithm=fnv.fnv_1a, bits=32) # 32-bit FNV-1a algorithm
        return (sum).to_bytes(4, byteorder='little').hex()

def reconnect_keeper_srv():
    app.config['keeper_srv_not_connected_count'] = app.config['keeper_srv_not_connected_count'] + 1
    if app.config['keeper_srv_not_connected_count'] > 3:
        # пробуем переподключиться
        app.config['keeper_srv_not_connected_count'] = 0
        logging.getLogger().error("reconnecting to '{0}'...".format(_ENV_KEEPER_SRV_GRPC_ENDPOINT))
        app.config['keeper_srv'] = ServiceClient(pb_storage_service, 'StorageStub', _ENV_KEEPER_SRV_GRPC_ENDPOINT)

def reconnect_cache_srv():
    app.config['cache_srv_not_connected_count'] = app.config['cache_srv_not_connected_count'] + 1
    if app.config['cache_srv_not_connected_count'] > 3:
        # пробуем переподключиться
        app.config['cache_srv_not_connected_count'] = 0
        logging.getLogger().error("reconnecting to '{0}'...".format(_ENV_CACHE_SRV_GRPC_ENDPOINT))
        app.config['cache_srv'] = ServiceClient(pb_storage_service, 'StorageStub', _ENV_CACHE_SRV_GRPC_ENDPOINT)

def reconnect_auth_srv():
    app.config['auth_srv_not_connected_count'] = app.config['auth_srv_not_connected_count'] + 1
    if app.config['auth_srv_not_connected_count'] > 3:
        # пробуем переподключиться
        app.config['auth_srv_not_connected_count'] = 0
        logging.getLogger().error("reconnecting to '{0}'...".format(_ENV_AUTH_SRV_GRPC_ENDPOINT))
        app.config['auth_srv'] = ServiceClient(pb_auth_service, 'AuthStub', _ENV_AUTH_SRV_GRPC_ENDPOINT)


# ---------------------------------------------------------
# запуск приложения

short_re = re.compile('[a-zA-Z0-9]{8}')
long_re  = re.compile('https?://(?:[-\w.]|%[\da-fA-F]{2})+')

init_logs()
resource = Resource.create({SERVICE_NAME: _ENV_SERVICE_NAME})
tracer   = init_traces(resource)
login_counter, shorten_counter, hash_counter = init_metrics(resource)

if __name__ == '__main__':
    """Основная функция обработчика сервиса"""
    with tracer.start_span("main") as span:
        logging.getLogger().debug("connecting to Keeper service on '{0}'...".format(_ENV_KEEPER_SRV_GRPC_ENDPOINT))
        app.config['keeper_srv_not_connected_count'] = 0
        app.config['keeper_srv'] = ServiceClient(pb_storage_service, 'StorageStub', _ENV_KEEPER_SRV_GRPC_ENDPOINT)
        span.add_event("end of creating connection to Keeper service on '{0}'".format(_ENV_KEEPER_SRV_GRPC_ENDPOINT))

        logging.getLogger().debug("connecting to Cache service on '{0}'...".format(_ENV_CACHE_SRV_GRPC_ENDPOINT))
        app.config['cache_srv_not_connected_count'] = 0
        app.config['cache_srv'] = ServiceClient(pb_storage_service, 'StorageStub', _ENV_CACHE_SRV_GRPC_ENDPOINT)
        span.add_event("end of creating connection to Cache service on '{0}'".format(_ENV_CACHE_SRV_GRPC_ENDPOINT))

        logging.getLogger().debug("connecting to Auth service on '{0}'...".format(_ENV_AUTH_SRV_GRPC_ENDPOINT))
        app.config['auth_srv_not_connected_count'] = 0
        app.config['auth_srv'] = ServiceClient(pb_auth_service, 'AuthStub', _ENV_AUTH_SRV_GRPC_ENDPOINT)
        span.add_event("end of creating connection to Auth service on '{0}'".format(_ENV_AUTH_SRV_GRPC_ENDPOINT))

    logging.getLogger().debug("starting http endpoints on '{0}'...".format(_ENV_ADDRESS_HTTP_PORT))
    app.run(host=_ENV_ADDRESS, port=_ENV_HTTP_PORT)
