#!/usr/bin/env python3

'''Утилита, которая играет роль импровизированного сервиса для кеша'''

from flask import Flask, make_response, jsonify
from cachetools import TTLCache
from concurrent import futures
import grpc
import os
import logging
import logging.config

import pb.storage_pb2_grpc as pb_storage_service
import pb.storage_types_pb2 as pb_storage_messages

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

_ENV_SERVICE_NAME       = os.environ.get('SERVICE_NAME', "service_cache")
_ENV_TRACE_SRV_ENDPOINT = os.environ.get('TRACE_SRV_ENDPOINT', "localhost:4317")
_ENV_HTTP_PORT          = os.environ.get('HTTP_PORT', 18082)
_ENV_GRPC_PORT          = os.environ.get('GRPC_PORT', 10002)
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
    put_request_counter = meter.create_counter(name="put_request_counter", unit="1", description="Number of Put requests")
    get_request_counter = meter.create_counter(name="get_request_counter", unit="1", description="Number of Get requests")
    logging.getLogger().info("Metrics system successfully initiated")
    return put_request_counter, get_request_counter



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

@app.route("/put/<string:short_url>/<string:long_url>", methods = ['GET'])
def handler_put(short_url, long_url):
    """Обработчик endpoint ('/put') для дебажного ввода содержимого кеша"""
    cache[short_url] = long_url
    return make_response("", 200)

@app.route("/list", methods = ['GET'])
def handler_list():
    """Обработчик endpoint ('/list') для дебажного вывода содержимого кеша"""
    result = {}
    for key in cache:
        result[key] = cache[key]
    if not result:
        return make_response("", 200)
    else:
        return make_response(jsonify(result), 200)



# ---------------------------------------------------------
# класс-обработчик gRPC запросов

class CacheStorageService(pb_storage_service.StorageServicer):
    def Put(self, request, context):
        """обработчик запроса на помещение в базу новой записи отображения длинных URL в их короткие хэши"""
        put_counter.add(1)
        with tracer.start_as_current_span("cache_storage_put") as span:
            metadata = dict(context.invocation_metadata())
            print(metadata)
            cache[request.short_url] = request.long_url
            logging.getLogger().debug("put done: long_url = '{0}' short_url = '{1}'".format(request.long_url, request.short_url))

            span.set_attribute("short_url", request.short_url)
            span.set_attribute("long_url", request.long_url)
            span.add_event("put done: long_url = '{0}' short_url = '{1}'".format(request.long_url, request.short_url))
            return pb_storage_messages.PutResponse()

    def Get(self, request, context):
        """обработчик запроса на извлечение из базы длинного URL по его короткому хэшу"""
        get_counter.add(1)
        with tracer.start_as_current_span("cache_storage_get") as span:
            metadata = dict(context.invocation_metadata())
            print(metadata)
            long_url = ""
            if request.short_url in cache:
                long_url = cache[request.short_url]

            if long_url:
                logging.getLogger().debug("get done: short_url = '{0}' long_url = '{1}'".format(request.short_url, long_url))
                span.set_attribute("short_url", request.short_url)
                span.set_attribute("long_url", long_url)
                span.add_event("get done: short_url = '{0}' long_url = '{1}'".format(request.short_url, long_url))
                return pb_storage_messages.GetResponse(long_url=long_url)
            else:
                logging.getLogger().debug("URL for short path '{0}' not found".format(request.short_url))
                span.set_attribute("error", True)
                span.set_attribute("short_url", request.short_url)
                span.add_event("URL for short path '{0}' not found".format(request.short_url))
                span.set_status(StatusCode.ERROR, "URL for short path not found")
                return pb_storage_messages.GetResponse(long_url="")



# ---------------------------------------------------------
# запуск приложения

init_logs()
resource = Resource.create({SERVICE_NAME: _ENV_SERVICE_NAME})
tracer   = init_traces(resource)
put_counter, get_counter = init_metrics(resource)

cache = TTLCache(maxsize = 5, ttl = 60)

if __name__ == '__main__':
    """Основная функция обработчика сервиса"""
    with tracer.start_span("main") as span:
        logging.getLogger().debug("creating gRPC server...")
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        span.add_event("gRPC server created")

        logging.getLogger().debug("registering Cache Storage...")
        pb_storage_service.add_StorageServicer_to_server(CacheStorageService(), server)
        span.add_event("Cache Storage registered")

        logging.getLogger().debug("starting Cache Storage service on '{0}'...".format(_ENV_ADDRESS_GRPC_PORT))
        span.add_event("starting Cache Storage service on '{0}'...".format(_ENV_ADDRESS_GRPC_PORT))
        server.add_insecure_port(_ENV_ADDRESS_GRPC_PORT)
        server.start()

    logging.getLogger().debug("starting http endpoints on '{0}'...".format(_ENV_ADDRESS_HTTP_PORT))
    app.run(host=_ENV_ADDRESS, port=_ENV_HTTP_PORT)
