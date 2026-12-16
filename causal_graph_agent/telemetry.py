"""Real OpenTelemetry SDK spans with JSONL and optional OTLP/HTTP export."""
import json
import threading
import time
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.trace import Status, StatusCode

ATTRIBUTES=('run_id','task_id','graph_version','state_version','action_id','causal_variable_id',
            'hypothesis_id','intervention_id','experiment_id','reflection_id','policy_version','worker_id','lease_token','sequence')


class JSONLExporter(SpanExporter):
    def __init__(self,path):
        self.path=path
        self.lock=threading.Lock()
    def export(self,spans):
        with self.lock,open(self.path,'a') as handle:
            for span in spans:
                handle.write(span.to_json(indent=None)+'\n')
        return SpanExportResult.SUCCESS
    def shutdown(self): pass


class Telemetry:
    def __init__(self,jsonl_path=None,otlp_endpoint=None):
        self.provider=TracerProvider(resource=Resource.create({'service.name':'causal-graph-agent'}))
        if jsonl_path: self.provider.add_span_processor(SimpleSpanProcessor(JSONLExporter(jsonl_path)))
        if otlp_endpoint:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
            self.provider.add_span_processor(SimpleSpanProcessor(OTLPSpanExporter(endpoint=otlp_endpoint,timeout=3)))
        self.tracer=self.provider.get_tracer('causal-graph-agent','0.7.0')
        self.roots={}
        self.attempts={}

    def record(self,event):
        run=event.get('run_id','unknown')
        timestamp=int(event.get('time',time.time())*1_000_000_000)
        if run not in self.roots:
            self.roots[run]=self.tracer.start_span('agent.run',attributes={'run_id':run},start_time=timestamp)
        context=trace.set_span_in_context(self.roots[run])
        identity=(run,event.get('lease_token',event.get('action_id',event.get('task_id'))))
        if event['type']=='task_started':
            self.attempts[identity]=self.tracer.start_span('task.execute',context=context,start_time=timestamp,
                attributes={k:event[k] for k in ATTRIBUTES if event.get(k) is not None})
        elif event['type'] in {'task_finished','lease_expired'} and identity in self.attempts:
            attempt=self.attempts.pop(identity)
            if event.get('error') or event['type']=='lease_expired': attempt.set_status(Status(StatusCode.ERROR,str(event.get('error','lease expired'))))
            attempt.end(end_time=timestamp)
        with self.tracer.start_as_current_span(event['type'],context=context,start_time=timestamp) as span:
            for key in ATTRIBUTES:
                if event.get(key) is not None: span.set_attribute(key,event[key])
            if event.get('error'):
                span.set_status(Status(StatusCode.ERROR,str(event['error'])))
            span.add_event(event['type'])

    def close(self):
        for span in self.attempts.values(): span.end()
        for span in self.roots.values(): span.end()
        self.provider.force_flush()
        self.provider.shutdown()
