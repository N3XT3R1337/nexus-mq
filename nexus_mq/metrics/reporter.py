import asyncio
import json
import time
import threading
from typing import Dict, Optional, Any, List
from http.server import HTTPServer, BaseHTTPRequestHandler
from nexus_mq.metrics.collector import MetricsCollector


class PrometheusReporter:
    def __init__(self, collector: Optional[MetricsCollector] = None):
        self._collector = collector or MetricsCollector()

    def format_metrics(self) -> str:
        lines: List[str] = []
        metrics = self._collector.get_all_metrics()

        for name, data in metrics.get("counters", {}).items():
            labels_str = self._format_labels(data.get("labels", {}))
            lines.append(f"# TYPE {data['name']} counter")
            lines.append(f"{data['name']}{labels_str} {data['value']}")

        for name, data in metrics.get("gauges", {}).items():
            metric_name = data["name"]
            labels_str = self._format_labels(data.get("labels", {}))
            lines.append(f"# TYPE {metric_name} gauge")
            lines.append(f"{metric_name}{labels_str} {data['value']}")

        for name, data in metrics.get("histograms", {}).items():
            metric_name = data["name"]
            lines.append(f"# TYPE {metric_name} summary")
            lines.append(f'{metric_name}{{quantile="0.5"}} {data["p50"]}')
            lines.append(f'{metric_name}{{quantile="0.75"}} {data["p75"]}')
            lines.append(f'{metric_name}{{quantile="0.9"}} {data["p90"]}')
            lines.append(f'{metric_name}{{quantile="0.95"}} {data["p95"]}')
            lines.append(f'{metric_name}{{quantile="0.99"}} {data["p99"]}')
            lines.append(f'{metric_name}{{quantile="0.999"}} {data["p999"]}')
            lines.append(f"{metric_name}_count {data['count']}")
            lines.append(f"{metric_name}_sum {data['total']}")

        lines.append("")
        return "\n".join(lines)

    def _format_labels(self, labels: Dict[str, str]) -> str:
        if not labels:
            return ""
        pairs = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
        return "{" + pairs + "}"


class ConsoleReporter:
    def __init__(
        self,
        collector: Optional[MetricsCollector] = None,
        interval: float = 10.0,
        output_fn: Optional[Any] = None,
    ):
        self._collector = collector or MetricsCollector()
        self._interval = interval
        self._output_fn = output_fn or print
        self._running = False
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._running = True
        self._task = asyncio.ensure_future(self._report_loop())

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _report_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self._interval)
            self.report()

    def report(self) -> str:
        flat = self._collector.get_flat_metrics()
        lines = [f"=== Metrics Report ({time.strftime('%Y-%m-%d %H:%M:%S')}) ==="]
        max_key_len = max((len(k) for k in flat), default=0)

        for key in sorted(flat.keys()):
            value = flat[key]
            if isinstance(value, float):
                formatted = f"{value:.4f}"
            else:
                formatted = str(value)
            lines.append(f"  {key:<{max_key_len + 2}} {formatted}")

        lines.append("=" * 60)
        output = "\n".join(lines)
        self._output_fn(output)
        return output


class JsonReporter:
    def __init__(self, collector: Optional[MetricsCollector] = None):
        self._collector = collector or MetricsCollector()

    def format_metrics(self) -> str:
        metrics = self._collector.get_all_metrics()
        output = {
            "timestamp": time.time(),
            "timestamp_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "metrics": metrics,
        }
        return json.dumps(output, indent=2, default=str)

    def format_flat(self) -> str:
        flat = self._collector.get_flat_metrics()
        output = {
            "timestamp": time.time(),
            "metrics": flat,
        }
        return json.dumps(output, indent=2, default=str)

    def get_health(self) -> Dict[str, Any]:
        flat = self._collector.get_flat_metrics()
        active = flat.get("active_connections", 0)
        return {
            "status": "healthy",
            "timestamp": time.time(),
            "active_connections": active,
            "messages_produced": flat.get("messages_produced_total", 0),
            "messages_consumed": flat.get("messages_consumed_total", 0),
            "messages_in_per_sec": flat.get("messages_in_per_sec", 0),
            "messages_out_per_sec": flat.get("messages_out_per_sec", 0),
        }


class _MetricsRequestHandler(BaseHTTPRequestHandler):
    prometheus_reporter: Optional[PrometheusReporter] = None
    json_reporter: Optional[JsonReporter] = None

    def do_GET(self) -> None:
        if self.path == "/metrics" or self.path == "/metrics/prometheus":
            self._handle_prometheus()
        elif self.path == "/metrics/json":
            self._handle_json()
        elif self.path == "/metrics/flat":
            self._handle_flat_json()
        elif self.path == "/health":
            self._handle_health()
        else:
            self.send_error(404)

    def _handle_prometheus(self) -> None:
        if not self.prometheus_reporter:
            self.send_error(503)
            return
        body = self.prometheus_reporter.format_metrics().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle_json(self) -> None:
        if not self.json_reporter:
            self.send_error(503)
            return
        body = self.json_reporter.format_metrics().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle_flat_json(self) -> None:
        if not self.json_reporter:
            self.send_error(503)
            return
        body = self.json_reporter.format_flat().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle_health(self) -> None:
        if not self.json_reporter:
            self.send_error(503)
            return
        health = self.json_reporter.get_health()
        body = json.dumps(health).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        pass


class MetricsServer:
    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 9090,
        collector: Optional[MetricsCollector] = None,
    ):
        self._host = host
        self._port = port
        self._collector = collector or MetricsCollector()
        self._prometheus = PrometheusReporter(self._collector)
        self._json = JsonReporter(self._collector)
        self._server: Optional[HTTPServer] = None
        self._thread: Optional[threading.Thread] = None
        self._running = False

    def start(self) -> None:
        handler = type(
            "_Handler",
            (_MetricsRequestHandler,),
            {
                "prometheus_reporter": self._prometheus,
                "json_reporter": self._json,
            },
        )
        self._server = HTTPServer((self._host, self._port), handler)
        self._running = True
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        if self._server:
            self._server.serve_forever()

    def stop(self) -> None:
        self._running = False
        if self._server:
            self._server.shutdown()
        if self._thread:
            self._thread.join(timeout=5.0)
        self._server = None
        self._thread = None

    @property
    def url(self) -> str:
        return f"http://{self._host}:{self._port}"

    @property
    def is_running(self) -> bool:
        return self._running
