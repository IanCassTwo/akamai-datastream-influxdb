#!/usr/bin/env python3
from io import BytesIO
from http.server import BaseHTTPRequestHandler, HTTPServer
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
import json
import gzip
import time
import re
import os

# === InfluxDB Configuration ===
INFLUXDB_URL = os.environ.get("INFLUXDB_URL", "localhost:8086")
INFLUXDB_TOKEN = os.environ.get("INFLUXDB_TOKEN", "<token>")
INFLUXDB_ORG = os.environ.get("INFLUXDB_ORG", "<org>")
INFLUXDB_BUCKET = os.environ.get("INFLUXDB_BUCKET", "datastream2")

client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
write_api = client.write_api(write_options=SYNCHRONOUS)

# Akamai send datastream log entries as a json object. When there's a batch of
# log entries, it will send them separated by a newline rather than as a proper
# json array of objects. This helper reformats them so they can be parsed
def parse_json_objects(raw_text):
    raw_text = raw_text.strip()
    if raw_text.startswith("["):
        return json.loads(raw_text)
    fixed_text = "[" + re.sub(r"}\s*{", "},{", raw_text) + "]"
    return json.loads(fixed_text)

class AkamaiHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            # Read Content-Length
            content_length = int(self.headers.get('Content-Length', 0))
            raw_body = self.rfile.read(content_length)

            # Handle gzip if needed
            if self.headers.get('Content-Encoding', '') == 'gzip':
                with gzip.GzipFile(fileobj=BytesIO(raw_body)) as f:
                    body_bytes = f.read()
            else:
                body_bytes = raw_body

            objects = parse_json_objects(body_bytes.decode("utf-8"))
            print(f"Parsed {len(objects)} JSON objects")


            # Insert incoming json fields into InfluxDB. We do this manually
            # so we can have control over whether it's a field or a tag and 
            # how it should be formatted
            for i, obj in enumerate(objects):
                point = Point("akamai_datastream") \
                    .tag("country", str(obj.get("country", "unknown"))) \
                    .tag("statusCode", str(obj.get("statusCode", "unknown"))) \
                    .tag("serverCountry", str(obj.get("serverCountry", "unknown"))) \
                    .tag("cacheStatus", str(obj.get("cacheStatus", 0))) \
                    .tag("reqMethod", str(obj.get("reqMethod", 0))) \
                    .field("path", str(obj.get("reqPath", "unknown"))) \
                    .field("userAgent", str(obj.get("UA", "unknown"))) \
                    .field("bytes", int(obj.get("bytes", 0))) \
                    .field("edgeIP", str(obj.get("edgeIP", "unknown"))) \
                    .field("clientIP", str(obj.get("cliIP", "unknown"))) \
                    .field("downloadTime", float(obj.get("downloadTime", 0))) \
                    .field("reqEndTimeMSec", float(obj.get("reqEndTimeMSec", 0))) \
                    .field("reqTimeSec", float(obj.get("reqTimeSec", 0))) \
                    .field("throughput", float(obj.get("throughput", 0))) \
                    .field("timeToFirstByte", float(obj.get("timeToFirstByte", 0))) \
                    .field("transferTimeMSec", float(obj.get("transferTimeMSec", 0))) \
                    .field("turnAroundTimeMSec", float(obj.get("turnAroundTimeMSec", 0))) \

                # Debug print
                print(point.to_line_protocol())

                write_api.write(bucket=INFLUXDB_BUCKET, record=point)

            # Respond
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK\n")
        except Exception as e:
            print("Error processing POST:", e)
            self.send_response(400)
            self.end_headers()
            self.wfile.write(b"Bad Request\n")

def run(server_class=HTTPServer, handler_class=AkamaiHandler, port=8123):
    server_address = ('', port)
    httpd = server_class(server_address, handler_class)
    print(f"Starting Akamai listener on port {port}...")
    httpd.serve_forever()

if __name__ == "__main__":
    run()

