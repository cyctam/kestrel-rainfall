#!/usr/bin/env python3
"""Small read-only SSE bridge for the Kestrel browser UI."""
import json, os, threading, time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from confluent_kafka import Consumer
EVENTS=deque(maxlen=100); LOCK=threading.Lock(); STATE={'connected':False,'last_message':None}
BOOT=os.getenv('KAFKA_BOOTSTRAP','localhost:29092')
def consume():
 c=Consumer({'bootstrap.servers':BOOT,'group.id':'kestrel-browser-feed','auto.offset.reset':'latest','enable.auto.commit':True})
 c.subscribe(['rainfall.raw','rainfall.predictions']); STATE['connected']=True
 while True:
  m=c.poll(1)
  if m is None: continue
  if m.error(): continue
  try: obj=json.loads(m.value())
  except Exception: continue
  item={'topic':m.topic(),'received_at':time.time(),'data':obj}
  with LOCK: EVENTS.append(item); STATE['last_message']=item['received_at']
class H(BaseHTTPRequestHandler):
 def headers(self,typ):
  self.send_response(200); self.send_header('Content-Type',typ); self.send_header('Access-Control-Allow-Origin','*'); self.send_header('Cache-Control','no-cache'); self.end_headers()
 def do_GET(self):
  if self.path=='/api/health':
   self.headers('application/json'); self.wfile.write(json.dumps(STATE).encode()); return
  if self.path!='/api/stream': self.send_error(404); return
  self.headers('text/event-stream; charset=utf-8')
  cursor=0
  try:
   while True:
    with LOCK: batch=list(EVENTS)[cursor:]; total=len(EVENTS)
    # deque may roll over; reset cursor safely to newest window
    if cursor>total: cursor=0; batch=list(EVENTS)
    for item in batch:
     self.wfile.write(('data: '+json.dumps(item)+'\n\n').encode()); self.wfile.flush()
    cursor=total
    if not batch: self.wfile.write(b': keepalive\n\n'); self.wfile.flush()
    time.sleep(1)
  except (BrokenPipeError,ConnectionResetError): pass
 def log_message(self,*a): pass
if __name__=='__main__':
 threading.Thread(target=consume,daemon=True).start()
 print('Kestrel SSE bridge listening on http://0.0.0.0:8765')
 ThreadingHTTPServer(('0.0.0.0',8765),H).serve_forever()
