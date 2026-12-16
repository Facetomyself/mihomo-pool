#!/usr/bin/env python3
"""End-to-end acceptance on loopback. No subscription and no internet required."""
import argparse
import asyncio
import base64
import concurrent.futures
import contextlib
import http.server
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'python'))
from mihomo_pool import NodeFilter, Pool


class Exit(http.server.BaseHTTPRequestHandler):
    disable_nagle_algorithm = True
    protocol_version = 'HTTP/1.1'

    def do_CONNECT(self):
        host, port = self.path.split(':')
        if host != '127.0.0.1' or port != '99':
            self.send_error(403)
            return
        self.send_response(200)
        self.end_headers()
        self.close_connection = False

    def do_GET(self):
        if 'slow' in self.path:
            time.sleep(.35)
        body = self.server.label.encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def port_block():
    for _ in range(100):
        start = 23000 + secrets.randbelow(8000)
        with contextlib.ExitStack() as stack:
            try:
                for port in range(start, start + 4):
                    sock = stack.enter_context(socket.socket())
                    sock.bind(('127.0.0.1', port))
                return start
            except OSError:
                continue
    raise RuntimeError('no free listener block')


def run(binary, count):
    with tempfile.TemporaryDirectory() as td, contextlib.ExitStack() as stack:
        root = Path(td)
        nodes = []
        for label in ['east', 'west']:
            srv = stack.enter_context(http.server.ThreadingHTTPServer(('127.0.0.1', 0), Exit))
            srv.label = label
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            stack.callback(srv.shutdown)
            nodes.append(dict(name=label, type='http', server='127.0.0.1', port=srv.server_port))
        (root/'nodes.json').write_text(json.dumps(nodes))
        key = root/'controller.key'
        key.write_text(secrets.token_hex(32))
        key.chmod(0o600)
        start = port_block()
        ready = root/'ready.json'
        cmd = [binary, '-dir', td, '-socks', str(start), '-api', str(start+1), '-base', str(start+2),
               '-ready-file', str(ready), '-secret-file', str(key)]
        proc = subprocess.Popen(cmd + ['start','-nodes',str(root/'nodes.json')], stdout=subprocess.PIPE)
        try:
            line = proc.stdout.readline()
            if not line or not json.loads(line)['ok']:
                raise RuntimeError(line)
            status = json.loads(subprocess.check_output(cmd + ['status']))
            assert status['ports'] == status['nodes'] == 2, status
            assert status['state']=='running' and status['pid']==proc.pid, status
            target = 'http://127.0.0.1:99/'
            child = subprocess.Popen(cmd + ['batch','-stream','-no-kernel','-workers','16','-per-node','2'],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            try:
                def write():
                    for i in range(count):
                        name = ['east','west'][i%2]
                        child.stdin.write(json.dumps(dict(id=str(i),tag=name,name_prefix=name,url=target+('slow' if i==0 else str(i))))+'\n')
                        if i==1:
                            child.stdin.flush()
                            if not early.wait(5):
                                raise RuntimeError('writer blocked on early response')
                    child.stdin.close()
                early = threading.Event()
                begin = time.monotonic()
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as tp:
                    future = tp.submit(write)
                    seen = bytearray(count)
                    for idx,raw in enumerate(child.stdout):
                        if idx==0:
                            first_ms = round((time.monotonic()-begin)*1000,2)
                            early.set()
                        item = json.loads(raw)
                        i = int(item['id'])
                        if idx==0:
                            assert i==1, item
                        assert not seen[i], i
                        seen[i] = 1
                        assert item['ok'] and item['tag']==item['node']==base64.b64decode(item['body_b64']).decode(), item
                    future.result()
                assert child.wait(timeout=5)==0 and all(seen)
                elapsed = time.monotonic()-begin
            finally:
                if child.poll() is None:
                    child.terminate(); child.wait(timeout=5)
            async def check_python():
                async with Pool(binary=binary,no_kernel=True,socks_port=start,api_port=start+1,base_port=start+2,
                                ready_file=str(ready),secret_file=str(key)) as client:
                    for name in ['east','west']:
                        rows = await client.map([target]*12, concurrency=4,node_filter=NodeFilter(name_prefix=name))
                        assert len(rows)==12 and all(r.node==name and r.body.decode()==name for r in rows)
            asyncio.run(check_python())
            print(json.dumps(dict(cli=count,python=24,first_ms=first_ms,elapsed=elapsed,req_s=count/elapsed)))
        finally:
            proc.terminate();proc.wait(timeout=12)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('binary')
    parser.add_argument('--count', type=int, default=256)
    args = parser.parse_args()
    if args.count<2:
        parser.error('count must be at least 2')
    run(str(Path(args.binary).resolve()),args.count)
