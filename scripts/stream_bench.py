#!/usr/bin/env python3
"""Compare batch -stream from two builds on Linux. All HTTP responses are local."""
import argparse
import contextlib
import http.server
import json
from pathlib import Path
import subprocess
import tempfile
import threading
import time

from loopback import Exit, port_block


def bench(binary, count, nodes):
    with tempfile.TemporaryDirectory() as d:
        start = port_block()
        path = Path(d) / 'nodes.json'
        path.write_text(json.dumps(nodes))
        cmd = [str(Path(binary).resolve()), 'batch', '-nodes', str(path), '-dir', d,
               '-socks', str(start), '-api', str(start+1), '-base', str(start+2),
               '-workers', '16', '-per-node', '16', '-stream', '-retries', '0']
        def writer():
            try:
                for i in range(count):
                    name = ['east','west'][i%2]
                    proc.stdin.write(json.dumps(dict(id=str(i),tag=name,name_prefix=name,url='http://127.0.0.1:99/'+('slow' if i==0 else str(i))))+'\n')
            finally:
                proc.stdin.close()
        seen = bytearray(count)
        t = time.monotonic()
        with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as proc:
            thread = threading.Thread(target=writer,daemon=True)
            thread.start()
            peak = 0
            try:
                for index, line in enumerate(proc.stdout):
                    if index == 0:
                        first = time.monotonic()-t
                    if index % 512 == 0:
                        for row in Path(f'/proc/{proc.pid}/status').read_text().splitlines():
                            if row.startswith('VmHWM:'):
                                peak = max(peak,int(row.split()[1]))
                    r = json.loads(line)
                    i = int(r['id'])
                    assert r['ok'] and not seen[i] and r['node']==r['tag'], r
                    seen[i] = 1
                thread.join(timeout=5)
                assert proc.wait(timeout=5)==0 and all(seen)
                elapsed = time.monotonic()-t
            finally:
                if proc.poll() is None:
                    proc.terminate()
        return dict(count=count,first_ms=round(first*1000,2),peak_kib=peak,req_s=round(count/elapsed,2))


if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('old')
    ap.add_argument('new')
    ap.add_argument('--count',type=int,default=100000)
    args=ap.parse_args()
    with contextlib.ExitStack() as stack:
        nodes=[]
        for name in ('east','west'):
            srv=stack.enter_context(http.server.ThreadingHTTPServer(('127.0.0.1',0), Exit))
            srv.label=name
            srv.request_queue_size=128
            threading.Thread(target=srv.serve_forever,daemon=True).start()
            stack.callback(srv.shutdown)
            nodes.append(dict(name=name,type='http',server='127.0.0.1',port=srv.server_port))
        for stage in ('old','new','new','old','old','new'):
            print(json.dumps(dict(stage=stage,**bench(getattr(args,stage),args.count,nodes))),flush=True)
