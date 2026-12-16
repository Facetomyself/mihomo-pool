#!/usr/bin/env python3
"""Build/test a pinned embedded kernel without writing to the Go module cache."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

MODULE = 'github.com/metacubex/mihomo'
PIN = 'v1.19.34'
ROOT = Path(__file__).resolve().parents[1]


def apply(path, edits):
    text = path.read_text()
    for old, new in edits:
        if text.count(old) != 1:
            raise SystemExit(f'patch mismatch in {path.name}; review upstream before updating')
        text = text.replace(old, new)
    path.write_text(text)


def patch(kernel):
    # Upstream goroutines log while ApplyConfig changes the level.
    apply(kernel / 'log/log.go', [
        ('"os"', '"os"\n "sync"'),
        ('level  = INFO', 'levelMu sync.RWMutex\n level = INFO'),
        ('return level', 'levelMu.RLock(); defer levelMu.RUnlock();return level'),
        ('level = newLevel', 'levelMu.Lock();defer levelMu.Unlock();level = newLevel'),
        ('data.LogLevel < level', 'data.LogLevel < Level()'),
    ])
    # A listener may already be accepting while ApplyConfig replaces the slice.
    apply(kernel / 'adapter/inbound/auth.go', [
        ('"net"', '"net"\n "sync"'),
        ('var skipAuthPrefixes', 'var prefixesMu sync.RWMutex\nvar skipAuthPrefixes'),
        ('skipAuthPrefixes = prefixes', 'prefixesMu.Lock(); defer prefixesMu.Unlock();skipAuthPrefixes = prefixes'),
        ('return skipAuthPrefixes', 'prefixesMu.RLock();defer prefixesMu.RUnlock();return skipAuthPrefixes'),
        ('prefixesContains(skipAuthPrefixes, addr)', 'prefixesContains(SkipAuthPrefixes(), addr)'),
    ])
    for name in ('AllowedIPs', 'DisAllowedIPs'):
        field = 'lan' + name
        apply(kernel / 'adapter/inbound/ipfilter.go', [
            (field + ' = prefixes', 'prefixesMu.Lock();defer prefixesMu.Unlock();' + field + ' = prefixes'),
            ('return ' + field, 'prefixesMu.RLock();defer prefixesMu.RUnlock();return ' + field),
            ('prefixesContains(' + field + ', addr)', 'prefixesContains(' + name + '(), addr)'),
        ])
    # Serialize controller lifecycle, not HTTP requests. This pool only uses
    # the TCP controller. Keep upstream authentication and handler setup intact.
    apply(kernel / 'hub/route/server.go', [
        ('go start(cfg)', 'start(cfg)'),
        ('if err = server.Serve(l); err != nil {\n\t\t\tlog.Errorln("External controller serve error: %s", err)\n\t\t}',
         'go func() { if err := server.Serve(l); err != nil && err != http.ErrServerClosed { log.Errorln("External controller serve error: %s", err) } }()'),
    ])


def main(args):
    if not args or args[0] not in {'test', 'vet', 'build'}:
        raise SystemExit('usage: python3 scripts/embedded.py {test|vet|build} [go flags] [packages]')
    os.chdir(ROOT)
    os.environ['GOWORK'] = 'off'
    info = json.loads(subprocess.check_output(['go', 'list', '-mod=readonly', '-m', '-json', MODULE]))
    if info['Version'] != PIN or 'Replace' in info:
        raise SystemExit('unexpected kernel module')
    subprocess.run(['go', 'mod', 'download', MODULE], check=True)
    subprocess.run(['go', 'mod', 'verify'], check=True, stdout=sys.stderr)
    with tempfile.TemporaryDirectory(prefix='mp-build-') as td:
        work = Path(td)
        source = Path(subprocess.check_output(['go', 'list', '-m', '-f', '{{.Dir}}', MODULE], text=True).strip())
        kernel = work / 'kernel'
        shutil.copytree(source, kernel, copy_function=shutil.copyfile)
        patch(kernel)
        # Keep local build paths out of the binary's module replacement metadata.
        project = work / 'project'
        project.mkdir()
        for f in ROOT.glob('*.go'):
            shutil.copyfile(f, project / f.name)
        for folder in ('cmd','internal'):
            shutil.copytree(ROOT / folder, project / folder)
        mod = project / 'go.mod'
        shutil.copyfile('go.mod', mod)
        shutil.copyfile('go.sum', project / 'go.sum')
        os.chdir(project)
        subprocess.run(['go', 'mod', 'edit', f'-modfile={mod}', f'-replace={MODULE}=../kernel'], check=True)
        cmd = ['go', args[0], '-mod=readonly', f'-modfile={mod}', '-tags=embedded,mp_sync', '-trimpath']
        if '-o' in args:
            i = args.index('-o') + 1
            args[i] = str((ROOT / args[i]).resolve())
        elif args[0] == 'build':
            cmd.extend(['-o', str(ROOT / 'mihomo-pool')])
        raise SystemExit(subprocess.call(cmd + args[1:]))


if __name__ == '__main__':
    main(sys.argv[1:])
