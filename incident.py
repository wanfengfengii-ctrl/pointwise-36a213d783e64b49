import argparse
import hashlib
import json
import os
import select
import signal
import struct
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from wavevault import Vault, encode_samples, review
from wavevault.space import logical_bytes
from wavevault.table import encode as encode_table


MIB = 1024 * 1024
CASES = ('short', 'durable', 'released')
MARKER = 'CONFIRMED_SUPPLEMENT_MISSING'
SAMPLES = {
    'seed': {'right': (6, 6), 'left': (0, 3)},
    'A': {'right': (-9, 5), 'left': (-20, 9)},
    'B': {'right': (-4, 300), 'left': (-32768, 32767)},
}


def samples(label, size):
    return {key: encode_samples(pair) * (size // 4) for key, pair in SAMPLES[label].items()}


def describe(rows):
    result = review(rows)
    for detail, (_, raw) in zip(result, rows):
        detail.update(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    return result


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def read_range(vault):
    with vault.snapshot('left', 's') as view:
        return view.rows()


def seed_directory(root, size):
    initial = {
        'run-1.bin': encode_table(sorted(samples('seed', size).items())),
        'journal-1.bin': struct.pack('<4sQ', b'WVJ2', 1),
        'CURRENT': b'{"segmented":true,"table":"run-1.bin","through":1}',
    }
    for name, content in initial.items():
        with (root / name).open('wb') as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
    fd = os.open(root, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def worker(root, cut, size):
    reached = threading.Event()
    release = threading.Event()
    failures = []
    pause_at = 'publish-partial' if cut == 'short' else 'publish-durable'
    earlier = samples('A', size)
    supplement = samples('B', size)

    def hook(event, tag):
        if event == pause_at:
            reached.set()
            release.wait()

    with Vault(root, hook=hook) as vault:
        require(read_range(vault) == sorted(samples('seed', size).items()), 'starting checkpoint differs')
        a_receipt = vault.write(earlier, 'A')

        def compact():
            try:
                vault.compact()
            except Exception as exc:
                failures.append(exc)

        with vault.snapshot('left', 's') as old:
            compaction = threading.Thread(target=compact, daemon=True)
            compaction.start()
            require(reached.wait(20), f'publication gate {pause_at} not reached: {failures!r}')
            require(compaction.is_alive(), 'compaction returned before the gate')
            receipt = vault.write(supplement, 'B')
            require(type(receipt) is int and receipt > a_receipt, 'B has no later receipt')
            fresh = read_range(vault)
            require(fresh == sorted(supplement.items()), 'new reading differs from B')
            prior = old.rows()
            require(prior == sorted(earlier.items()), 'old reading differs from A')
            if cut == 'released':
                release.set()
                compaction.join(20)
                require(not compaction.is_alive() and not failures,
                        f'compaction did not return successfully: {failures!r}')
                require(read_range(vault) == fresh and old.rows() == prior,
                        'published compaction changed an online reading')
        print(json.dumps({'physical_event': pause_at, 'a_receipt': a_receipt,
                          'b_receipt': receipt, 'new': describe(fresh), 'old': describe(prior),
                          'peak_bytes': vault.disk_peak, 'released': cut == 'released'}), flush=True)
        threading.Event().wait()


def cut_worker(root, cut, payload_mib):
    argv = [sys.executable, '-B', __file__, '--worker', str(root), '--cut', cut,
            '--payload-mib', str(payload_mib)]
    with subprocess.Popen(argv, stdout=subprocess.PIPE) as child:
        try:
            readable, _, _ = select.select([child.stdout], [], [], 60)
            line = child.stdout.readline() if readable else b''
            require(bool(line) and child.poll() is None,
                    'worker failed to report a verified pause and a receipt')
            observed = json.loads(line)
            child.kill()
            observed['returncode'] = child.wait(timeout=10)
            require(observed['returncode'] == -signal.SIGKILL, 'worker was not stopped by SIGKILL')
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)
    return observed


def run_case(cut, payload_mib):
    size = payload_mib * MIB // 2 if payload_mib else 8
    expected = sorted(samples('B', size).items())
    expected_counts = [size // 2, size // 2]
    with tempfile.TemporaryDirectory(prefix='wavevault-turn-') as directory:
        root = Path(directory)
        seed_directory(root, size)
        observed = cut_worker(root, cut, payload_mib)
        observed['cut'] = cut
        observed['expected'] = describe(expected)
        with Vault(root) as vault:
            actual = read_range(vault)
            observed['reopened'] = describe(actual)
            observed['peak_bytes'] = max(observed['peak_bytes'], vault.disk_peak)
        if actual != expected:
            print(json.dumps(observed, sort_keys=True))
            print(MARKER)
            return False
        with Vault(root) as vault:
            require(read_range(vault) == expected, 'repeated open lost already recovered B')
            require([row['count'] for row in review(actual)] == expected_counts,
                    'signed sample counts differ')
            require([row['peak_to_peak'] for row in review(actual)] == [65535, 304],
                    'signed peak-to-peak values differ')
            vault.write({'z': b''}, 'continue')
            vault.compact()
            observed['peak_bytes'] = max(observed['peak_bytes'], vault.disk_peak)
        observed['quiet_bytes'] = logical_bytes(root)
        with Vault(root) as vault, vault.snapshot() as reading:
            rows = reading.rows()
            require(rows == expected + [('z', b'')], 'continued acquisition did not survive compaction')
            require(review(rows)[-1] == {'key': 'z', 'count': 0, 'peak_to_peak': None},
                    'empty sample review differs')
        print(json.dumps(observed, sort_keys=True))
        if payload_mib == 8:
            require(observed['peak_bytes'] <= 33 * MIB, 'turn exceeded its peak space budget')
            require(observed['quiet_bytes'] <= 10 * MIB, 'quiet compaction did not reclaim space')
    return True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--cut', choices=(*CASES, 'all'), default='all')
    parser.add_argument('--payload-mib', type=int, choices=(0, 8), default=8)
    parser.add_argument('--worker', type=Path, help=argparse.SUPPRESS)
    arguments = parser.parse_args()
    if arguments.worker is not None:
        if arguments.cut == 'all':
            parser.error('a worker requires one cut')
        size = arguments.payload_mib * MIB // 2 if arguments.payload_mib else 8
        worker(arguments.worker, arguments.cut, size)
        return 0
    cases = CASES if arguments.cut == 'all' else (arguments.cut,)
    try:
        results = [run_case(cut, arguments.payload_mib) for cut in cases]
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        print(f'核验未完成或其他断言失败 {exc}', file=sys.stderr)
        return 2
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(main())
