import json
import os
from pathlib import Path
import runpy
import selectors
import signal
import subprocess
import sys
import tempfile
import types
import unittest
from datetime import datetime


MAIN_SCRIPT = Path(__file__).resolve().parents[2] / 'main.py'


def run_child():
    sys.path.insert(0, str(MAIN_SCRIPT.parent))
    from sweri_utils.sweri_logging import ProcessingStatusLogger

    stage = sys.argv[2]
    reporting_error = sys.argv[3] if len(sys.argv) > 3 else ''

    def emit(event, *values):
        print(json.dumps([event, *values]), flush=True)

    def wait_for_signal():
        emit('ready')
        while True:
            signal.pause()

    class StatusLogger(ProcessingStatusLogger):
        def __init__(self, process, steps):
            self.steps = steps
            self.status = 'Starting'
            self.stop = None
            emit('start', process)

        def log_status(self):
            emit('status', self.status, self.steps)
            if self.status == 'Failed' and reporting_error == 'fail':
                raise RuntimeError('status reporting failed')

        def update_step(self, step, status):
            super().update_step(step, status)
            if stage == 'between' and step == 'daily_progressions' and status == 'Completed':
                wait_for_signal()

    def processing_step(name):
        def run(*args, **kwargs):
            if name == stage:
                wait_for_signal()
            if name == 'daily_progressions' and stage == 'daily_error':
                raise RuntimeError('daily processing failed')
            if name == 'treatment_index' and stage == 'treatment_error':
                raise RuntimeError('treatment processing failed')
        return run

    modules = {
        'dotenv': {'load_dotenv': lambda *args: None},
        'intersections.sweri_intersections': {'run_intersections': processing_step('intersections')},
        'sweri_utils.sql': {'connect_to_pg_db': lambda *args: None},
        'sweri_utils.sweri_logging': {'ProcessingStatusLogger': StatusLogger},
        'treatment_index.sweri_treatment_index': {'run_treatment_index': processing_step('treatment_index')},
        'daily_progression': {'run_daily_progressions': processing_step('daily_progressions')},
    }
    for name, members in modules.items():
        module = types.ModuleType(name)
        module.__dict__.update(members)
        sys.modules[name] = module
    os.environ['DAILY_PROG_RUN_SYNC_HOSTED_UPLOAD'] = 'false'
    os.environ['TI_RUN_DAY'] = ('NEVER' if stage == 'skipped'
                                else datetime.now().strftime('%a').upper())
    runpy.run_path(str(MAIN_SCRIPT), run_name='__main__')


class ShutdownTests(unittest.TestCase):
    def read_line(self, process):
        data = bytearray()
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while not data.endswith(b'\n'):
                self.assertTrue(selector.select(timeout=10), 'Child did not become ready')
                char = os.read(process.stdout.fileno(), 1)
                if not char:
                    break
                data.extend(char)
        return data.decode()

    def start_child(self, stage, reporting_error=''):
        return subprocess.Popen(
            [sys.executable, __file__, '--child', stage, reporting_error],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

    def shutdown(self, stage, signum, reporting_error=''):
        process = self.start_child(stage, reporting_error)
        events = []
        try:
            while True:
                line = self.read_line(process)
                if not line:
                    self.fail(f'Child exited before becoming ready: {process.stderr.read()}')
                event = json.loads(line)
                events.append(event)
                if event == ['ready']:
                    break
            process.send_signal(signum)
            stdout, stderr = process.communicate(timeout=10)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
        events.extend(json.loads(line) for line in stdout.splitlines())
        self.assertEqual(process.returncode, 128 + signum, stderr)
        self.assertIn(signal.Signals(signum).name, stderr)
        self.assertEqual(events[-1][0:2], ['status', 'Failed'])
        self.assertFalse(any(event[0:2] == ['status', 'Completed'] for event in events))
        return events, stderr

    def test_sigterm_marks_each_running_step_failed(self):
        for stage in ('daily_progressions', 'treatment_index', 'intersections'):
            with self.subTest(stage=stage):
                events, _ = self.shutdown(stage, signal.SIGTERM)
                self.assertEqual(events[-1][2][stage], 'Failed (SIGTERM shutdown)')

    def test_sigint_marks_running_step_failed(self):
        events, _ = self.shutdown('daily_progressions', signal.SIGINT)
        self.assertEqual(events[-1][2]['daily_progressions'], 'Failed (SIGINT shutdown)')

    def test_shutdown_between_steps_does_not_change_completed_steps(self):
        events, _ = self.shutdown('between', signal.SIGTERM)
        self.assertEqual(events[-1][2], {
            'daily_progressions': 'Completed',
            'treatment_index': 'Not Started',
            'supporting_services': 'Not Started',
            'intersections': 'Not Started',
        })

    def test_status_reporting_errors_do_not_hide_shutdown(self):
        _, stderr = self.shutdown('daily_progressions', signal.SIGTERM, 'fail')
        self.assertIn('Failed to report', stderr)

    def test_normal_completion_and_daily_error_behavior(self):
        for stage in ('normal', 'daily_error', 'skipped', 'treatment_error'):
            with self.subTest(stage=stage):
                process = self.start_child(stage)
                stdout, stderr = process.communicate(timeout=10)
                events = [json.loads(line) for line in stdout.splitlines()]
                if stage in ('daily_error', 'treatment_error'):
                    self.assertEqual(process.returncode, 1, stderr)
                    self.assertEqual(events[-1][0:2], ['status', 'Failed'])
                    if stage == 'daily_error':
                        self.assertEqual(events[-1][2]['daily_progressions'], 'Failed')
                        self.assertEqual(events[-1][2]['intersections'], 'Completed')
                    else:
                        self.assertEqual(events[-1][2]['treatment_index'], 'Failed')
                        self.assertEqual(events[-1][2]['intersections'], 'Not Started')
                    continue
                self.assertEqual(process.returncode, 0, stderr)
                self.assertEqual(events[-1][0:2], ['status', 'Completed'])
                if stage == 'skipped':
                    self.assertEqual(events[-1][2]['treatment_index'], 'Skipped')
                self.assertEqual(events[-1][2]['intersections'], 'Completed')

    def test_shell_launcher_execs_python_from_scripts_directory(self):
        script = MAIN_SCRIPT.parent / 'shell_scripts' / 'treatment_index_auto.sh'
        with tempfile.TemporaryDirectory() as temp_dir:
            home = Path(temp_dir)
            conda = home / 'miniconda3' / 'etc' / 'profile.d' / 'conda.sh'
            conda.parent.mkdir(parents=True)
            conda.write_text('conda() { :; }\n')
            bin_dir = home / 'bin'
            bin_dir.mkdir()
            python = bin_dir / 'python'
            python.write_text(
                '#!/bin/sh\n'
                'exec "$REAL_PYTHON" -u -c '
                '\'import json, os, signal, sys; '
                'print(json.dumps([os.getcwd(), sys.argv[1:]]), flush=True); '
                'signal.pause()\' "$@"\n'
            )
            python.chmod(0o755)
            env = dict(os.environ, HOME=str(home), REAL_PYTHON=sys.executable,
                       PATH=f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
            process = subprocess.Popen(
                ['bash', str(script)], stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, env=env,
            )
            try:
                line = self.read_line(process)
                self.assertTrue(line, process.stderr.read() if process.poll() is not None else '')
                self.assertEqual(json.loads(line), [str(MAIN_SCRIPT.parent), ['main.py']])
                process.send_signal(signal.SIGTERM)
                _, stderr = process.communicate(timeout=10)
                self.assertEqual(process.returncode, -signal.SIGTERM, stderr)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--child':
        run_child()
    else:
        unittest.main()
