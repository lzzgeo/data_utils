"""Opt-in destructive-to-EMPTY-lab-target integration test. Never enabled by default.
Source fixtures must already exist; this test does not provision or clean databases.
"""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import migration_core as m
import reliable_migration as r


@unittest.skipUnless(os.environ.get('MIGRATOR_LAB') == 'I_ACCEPT_LAB_WRITES',
                     'Oracle/MySQL lab not explicitly configured; integration NOT executed')
class LiveIntegration(unittest.TestCase):
    def test_disconnect_resume_and_validate_real_engines(self):
        owner = os.environ['MIGRATOR_LAB_OWNER']
        tables = os.environ['MIGRATOR_LAB_TABLES']
        target_schema = os.environ['MYSQL_DATABASE']
        self.assertTrue(target_schema.lower().startswith('migrator_lab'), 'Use a dedicated migrator_lab* database')
        configured_work = os.environ.get('MIGRATOR_LAB_WORK_DIR')
        with (nullcontext(configured_work) if configured_work else tempfile.TemporaryDirectory()) as tmp:
            common = ['--work-dir', tmp]
            for variable, flag, default in [
                    ('MIGRATOR_LAB_MAX_CONNECTIONS', '--max-connections', '10'),
                    ('MIGRATOR_LAB_TOTAL_BYTES', '--max-total-batch-bytes', '33554432'),
                    ('MIGRATOR_LAB_BATCH_BYTES', '--max-batch-bytes', '8388608'),
                    ('MIGRATOR_LAB_CALL_TIMEOUT', '--db-call-timeout-ms', '60000'),
                    ('MIGRATOR_LAB_LOB_ROWS', '--blob-batch-size', '50')]:
                common += [flag, os.environ.get(variable, default)]
            selection = ['--rawtochar', 'Y'] if os.environ.get('MIGRATOR_LAB_RAW_UUID') == '1' else []
            if os.environ.get('MIGRATOR_LAB_LOB_MODE') == 'stream':
                selection += ['--lob-mode', 'stream', '--lob-chunk-bytes', os.environ.get('MIGRATOR_LAB_LOB_CHUNK', '65536'),
                              '--lob-max-bytes', os.environ.get('MIGRATOR_LAB_LOB_MAX', '268435456')]
            if os.environ.get('MIGRATOR_LAB_ALLOW_CASE_FOLDING') == '1':
                selection.append('--allow-case-folding')
            self.assertEqual(m.main(['assess', '--owner', owner, '--tables', tables, '--profile'] + selection + common), 0)
            self.assertEqual(m.main(['plan'] + common), 0)
            self.assertEqual(m.main(['generate'] + common), 0)
            original = r.copy_table
            injected = [False]
            injection_lock = threading.Lock()
            def interrupt(*args, **kwargs):
                args = list(args)
                normal_event = args[-1]
                def event(kind, table, **fields):
                    normal_event(kind, table, **fields)
                    with injection_lock:
                        fail = kind == 'chunk_committed' and not injected[0]
                        if fail:
                            injected[0] = True
                    if fail:
                        raise ConnectionError('Injected interruption after durable chunk')
                args[-1] = event
                return original(*args, **kwargs)
            parallel = ['--parallel', os.environ.get('MIGRATOR_LAB_PARALLEL', '2')]
            with patch.object(r, 'copy_table', side_effect=interrupt):
                self.assertEqual(m.main(['run', '--offline-confirmed', '--batch-size', '2'] + parallel + common), 1)
            first = json.loads((Path(tmp) / 'run.json').read_text())
            self.assertTrue(injected[0], 'Fixture requires a numeric PK and at least one row')
            self.assertEqual(m.main(['run', '--resume', '--offline-confirmed', '--batch-size', '2'] + parallel + common), 0)
            final = json.loads((Path(tmp) / 'run.json').read_text())
            self.assertEqual(first['snapshot_scn'], final['snapshot_scn'])
            self.assertEqual(m.main(['validate'] + common), 0)
            validation = json.loads((Path(tmp) / 'validation.json').read_text())
            self.assertTrue(validation['pass'])
            # The lab target is intentionally left intact for human verification.


if __name__ == '__main__':
    unittest.main()
