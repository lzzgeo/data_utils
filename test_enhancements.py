"""Inventory, protected row diagnostics and offline conversion regression scenarios."""
from decimal import Decimal
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch, MagicMock

import migration_core as core
import object_inventory as inventory
from validation_diagnostics import compare_rows, diagnose_table
from test_migration import fixture


class InventoryTests(unittest.TestCase):
    def query(self, connection, sql, binds):
        self.assertIn('ROWNUM <= :cap', sql)
        self.assertEqual(binds['owner'], 'APP')
        if 'all_objects' in sql:
            return [dict(owner='APP', object_name=name, object_type=kind, status=status) for name, kind, status in
                    [('ITEMS', 'TABLE', 'VALID'), ('OTHER', 'TABLE', 'VALID'), ('V', 'VIEW', 'VALID'),
                     ('P', 'PACKAGE', 'INVALID'), ('J', 'JOB', 'VALID'), ('REMOTE', 'DATABASE LINK', 'VALID')]]
        if 'all_dependencies' in sql:
            return [dict(owner='APP', name='V', type='VIEW', referenced_owner='APP', referenced_name='ITEMS', referenced_type='TABLE')]
        if 'all_scheduler_jobs' in sql:
            return [dict(owner='APP', object_name='J')]
        return [dict(owner='APP', object_name='ITEMS', privilege='SELECT')]*2

    def test_classification_dependencies_and_dedup(self):
        with patch.object(inventory, 'query', side_effect=self.query), patch.object(core, 'plan', return_value={'ready': True}):
            data = inventory.collect_inventory(None, ['APP'], fixture())
        objects = {(x['name'], x['object_type']): x for x in data['objects']}
        self.assertEqual(objects['ITEMS', 'TABLE']['status'], 'supported')
        self.assertEqual(objects['OTHER', 'TABLE']['status'], 'out_of_scope')
        self.assertEqual(objects['P', 'PACKAGE']['status'], 'blocked')
        self.assertEqual(len([x for x in data['objects'] if x['name']=='J']), 1)
        self.assertEqual(len(data['dependencies']), 1)
        self.assertTrue(data['collection_complete'])
        self.assertFalse(data['instance_inventory_complete'])

    def test_permissions_and_truncation_are_not_empty_success(self):
        def q(c, sql, binds):
            if 'all_dependencies' in sql:
                raise PermissionError('secret connection details')
            return [dict(owner='APP', object_name=str(n), object_type='VIEW', status='VALID') for n in range(3)] if 'all_objects' in sql else []
        with patch.object(inventory, 'query', side_effect=q):
            data = inventory.collect_inventory(None, ['APP'], limit=2)
        self.assertFalse(data['collection_complete'])
        self.assertEqual([x['state'] for x in data['coverage']][:2], ['truncated','unavailable'])
        self.assertNotIn('secret connection', json.dumps(data))

    def test_html_csv_and_ids(self):
        data = dict(objects=[dict(owner='APP', name='=X<script>', object_type='VIEW', status='review_required', action_code='X', action='Review')],
                    scope='visible', collection_complete=False)
        with tempfile.TemporaryDirectory() as tmp:
            inventory.write_inventory(tmp, data)
            self.assertIn('&lt;script&gt;', (Path(tmp)/'inventory.html').read_text(encoding='utf-8'))
            self.assertIn("'=X", (Path(tmp)/'inventory.csv').read_text(encoding='utf-8-sig'))

    def test_bad_owner_never_queried(self):
        with patch.object(inventory, 'query') as q, self.assertRaises(core.MigrationError):
            inventory.collect_inventory(None, ['APP;DROP'])
        q.assert_not_called()


class DiagnosticTests(unittest.TestCase):
    def test_composite_text_keys_unordered_and_exact_decimal(self):
        src = [('a',1,Decimal('12345678901234567890.10')), ('B',2,None)]
        dst = [('B',Decimal(2),None), ('a',Decimal(1),Decimal('12345678901234567890.100'))]
        data = compare_rows(iter(src),iter(dst),['K','N','V'],['K','N'])
        self.assertTrue(data['matches'])
        self.assertTrue(data['complete'])

    def test_missing_extra_and_changed_column_protected(self):
        data = compare_rows([(1,'SEGREDO A'),(2,'only source')], [(1,'SEGREDO B'),(3,'only target')], ['ID','VALUE'], ['ID'])
        self.assertEqual(data['counts'],dict(missing_source=1,missing_target=1,column_difference=1))
        self.assertIn(['VALUE'], [x['columns'] for x in data['samples']])
        self.assertNotIn('SEGREDO', json.dumps(data))
        self.assertFalse(any('key' in x for x in data['samples']))

    def test_reveal_keys_opt_in_not_values(self):
        data = compare_rows([('key-value','secret')], [], ['ID','VALUE'], ['ID'], show_keys=True)
        self.assertIn('key-value',json.dumps(data))
        self.assertNotIn('secret',json.dumps(data))

    def test_row_limit_is_incomplete_and_cleans_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            data = compare_rows([(1,),(2,)],[],['ID'],['ID'],max_rows=1,temp_dir=tmp)
            self.assertFalse(data['complete'])
            self.assertNotIn('matches',data)
            self.assertEqual(list(Path(tmp).iterdir()),[])

    def test_no_key_and_duplicate_key(self):
        self.assertEqual(compare_rows([],[],['ID'],[])['status'],'unsupported')
        with self.assertRaises(core.MigrationError):
            compare_rows([(Decimal('1.0'),),(1,)],[],['ID'],['ID'])

    def test_disk_budget_and_sample_limit(self):
        rows = [(i,'data') for i in range(1000)]
        data = compare_rows(rows,[],['ID','VALUE'],['ID'],max_disk_bytes=65536)
        self.assertFalse(data['complete'])
        self.assertEqual(data['reason'],'max_disk_bytes')
        data = compare_rows([(i,) for i in range(8)],[],['ID'],['ID'],max_samples=2)
        self.assertEqual(data['counts']['missing_target'],8)
        self.assertEqual(len(data['samples']),2)
        self.assertTrue(data['samples_truncated'])

    def test_ephemeral_key_hash_and_null_pk(self):
        a = compare_rows([(1,)],[],['ID'],['ID'])
        b = compare_rows([(1,)],[],['ID'],['ID'])
        self.assertNotEqual(a['samples'][0]['key_fingerprint'],b['samples'][0]['key_fingerprint'])
        with self.assertRaises(core.MigrationError):
            compare_rows([(None,)],[],['ID'],['ID'])

    def test_live_query_uses_original_scn_filters_and_bounds(self):
        source,target = MagicMock(),MagicMock()
        reader,writer=source.cursor.return_value,target.cursor.return_value
        reader.fetchone.side_effect=[(Decimal(1),),None]
        writer.fetchone.side_effect=[(Decimal(1),),None]
        table=fixture()['source']['tables'][0]
        table['primary_key']=['ID']
        with tempfile.TemporaryDirectory() as tmp:
            args=SimpleNamespace(max_batch_bytes=4096,work_dir=Path(tmp),diagnostic_max_rows=5)
            report=diagnose_table(source,target,table,'APP','app',12345,args)
        self.assertTrue(report['matches'])
        sql,binds=reader.execute.call_args.args
        self.assertIn('AS OF SCN :snapshot',sql)
        self.assertEqual(binds['snapshot'],12345)
        self.assertEqual(binds['diagnostic_cap'],6)
        self.assertIn('LIMIT %s',writer.execute.call_args.args[0])

    def test_validation_keeps_failure_and_writes_html_on_diagnostic_error(self):
        import reliable_migration as engine
        assessment=fixture()
        plan={'tables':['ITEMS']}
        report=dict(format=2,status='succeeded',plan_hash=core.fingerprint(plan),identity={'id':1},snapshot_scn=123,
                    journal='J',run_id='abc')
        binding={k:report[k] for k in ('run_id','plan_hash','identity','snapshot_scn')}
        journal=MagicMock()
        journal.get.side_effect=[binding,dict(ddl_hash='ddl',digest={'count':1})]
        with tempfile.TemporaryDirectory() as tmp:
            args=SimpleNamespace(work_dir=Path(tmp),max_batch_bytes=4096,diagnose_differences=True)
            core.write_json(Path(tmp)/'run.json',report)
            with patch.object(engine,'environment_identity',return_value={'id':1}), patch.object(engine,'Journal',return_value=journal), \
                 patch.object(engine,'ddl_hash',return_value='ddl'),patch.object(engine,'target_digest',return_value={'count':2}), \
                 patch.object(engine,'destination_lock'),patch('validation_diagnostics.diagnose_table',side_effect=RuntimeError('secret value')):
                with self.assertRaises(core.MigrationError):
                    engine.validate(args,assessment,plan,MagicMock(),MagicMock())
            output=core.read_json(Path(tmp)/'validation.json')
            self.assertFalse(output['pass'])
            self.assertEqual(output['checks'][0]['diagnostic']['status'],'error')
            self.assertNotIn('secret value',json.dumps(output))
            self.assertTrue((Path(tmp)/'validation.html').exists())


class ConversionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            import sqlglot
        except ImportError:
            raise unittest.SkipTest('Optional SQL converter not installed')

    def test_select_view_and_block_procedural_dml_unknown(self):
        from sql_conversion import preview_sql
        for text in ['SELECT ID FROM APP.ITEMS', 'CREATE VIEW V AS SELECT ID FROM APP.ITEMS']:
            result=preview_sql(text)
            self.assertEqual(result['status'],'review_required')
            self.assertFalse(result['automatically_applied'])
        for text in ['DELETE FROM ITEMS', 'BEGIN NULL; END;', 'SELECT custom_function(ID) FROM ITEMS', 'SELECT * INTO X FROM ITEMS', '']:
            self.assertEqual(preview_sql(text)['status'],'blocked',text)

    def test_partial_file_is_not_emitted_and_no_overwrite(self):
        from sql_conversion import main
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)
            inp=folder/'input.sql'
            inp.write_text('SELECT ID FROM ITEMS; DELETE FROM ITEMS;',encoding='utf-8')
            self.assertEqual(main(['--input',str(inp),'--output-dir',str(folder/'out')]),2)
            self.assertFalse((folder/'out/mysql_preview.sql').exists())
            self.assertTrue((folder/'out/oracle_original.sql').exists())
            self.assertEqual(main(['--input',str(inp),'--output-dir',str(folder/'out')]),2)


if __name__=='__main__':
    unittest.main()
