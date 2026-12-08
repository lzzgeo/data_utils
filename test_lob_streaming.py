"""UCS-2 locators, real connector packet generation and SQLite transaction failures.
No Oracle/MySQL endpoint is contacted; SQLite is not a wire/server emulator.
"""
from contextlib import ExitStack
from decimal import Decimal
import hashlib
import io
import json
import re
import sqlite3
import tracemalloc
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch, MagicMock

import migration_core as core
import reliable_migration as engine
from lob_streaming import OracleLobStream, RowBudget, LobFingerprint, target_digest, target_rows
from migration_options import apply_options
from mysql_connector_adapter import Connection
from test_migration import fixture
from test_reliability import Source


class Locator:
    def __init__(self, value):
        self.text = isinstance(value,str)
        self.data = value.encode('utf-16-le') if self.text else value
        self.requests=[]
        self.fail_call=None

    def size(self):
        return len(self.data)//2 if self.text else len(self.data)

    def read(self, offset=1, amount=None):
        if amount is None:
            raise AssertionError('Unbounded LOB read forbidden')
        self.requests.append((offset,amount))
        if self.fail_call==len(self.requests):
            self.fail_call=None
            raise ConnectionError('synthetic source disconnect')
        size=2 if self.text else 1
        value=self.data[(offset-1)*size:(offset-1+amount)*size]
        return value.decode('utf-16-le') if self.text else value


class RawCursor:
    def __init__(self, target, prepared=False):
        self.target,self.prepared=target,prepared
        self.cur=target.db.cursor()
        self.special=None

    @property
    def description(self):
        return self.cur.description

    def execute(self, sql, params=()):
        self.special=None
        if sql=='SELECT @@max_allowed_packet':
            self.special=[(self.target.packet,)];return
        if sql.startswith('SHOW CREATE TABLE'):
            name=re.findall(r'`([^`]+)`',sql)[-1]
            value=self.target.db.execute('SELECT sql FROM sqlite_master WHERE name=?',(name,)).fetchone()
            self.special=[(name,value[0])];return
        if 'information_schema.TABLES' in sql:
            self.special=[self.target.db.execute('SELECT COUNT(*) FROM sqlite_master WHERE name=?',(params[1],)).fetchone()];return
        if sql.startswith('SELECT GET_LOCK') or sql.startswith('SELECT RELEASE_LOCK'):
            self.special=[(1,)];return
        if self.prepared:
            converted=[]
            for value in params:
                if isinstance(value,io.IOBase):
                    self.target.prepared_streams+=1
                    buf=bytearray()
                    while True:
                        part=value.read(131072)
                        if not part:break
                        self.target.max_sent=max(self.target.max_sent,len(part))
                        buf.extend(part)
                    converted.append(bytes(buf))
                else:converted.append(value)
            params=converted
            # SQL explicitly converts CLOB/NCLOB UTF-8 bytes to text; simulate that conversion.
            slots=sql.split('VALUES (',1)[1].rsplit(')',1)[0].split(',')
            params=[v.decode('utf-8') if slot.startswith('CONVERT(') and isinstance(v,bytes) else v for slot,v in zip(slots,params)]
            if self.target.corrupt_write:
                params[-1]=b'corrupted'
        sql=sql.replace('`app`.','').replace('%s','?').replace(' AS BINARY',' AS BLOB')
        sql=re.sub(r'CONVERT\(\? USING utf8mb4\)','?',sql)
        sql=re.sub(r'ON DUPLICATE KEY UPDATE payload=VALUES\(payload\)','ON CONFLICT(entry_name) DO UPDATE SET payload=excluded.payload',sql)
        sql=re.sub(r' ENGINE=InnoDB.*$','',sql,flags=re.S)
        params=tuple(int(v) if isinstance(v,Decimal) and v==v.to_integral_value() else v for v in params)
        return self.cur.execute(sql,params)

    def fetchone(self):
        return self.special.pop(0) if self.special else self.cur.fetchone()

    def fetchall(self):
        if self.special is not None:
            value,self.special=self.special,[]
            return value
        return self.cur.fetchall()

    def close(self):
        self.cur.close()


class RawTarget:
    def __init__(self):
        self.db=sqlite3.connect(':memory:')
        self.db.create_function('OCTET_LENGTH',1,lambda v: None if v is None else len(v.encode('utf-8') if isinstance(v,str) else v))
        self.packet=16*1024*1024
        self.fail_before=self.fail_after=False
        self.prepared_streams=self.max_sent=0
        self.corrupt_write=False

    def cursor(self, buffered=False, prepared=False):
        return RawCursor(self,prepared)

    def commit(self):
        if self.fail_before:
            self.fail_before=False;raise ConnectionError('synthetic precommit failure')
        self.db.commit()
        if self.fail_after:
            self.fail_after=False;raise ConnectionError('synthetic lost commit reply')

    def rollback(self):self.db.rollback()
    def close(self):self.db.close()


class StreamTests(unittest.TestCase):
    def test_plan_blocks_known_profile_above_effective_limit(self):
        data=fixture();table=data['source']['tables'][0]
        table['primary_key']=['ID']
        table['columns'].append(dict(column_name='B',data_type='BLOB',nullable='Y',virtual_column='NO',identity_column='NO'))
        apply_options(data,dict(lob_mode='stream'))
        self.assertTrue(core.plan(data)['ready'])
        data['capacity']={'tables':[dict(table=table['table_name'],profile={'lob_max_lengths':{'B':2**30}})]}
        result=core.plan(data)
        self.assertFalse(result['ready'])
        self.assertTrue(any('LOB' in text for text in result['blockers']))

    def test_profile_distinguishes_bytes_and_character_units(self):
        from assessment_support import capacity_report
        table=fixture()['source']['tables'][0]
        table['columns'] += [dict(column_name='C',data_type='CLOB'),dict(column_name='B',data_type='BLOB')]
        stats=dict(non_null=2,total_units=200,max_length=100,empty_lobs=0,up_to_64k=2,up_to_1m=0,above_1m=0)
        with patch('assessment_support.query',side_effect=[[dict(row_count=3)],[stats],[stats]]):
            data=capacity_report(None,[table],'APP',profile=True)
        profile=data['tables'][0]['profile']
        self.assertEqual(profile['lob_distribution']['B']['unit'],'bytes')
        self.assertIn('not UTF-8 bytes',profile['lob_distribution']['C']['unit'])

    def test_connector_requires_tls_on_same_connection(self):
        import os
        import oracledb
        source=MagicMock();raw=MagicMock()
        raw.cursor.return_value.fetchone.return_value=('Ssl_cipher','')
        env=dict(ORA_USER='lab',ORA_PASSWORD='synthetic',ORA_DSN='unused',MYSQL_HOST='unused',MYSQL_USER='lab',
                 MYSQL_PASSWORD='synthetic',MYSQL_DATABASE='lab',MYSQL_SSL_CA='unused')
        with patch.dict(os.environ,env),patch.object(oracledb,'connect',return_value=source), \
             patch('mysql.connector.connect',return_value=raw) as create:
            with self.assertRaises(core.MigrationError):
                with core.connections(backend='connector'):self.fail('plaintext accepted')
        self.assertTrue(create.call_args.kwargs['use_pure'])
        self.assertTrue(create.call_args.kwargs['ssl_verify_cert'])
        self.assertTrue(create.call_args.kwargs['ssl_verify_identity'])
        self.assertFalse(create.call_args.kwargs['allow_local_infile'])
        raw.close.assert_called_once()

    def test_cli_persists_lob_policy_only_during_assess(self):
        import migration_tool
        with patch.object(migration_tool,'load_config',return_value={'migration':{'oracle_schema':'APP'},'options':{'lob_mode':'stream','lob_chunk_bytes':4096}}), \
             patch.object(migration_tool,'migrate',return_value=0) as migrate:
            self.assertEqual(migration_tool.main(['-c','unused','--phase','assess']),0)
            call=migrate.call_args.args[0]
            self.assertEqual(call[call.index('--lob-mode')+1],'stream')
            self.assertEqual(call[call.index('--lob-chunk-bytes')+1],'4096')
            self.assertEqual(migration_tool.main(['-c','unused','--phase','validate']),0)
            self.assertNotIn('--lob-mode',migrate.call_args.args[0])

    def test_blob_uses_bounded_reads_and_fingerprint(self):
        data=bytes(range(256))*8192
        lob=Locator(data);stream=OracleLobStream(lob,'BLOB',4096,RowBudget(len(data)))
        result=bytearray()
        while part:=stream.read(131072):result.extend(part)
        self.assertEqual(result,data)
        self.assertEqual(stream.fingerprint(),LobFingerprint('bytes',len(data),hashlib.sha256(data).hexdigest()))
        self.assertLessEqual(max(n for _,n in lob.requests),4096)

    def test_clob_nclob_unicode_offsets_and_split_surrogates(self):
        data='a😀ação漢字\n\x00e\u0301🦉fim'*101
        for kind in ['CLOB','NCLOB']:
            lob=Locator(data)
            stream=OracleLobStream(lob,kind,16,RowBudget(100000))
            chunks=[]
            while part:=stream.read(3):chunks.append(part)
            self.assertEqual(b''.join(chunks).decode('utf-8'),data)
            self.assertEqual(stream.fingerprint().sha256,hashlib.sha256(data.encode()).hexdigest())
            self.assertEqual(stream.offset,lob.size()+1)

    def test_null_empty_and_incomplete_are_distinct(self):
        empty=OracleLobStream(Locator(b''),'BLOB',4096,RowBudget(4096))
        self.assertNotEqual(core.value_token(None),core.value_token(empty))
        stream=OracleLobStream(Locator(b'x'*8192),'BLOB',4096,RowBudget(8192))
        stream.read(1)
        with self.assertRaises(core.MigrationError):stream.fingerprint()

    def test_aggregate_budget_cancellation_and_premature_end(self):
        budget=RowBudget(8192)
        first=OracleLobStream(Locator(b'a'*5000),'BLOB',4096,budget)
        second=OracleLobStream(Locator(b'b'*5000),'BLOB',4096,budget)
        while first.read():pass
        with self.assertRaises(core.MigrationError):
            while second.read():pass
        cancelled=OracleLobStream(Locator(b'x'),'BLOB',4096,RowBudget(4096),lambda:True)
        with self.assertRaises(core.MigrationError):cancelled.read()
        lob=Locator(b'abc');lob.size=lambda:6
        stream=OracleLobStream(lob,'BLOB',4096,RowBudget(4096))
        stream.read()
        with self.assertRaises(core.MigrationError):stream.read()

    def test_real_connector_long_data_packet_loop_memory_is_bounded(self):
        from mysql.connector.connection import MySQLConnection
        from mysql.connector.protocol import MySQLProtocol
        data=b'abcd'*2*1024*1024
        stream=OracleLobStream(Locator(data),'BLOB',4096,RowBudget(len(data)))
        driver=MySQLConnection();driver._protocol=MySQLProtocol()
        sizes=[]
        driver._send_cmd=lambda command,packet,**kw:sizes.append(len(packet))
        tracemalloc.start()
        try:
            sent=driver.cmd_stmt_send_long_data(1,0,stream)
            peak=tracemalloc.get_traced_memory()[1]
        finally:tracemalloc.stop()
        self.assertEqual(sent,len(data))
        self.assertLessEqual(max(sizes),4096+6)
        self.assertLess(peak,2*1024*1024)
        self.assertEqual(stream.fingerprint().sha256,hashlib.sha256(data).hexdigest())

    def test_stream_policy_is_immutable_and_requires_numeric_pk(self):
        data=fixture();data['source']['tables'][0]['columns'].append(dict(column_name='B',data_type='BLOB'))
        with self.assertRaises(core.MigrationError):apply_options(data,dict(lob_mode='stream'))
        data['source']['tables'][0]['primary_key']=['ID']
        apply_options(data,dict(lob_mode='stream',lob_chunk_bytes=4096,lob_max_bytes=4096))
        self.assertEqual(data['source']['tables'][0]['lob_stream']['digest'],'lob-sha256-v1')


class TransactionTests(unittest.TestCase):
    def setUp(self):
        self.raw=RawTarget();self.target=Connection(self.raw)
        self.addCleanup(self.target.close)
        self.journal=engine.Journal(self.target,'app','JOURNAL');self.journal.create();self.target.commit()
        self.assessment=fixture();self.table=self.assessment['source']['tables'][0]
        self.table.update(primary_key=['ID'])
        self.table['columns'] += [dict(column_name='C',data_type='CLOB',nullable='Y'),dict(column_name='N',data_type='NCLOB',nullable='Y'),dict(column_name='B',data_type='BLOB',nullable='Y')]
        apply_options(self.assessment,dict(lob_mode='stream',lob_chunk_bytes=4096,lob_max_bytes=4*1024*1024))
        self.source=Source();self.source.values=[(Decimal(1),Locator('ação😀'*10001),Locator('漢字🦉'*10001),Locator(b'\0\xff'*40000)),
                                               (Decimal(2),None,None,None),
                                               (Decimal(3),Locator(''),Locator(''),Locator(b''))]

    def copy(self,event=lambda *a,**kw:None):
        return engine.copy_table(self.source,self.target,self.journal,self.table,'APP','app',12345,500,131072,event)

    def test_complete_mixed_lobs_null_empty_verified_incrementally(self):
        state=self.copy()
        self.assertEqual(state['digest']['count'],3)
        self.assertEqual(self.raw.db.execute('SELECT C,N,B FROM ITEMS WHERE ID=2').fetchone(),(None,None,None))
        self.assertEqual(self.raw.db.execute('SELECT C,N,B FROM ITEMS WHERE ID=3').fetchone(),('','',b''))
        self.assertEqual(self.raw.prepared_streams,3)
        self.assertLessEqual(self.raw.max_sent,4096)
        self.assertEqual(target_digest(self.target,self.table,'app',131072),state['digest'])
        self.assertIn('AS OF SCN :snapshot',self.source.sql)

    def test_mid_lob_disconnect_rolls_back_entire_record_then_resumes(self):
        self.source.values[0][-1].fail_call=5
        with self.assertRaises(ConnectionError):self.copy()
        self.assertEqual(self.raw.db.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0],0)
        self.assertEqual(self.journal.get('table:ITEMS')['digest']['count'],0)
        self.assertEqual(self.copy()['digest']['count'],3)
        self.assertEqual(self.raw.db.execute('SELECT COUNT(DISTINCT ID) FROM ITEMS').fetchone()[0],3)

    def test_unknown_commit_outcome_no_duplicate_on_resume(self):
        def interrupt(kind,*a,**kw):
            if kind=='chunk_committed':self.raw.fail_after=True
        with self.assertRaises(ConnectionError):self.copy(interrupt)
        self.assertEqual(self.journal.get('table:ITEMS')['digest']['count'],2)
        self.assertEqual(self.copy()['digest']['count'],3)
        self.assertEqual(self.source.binds['last_key'],Decimal(2))

    def test_before_commit_failure_rolls_back_data_and_checkpoint(self):
        def interrupt(kind,*a,**kw):
            if kind=='chunk_committed':self.raw.fail_before=True
        with self.assertRaises(ConnectionError):self.copy(interrupt)
        self.assertEqual(self.journal.get('table:ITEMS')['digest']['count'],1)
        self.assertEqual(self.raw.db.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0],1)
        self.assertEqual(self.copy()['digest']['count'],3)

    def test_corrupt_destination_detected_before_record_commit(self):
        self.raw.corrupt_write=True
        with self.assertRaises(core.MigrationError):self.copy()
        self.assertEqual(self.raw.db.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0],0)
        self.assertEqual(self.journal.get('table:ITEMS')['digest']['count'],0)

    def test_packet_and_policy_limits_never_truncate(self):
        self.raw.packet=131072
        with self.assertRaises(core.MigrationError):self.copy()
        self.assertEqual(self.raw.db.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0],0)

    def test_changed_destination_lob_blocks_resume(self):
        self.copy()
        self.raw.db.execute('UPDATE ITEMS SET B=? WHERE ID=1',(b'changed',));self.raw.db.commit()
        with self.assertRaises(core.MigrationError):self.copy()

    def test_streaming_diagnostic_locates_lob_difference_without_values(self):
        from validation_diagnostics import diagnose_table
        self.copy()
        self.raw.db.execute('UPDATE ITEMS SET B=? WHERE ID=1',(b'changed',));self.raw.db.commit()
        with tempfile.TemporaryDirectory() as tmp:
            args=SimpleNamespace(work_dir=Path(tmp),max_batch_bytes=131072,diagnostic_max_rows=10)
            data=diagnose_table(self.source,self.target,self.table,'APP','app',12345,args)
        self.assertTrue(data['complete'])
        self.assertFalse(data['matches'])
        self.assertEqual(data['samples'][0]['columns'],['B'])
        self.assertNotIn('changed',json.dumps(data))

    def test_snapshot_error_keeps_prior_row_and_never_retries_read_silently(self):
        broken=Locator('later')
        self.source.values[1]=(Decimal(2),broken,None,None)
        error=Exception(SimpleNamespace(code=1555))
        with patch.object(broken,'read',side_effect=error) as read:
            with self.assertRaises(Exception):self.copy()
        self.assertEqual(read.call_count,1)
        self.assertEqual(self.journal.get('table:ITEMS')['digest']['count'],1)
        self.assertEqual(engine.safe_error(error)['vendor_code'],1555)


if __name__=='__main__':unittest.main()
