"""Owner-scoped replay inputs imported from recorded platform signals.

Frozen imports stay immutable. Explicit continuation attaches an append-only
mirror of the same recorded source without replacing the historical baseline.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone

from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabError

MIN_IMPORT_ID = 1_000_000_000


def entries(source):
    directory = source.imports_dir
    if directory is None:
        return {}
    path = directory / 'manifest.json'
    if not path.exists():
        return {}
    try:
        if path.stat().st_size > 262144:
            raise ValueError('manifest too large')
        value = json.loads(path.read_text())
        if value.get('version') != 1 or not isinstance(value.get('sources'), list) or len(value['sources']) > 500:
            raise ValueError('invalid manifest')
        result = {}
        for row in value['sources']:
            pid = row['id']
            if (type(pid) is not int or pid < MIN_IMPORT_ID or pid in result
                    or type(row['owner_user_id']) is not int or row['owner_user_id'] < 1
                    or not re.fullmatch(r'[a-zA-Z0-9_-]+\.db', row['file'])
                    or not re.fullmatch(r'[a-f0-9]{64}', row['sha256'])
                    or row['metric'] not in ('big_small', 'odd_even', 'combo')
                    or not isinstance(row['name'], str)):
                raise ValueError('invalid source')
            binding=row.get('continuation')
            if binding is not None and (not isinstance(binding,dict) or binding.get('version')!=1
                    or not re.fullmatch(r'[a-zA-Z0-9_-]+\.db',str(binding.get('file','')))
                    or binding['file']==row['file'] or type(binding.get('frozen_through_issue')) is not int
                    or binding['frozen_through_issue']<1):
                raise ValueError('invalid continuation')
            result[pid] = row
        return result
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise RuleLabError('source_unavailable', '导入实验来源的登记信息无效', 503) from exc


def reader(source, predictor_id):
    if type(predictor_id) is not int or predictor_id < MIN_IMPORT_ID or source.imports_dir is None:
        return source
    row = entries(source).get(predictor_id)
    if row is None:
        raise RuleLabError('source_unavailable', '导入实验来源不存在，不能回退到其他来源', 404)
    try:
        path = (source.imports_dir / row['file']).resolve()
        if path.parent != source.imports_dir.resolve():
            raise ValueError('invalid path')
        stat = path.stat()
        identity = (row['sha256'], stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
        cached = source._import_readers.get(predictor_id)
        if cached and cached[0] == identity and cached[1].descriptor == row:
            return cached[1]
        digest = hashlib.sha256()
        with path.open('rb') as handle:
            for block in iter(lambda: handle.read(65536), b''):
                digest.update(block)
        if digest.hexdigest() != row['sha256']:
            raise ValueError('changed input file')
        if row.get('continuation'):
            live=(source.imports_dir/row['continuation']['file']).resolve()
            if live.parent!=source.imports_dir.resolve():raise ValueError('invalid continuation path')
            target = ContinuousSignalSource(live, descriptor=row, timeout_seconds=source.timeout_seconds)
        else:
            target = ImportedSignalSource(path, descriptor=row, timeout_seconds=source.timeout_seconds)
        source._import_readers[predictor_id] = (identity, target)
        return target
    except (OSError, ValueError) as exc:
        raise RuleLabError('source_unavailable', '导入实验输入已缺失或发生变化，已停止读取', 503) from exc


def visible_sources(source, user_id):
    return [public_descriptor(row) for row in entries(source).values() if row['owner_user_id'] == user_id]


def public_descriptor(row):
    value=dict({key: row[key] for key in ('id', 'name', 'owner_user_id', 'metric', 'start_date', 'end_date', 'source_snapshot')},
        history_only=not bool(row.get('continuation')), input_basis='recorded_platform_signals')
    if row.get('continuation'):value['name']=value['name'].replace('信号快照','持续信号')
    return value


def validate_definition(predictor, config):
    if predictor.get('input_basis')!='recorded_platform_signals':
        return
    if config['mode'] != 'backtest' or config['metric'] != predictor['metric']:
        raise RuleLabError('invalid_input', '此来源使用平台实际记录信号，仅支持对应玩法的历史回放与增量续算')
    if config['start_date']<predictor['start_date'] or (predictor.get('history_only') and config['end_date']>predictor['end_date']):
        raise RuleLabError('invalid_input', '所选日期超出该来源冻结的信号区间，请先导入新版本')


class ImportedSignalSource(RuleLabSource):
    def __init__(self, path, *, descriptor, timeout_seconds):
        super().__init__(path, timeout_seconds=timeout_seconds)
        self.descriptor = descriptor

    def get_predictor(self, predictor_id):
        if predictor_id != self.descriptor['id']:
            return None
        return public_descriptor(self.descriptor)

    def capture_page(self, predictor_id, **kwargs):
        page = super().capture_page(predictor_id, **kwargs)
        for item in page['coverage']:
            if item['class'] == 'no_prediction':
                item['details']['reason'] = 'no_recorded_platform_signal'
        return page

    def replay_availability(self, predictor_id, start_date, end_date, **kwargs):
        if not self.descriptor['start_date'] <= start_date <= end_date <= self.descriptor['end_date']:
            return dict(available=False, reason='超出冻结信号区间', input_basis='unavailable',
                        requested_range=dict(start_date=start_date, end_date=end_date), verified_range=None)
        return super().replay_availability(predictor_id, start_date, end_date, **kwargs)


class ContinuousSignalSource(ImportedSignalSource):
    def _feed(self, observed_at=None):
        with self._read() as (c,deadline):
            value=c.execute('SELECT * FROM consensus_feed_state WHERE id=1').fetchone()
        if (not value or value['baseline_sha256']!=self.descriptor['sha256']
                or value['frozen_through_issue']!=self.descriptor['continuation']['frozen_through_issue']):
            raise RuleLabError('source_changed','持续共识来源与历史基线不匹配',409)
        if value['error']:raise RuleLabError('source_unavailable',value['error'],503)
        reference=datetime.fromisoformat(observed_at.replace('Z','+00:00')) if observed_at else datetime.now(timezone.utc)
        saved=datetime.fromisoformat(value['last_success_at'].replace('Z','+00:00'))
        if (reference-saved).total_seconds()>300:
            raise RuleLabError('source_unavailable','共识实验输入同步超过5分钟未成功，已保留成绩并等待恢复',503)
        return value

    def get_predictor(self,predictor_id):
        if predictor_id!=self.descriptor['id']:return None
        self._feed()
        return public_descriptor(self.descriptor)

    def history_identity(self,predictor_id):
        if predictor_id!=self.descriptor['id']:raise ValueError('预测器编号无效')
        return self._feed()['source_identity']

    def capture_page(self,predictor_id,**kwargs):
        feed=self._feed(kwargs.get('observed_at'))
        page=super().capture_page(predictor_id,**kwargs)
        page['source_identity']=feed['source_identity']
        return page

    def replay_availability(self,predictor_id,start_date,end_date,**kwargs):
        return RuleLabSource.replay_availability(self,predictor_id,start_date,end_date,**kwargs)
