#!/usr/bin/env python3
"""Explicit offline preview/apply of a rule contract; never schedules or sends."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pc28touzhu.executor.db_repository import DatabaseRepository, ExecutionContractError


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='action',required=True)
    for action in ('preview','apply'):
        command=sub.add_parser(action)
        command.add_argument('--db',required=True,type=Path)
        command.add_argument('--user-id',required=True,type=int)
        command.add_argument('--rule-id',required=True,type=int)
        command.add_argument('--output',required=True,type=Path)
        if action=='preview':
            command.add_argument('--effective-date',required=True)
            command.add_argument('--request-id',required=True)
        else:command.add_argument('--manifest',required=True,type=Path)
    args=parser.parse_args(argv)
    try:
        db=args.db.resolve(strict=True)
        if not db.is_file():raise ValueError('数据库路径必须指向已存在的文件')
        output=args.output.resolve()
        protected={db,Path(str(db)+'-wal'),Path(str(db)+'-shm')}
        if args.action=='apply':protected.add(args.manifest.resolve())
        if output in protected or output.exists():
            raise ValueError('输出必须为新的独立文件，不能覆盖数据库或预检清单')
        if not output.parent.is_dir():raise ValueError('输出目录必须已存在')
        repository=DatabaseRepository(str(db))
        if args.action=='preview':
            result=repository.preview_execution_contract_switch(user_id=args.user_id,rule_id=args.rule_id,
                effective_stat_date=args.effective_date,request_id=args.request_id)
        else:
            if args.manifest.stat().st_size>1024*1024:raise ValueError('切换清单超过1MiB')
            document=json.loads(args.manifest.read_text())
            if not isinstance(document,dict):raise ValueError('切换清单必须为对象')
            manifest=document.get('manifest',document)
            result=repository.apply_execution_contract_switch(user_id=args.user_id,rule_id=args.rule_id,manifest=manifest)
        with output.open('x',encoding='utf-8') as stream:
            json.dump(result,stream,ensure_ascii=False,indent=2,allow_nan=False);stream.write('\n')
        print(json.dumps(dict(output=str(output),action=args.action,
            eligible=result.get('eligible'),applied=result.get('applied')),ensure_ascii=False))
        return 0 if result.get('eligible',True) else 2
    except (ExecutionContractError,ValueError,OSError) as exc:
        print(json.dumps(dict(error=str(exc),code=getattr(exc,'code','invalid_input')),ensure_ascii=False),file=sys.stderr)
        return 3


if __name__=='__main__':
    raise SystemExit(main())
