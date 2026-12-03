#!/usr/bin/env python3
"""Capture or compare bounded local evidence without database writes or sends."""
import argparse
import json
import sys
from pc28touzhu.services.execution_parity_audit import capture,compare_traces,read_trace


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='action',required=True)
    record=sub.add_parser('capture')
    for name in ('platform-db','lab-db','source-db','start-date','end-date'):
        record.add_argument('--'+name,required=True)
    for name in ('user-id','rule-id','experiment-id'):
        record.add_argument('--'+name,required=True,type=int)
    compare=sub.add_parser('compare')
    compare.add_argument('--left',required=True)
    compare.add_argument('--right',required=True)
    for command in (record,compare):
        command.add_argument('--output',required=True)
        command.add_argument('--max-rows',type=int,default=50000)
        command.add_argument('--max-bytes',type=int,default=64*1024*1024)
    values=vars(parser.parse_args(argv));action=values.pop('action')
    try:
        if action=='capture':result=capture(**values)
        else:
            left,right=values.pop('left'),values.pop('right')
            result=compare_traces(read_trace(left),read_trace(right),**values)
        print(json.dumps(result,ensure_ascii=False))
        return {'pass':0,'different':1,'incomplete':2}[result['status']]
    except (ValueError,OSError) as exc:
        print(json.dumps(dict(status='invalid',reason=str(exc)),ensure_ascii=False),file=sys.stderr)
        return 3


if __name__=='__main__':raise SystemExit(main())
