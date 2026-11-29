# 任务

## 摘要

高Blast Radius：资金domain/store/worker/配置多入口及UI。用户已授权，root串行。现有schema9/主分支main/WSGI原生JS/unittest/Chromium；API管理员Cookie。无依赖和schema变化。

|任务|wave|写集|验收|
|---|---|---|---|
|T1|W1|domain/rule_lab_staking.py,domain/rule_lab_risk.py,tests/test_rule_lab_realistic_domain.py|版本1兼容，比例守恒，日界pending，实际下注金额匹配|
|T2|W1|domain/rule_lab.py,rule_lab_worker.py,services/rule_lab_store.py,各risk规范入口|自然退出只v2，恢复及跨日，旧golden|
|T3|W2|domain/rule_lab_staking_preview.py,services/rule_lab_staking.py,api/app.py,tests/test_rule_lab_realistic_api.py|完整配置冻结、权限幂等、参数截断预览与真实worker对照|
|T4|W3|ui/rule_lab_staking.js,rule_lab.js,rule_lab_self_service.js,rule_lab.css,tests/test_rule_lab_realistic_browser.cjs|真实API/UI 390/768/1440主路径，脏草稿及重试|
|T5|W3|services/rule_lab_staking.py,rule_lab_store.py,domain/rule_lab_staking.py,tests/test_rule_lab_realistic_reports.py|投入指标及导出/收藏/排名/续算一致|
|T6|W4|本feature验证/交付文档,docs/RULE_LAB.md|全量+旧副本/经济+线上只读，精确提交绑定|

合同矩阵：CM1版本与原状态；CM2比例/整数/账户资金；CM3跨日与pending；CM4可配置对照/权限/收据；CM5预览截断及来源冻结赔率；CM6 UI参数到API到存储；CM7资金统计/报告/继承；CM8真实限制说明。每项分别由对应realistic_*与原staking_*测试覆盖。

**STATUS**: DONE
