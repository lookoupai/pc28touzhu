# 仓库预检

- 用户已讨论并授权本次设计及修改；既有实验数据、计算逻辑和续算保持，新增创建及来源关联。
- 生产目录 `/www/wwwroot/pc28touzhu`；开发隔离树 `/tmp/pc28-rule-lab-auto-trigger-link`，分支 `codex/rule-lab-auto-trigger-link`，基线 `f7073c5`。默认分支 main，预检工作区干净。
- Python 自有 WSGI API + SQLite + 原生 HTML/CSS/JavaScript；无新框架或依赖需要。
- pyproject.toml 为 setuptools 包，测试采用 unittest；本机 python3 无 pytest/coverage。现有虚拟环境可后续探测覆盖工具，不安装依赖。
- 仅 `.github/workflows/docker-image.yml`（镜像构建与推送）；没有已配置 lint/typecheck 或 CI 测试命令。项目无 package.json。
- 测试入口 `PYTHONPATH=src python3 -m unittest …`；真实浏览器为现有 `/tmp/pc28-cycle-ui-tools/node_modules/playwright-core` 和 `/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome`。现有 `tests/rule_lab_*_ui_server.py` 启临时 WSGI/SQLite fixture。
- 契约来源：api/app.py 路由、auto_trigger_service.py normalize_rule_payload、platform_service.py create_subscription、domain/subscription_strategy.py、executor/db_repository.py schema。
- 实验库 schema10，实验定义及结果独立保存；生产新增关联仅业务库加表，禁止修改实验定义/结果/游标。
- 现有新订阅 inactive/unstarted；新自动规则 inactive；后续启用规则会把选定订阅转 automatic/standby。此次创建不得调用启用。
- 当前真实例子 batch72/predictor15/source18，只存在过关 subscription19；按实验可另建均注订阅。
- 实验命中率窗口20/50/100；自动条件需显式 min_sample_count=window_size；always 当前不在自动条件类型。daily max rounds 实验0不限，自动创建必须1..1000；应显式配置并说明差异，不静默替代。
- 线上部署为现有 systemd 服务；生产文件有多个运行服务引用，开发使用隔离树。部署仅在完成代码、迁移副本和测试后按用户已授权范围办理；禁止启动新规则、发送投注、修改已有任务。

本文件是编排预检，不替代架构与实施契约。

## 实施前基线验证

命令：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_rule_lab_domain tests.test_rule_lab_api tests.test_auto_trigger_service`。

131项，130通过、1失败，37.815秒。失败为 `test_manual_stop_current_run_reopens_today_window` 在 `result['stopped']` 得到False；此时工作树没有任何业务代码变更。单独固定 repository 时间再运行仍失败，不能简单归因日期。后续QA核实旧轮fixture/当前reconcile口径，不能把该基线失败隐瞒为新增功能通过。

主库约2.16GB，实验库约58MB；新增主库表迁移不得全表回填或扫描历史事件。现有环境 python3 与项目 .venv 均未安装coverage/pytest，暂可用标准库trace做目标行覆盖证据，或发现既有外置工具后使用，不新增依赖。
