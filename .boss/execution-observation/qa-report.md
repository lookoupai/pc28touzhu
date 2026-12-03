# 配对执行观测 QA

代码、界面和默认关闭部署前验证已完成。真实外部试跑尚未启动，目标待选择；本报告不把隔离回放称为线上多日观察。

## 结果

| 验证 | 结果 |
| --- | --- |
| 主回归 | 1977项：1975通过、0失败、2跳过，964.396秒 |
| 七日真实执行链路回放 | 大小、单双各2880候选期，合计5760，两个玩法均0差异 |
| 全部界面脚本 | 38个通过，包含真实Chromium；夹具修复后的9个相关脚本另行复验通过 |
| 新采集核心覆盖 | 存储及挂点568/613行，92.66%；配对服务428/459行，93.25% |
| 实际配对API | 12期跨午夜，真实worker、完整生成规则、派单、回执、结算与新比较API核对通过 |
| 实际配对界面 | 桌面1440与手机390，默认关闭、开启、真实4期、时间对照、导出、停止、独立截止通过 |
| 迁移 | 两个生产私有副本，78个业务表、3,440,452条原记录不变，quick_check通过，新会话/事件/期限均0 |
| 存储边界 | 单CPU、256MiB地址空间限制，25,000行或32MiB编码预算准确停止；RSS峰值21,088KiB；每次清理500行 |
| 构建 | Python源码分发包构建与编译通过；发布使用包含完整静态资源的git归档，无依赖安装 |

## 执行与范围

主回归命令：`env PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 /tmp/pc28-execution-observation-qa-20261203/run_final_checks.py python`。使用unittest完整发现，仅把耗时七日用例分开执行；两个原有跳过项要求显式提供旧生产快照，未伪造该数据。

七日命令：先创建父目录，再执行 `PC28_PARITY_EVIDENCE_DIR=/tmp/pc28-execution-observation-qa-20261203/seven-day PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_cross_day_execution_parity.CrossDayExecutionParityTests.test_seven_days_of_big_small_and_odd_even -v`。实际worker/规则执行链路使用临时数据库和受控输入、时钟、网络回执；无真实外部发送。本轮默认关闭兼容性七日回放与新功能开启后的12期实时配对验证分别证明各自范围。

新功能专项验证同事务回滚、采集故障不阻断业务、全局容量/保留、幂等配对与半启动、所有者权限、配置改后恢复仍不完整、共有缺期、来源停更、原始日账勾稽、必要字段缺失、方向差异、导出期间丢证据、正常结束及未结算。独立试跑期限覆盖新轮、直接准入、旧版本回退、领取和未过期claim的最终发送授权；关闭采集/删除会话/重建repository不解除期限；已发的迟到回执可正常结算。

## 验证中发现的问题

初次38个界面脚本有3条旧失败，均在未修改基线244829c独立复现。修复仅更新测试夹具：补既有explicit_start_v1能力声明、提供独立来源项目路径、补齐整日回放及下一日可见边界、为直接结算夹具提供draw_open_at/available_at。原业务断言未放宽。3条失败和6条相关回归均在修复后通过。

首次七日运行在证据写出时因root未创建父输出目录失败，保留日志 `seven-day-output-directory-error.log`；补目录后完整重跑通过，不把失败运行计为验收通过。

## 资源与发布

现有setuptools源码分发包不包含UI静态文件，不能单独作为网页部署包。本次沿用仓库发布方式，以git归档/相同commit完整部署src/ui，并在上线后验证新脚本和页面可访问。

每库事件编码预算32MiB；实测该字节上限场景SQLite库51,220,480字节，不能把编码预算称作物理磁盘上限。两库分别限额，全服务最多4组活跃采集。沿用现有实验worker单核/256MiB配置。

发布将仅新增schema，默认0会话、0期限；迁移前停止既有写服务并备份，核对规则、方案、金融记录、日账及实验不变后启动。回滚不能在试跑活跃时移除期限保护：须先停试跑规则并处理已发记录，再回退代码；保留加法表即可。

详细机器结果见本目录 `evidence/`；完整日志、来源副本、trace JSONL和截图留在 `/tmp/pc28-execution-observation-qa-20261203` 与 `/tmp/pc28-execution-observation-ui-evidence`。部署后验证另记，不预先声称已上线。

STATUS: READY_FOR_DEFAULT_OFF_RELEASE
