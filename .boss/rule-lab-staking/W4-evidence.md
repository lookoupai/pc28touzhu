# 单玩法过关验收

## 摘要

- root独立实现过关纯资金/轮次、风控和接口上下文、完整前端配置及结果。
- 59项目标域/worker/API/续算/报告/独立QA通过；后续73项新资金全模块覆盖率运行通过。
- 两个新增核心模块行覆盖率450/477=94.34%，仅Python可执行行，不声明分支或JavaScript覆盖率。
- 真实Chromium完成过关自然退出创建、排队、结果与390/1440显示；旧经济golden和生产副本升级再验通过。

红测W4-roll-red.log为模式未支持；W4-ui-red.log/W4-browser-red.log为字段/选项未支持。W4-boundary-red.log发现不足拨款留下虚拟轮余额，已恢复0；W4-live-skip-red.log发现首注skip未计无效轮，修复后通过。chain尾差测试改为实际连续三次盈利再亏损，保留2.87尾差，准确归还到账户。

核心证据：W4-target-green.log（59/0/0），coverage.json（73/0/0），W4-roll-continuation.log（15/0/0），W4-browser-run2.log及final-staking-browser.log（完整真实浏览器流程），migration-final-precommit.json、旧经济golden指纹50cae7ec49413197c65a446a857cfaa70a9ef39df865e0fcb42e1ad0b04b77ef。均在/tmp/pc28-staking-release。

功能包含chain/all_in尾差、净利加关/退本保持、达标/耗尽/其他/无效/未完成分类、日风控优先、直接续开跳条件冷却但保留日配额、跨午夜同轮/当天停止、归档跨月pending与连续回放等价、自然退出仅roll上下文合法。原均注/倍投所有专项保持。

完整项目首次测试1447项中7错误为维护脚本旧schema白名单，已实际复现并补schema9支持；10项维护专项与旧续算浏览器修复后均通过，完整冻结复验正在执行，不能将首次全量记为通过。
