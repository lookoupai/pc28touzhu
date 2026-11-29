# 发布准备

实现和专项已完成，尚未发布。本次schema仍为9；原30表201800行及9续算/6收藏哈希副本验证不变。隔离工作区feat/rule-lab-realistic-staking，基线71a0aed。

正式切换使用/tmp/pc28-realistic-staking-release/release.py：精确提交验收、干净工作区、健康预检、在执行器主线程正常两轮间睡眠时临时freeze其cgroup、停止实验worker/API、备份实验库并快进代码、www两次初始化并比对旧数据、恢复API和worker后thaw执行器。finally保证thaw；若冻结时已离开睡眠立即thaw后重试，45秒内无空闲窗口即不发布。验证执行器PID/重启计数及资源保持。

发布后只读线上+预览接口验证，不创建实验、消息、订阅或日程。实际提交、时间、备份及服务检查将在完成后追加。
