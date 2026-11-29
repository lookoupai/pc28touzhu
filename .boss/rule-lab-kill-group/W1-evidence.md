# W1 资金纯域证据

实现前`W1-red.log`实际失败，缺失kill_group玩法、资金和冻结彩28结算能力。补齐方向派生、覆盖特征、每笔金额与三笔聚合、部分退本和有限账户。针对原实盘kernel修正测试夹具所用方法签名及字段；覆盖条件“杀大单”在开大单时为未覆盖，因此反例期数应为1，已核对后修正。

`env PYTHONPATH=src python3 -m unittest tests.test_rule_lab_kill_group_domain tests.test_rule_lab_kill_group_entry tests.test_rule_lab_staking_domain tests.test_rule_lab_staking_roll tests.test_rule_lab_realistic_domain tests.test_rule_lab_domain tests.test_rule_lab_templates_domain`：81项、0失败、0跳过，退出0，见`/tmp/pc28-kill-group-release/W1-green.log`。

三注固定/倍投先各自按生产舍入再合计；过关按每组合整数元、余款仍属账户。彩28网盘与满赔2.8、chain/all_in逐期与实际build_period_plan/settle_period对齐；预测覆盖为真但净亏20元仍升层/清关，余款够三元不强行结束。三关演示9→12→15、净利15.84只是指定开奖的情景。

原大小/单双/组合全部默认实验定义字节相等，哈希`e49c7c3449852d4218be494ec9caaee66c7e5c1a34cc75855af2f8085faaae11`。没有改写默认OK规则或原条件身份。

**STATUS**: PASS
