"""V2 allocation and calendar decisions survive monthly pending checkpoints."""
import unittest
from tests import test_rule_lab_staking_continuation as fixture
from tests.test_rule_lab_realistic_domain import v2
from pc28touzhu.rule_lab_worker import RuleLabWorker

class RealisticContinuationTests(unittest.TestCase):
    setUp=fixture.FundedContinuationTests.setUp
    enable=fixture.FundedContinuationTests.enable
    clock=fixture.FundedContinuationTests.clock
    summary=fixture.FundedContinuationTests.summary
    tick_until=fixture.FundedContinuationTests.tick_until
    capture=fixture.FundedContinuationTests.capture
    append=fixture.FundedContinuationTests.append
    finish_append=fixture.FundedContinuationTests.finish_append
    baseline=fixture.FundedContinuationTests.baseline
    state=fixture.FundedContinuationTests.state

    def test_percentage_calendar_restart_segmented_matches_continuous_with_pending(self):
        self.fixture.execute("UPDATE predictions SET prediction_big_small='小' WHERE issue_no='1102'")
        policy=v2(target_streak=10,cycle_funding=dict(mode='equity_percent',percent=5),day_transition='restart')
        full,fid=self.baseline('v2-full',funding_policy=policy)
        split,sid=self.baseline('v2-split',funding_policy=policy)
        for store,bid in ((full,fid),(split,sid)):self.enable(store,bid);self.capture(store,bid)
        self.append(full,fid,'2026-12-01','v2-full-append');self.finish_append(full,fid,'1106')
        self.append(split,sid,'2026-11-30','v2-first-append');self.finish_append(split,sid,'1103')
        self.assertTrue(split.get_pending_decisions(sid))
        state=self.state(split)
        for _ in range(2):RuleLabWorker(split,self.source).tick(now=self.clock())
        self.assertEqual(state,self.state(split))
        self.append(split,sid,'2026-12-01','v2-next-append');self.finish_append(split,sid,'1106')
        self.assertEqual(self.state(split),self.state(full))

if __name__=='__main__':unittest.main()
