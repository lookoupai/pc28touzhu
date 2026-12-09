"""Experimental segment exits cannot be silently dropped when promoting a strategy."""
from pc28touzhu.services.rule_lab_auto_trigger import _reusable
from tests.test_rule_lab_auto_trigger import PromotionFixture


class ChasePromotionTests(PromotionFixture):
    def test_chase_exit_blocks_complete_promotion_and_strategy_reuse(self):
        batch,eid=self.batch_for(staking=dict(version=2,mode='fixed',initial_capital=1000,max_stake=500,chase=dict(max_losses=3)))
        origin=dict(kind='experiment',batch_id=batch['id'],experiment_id=eid)
        p=self.ready(origin=origin)
        self.assertFalse(p['can_create'])
        self.assertTrue(any(b['field']=='staking_policy.chase' for b in p['blockers']))
        frozen=dict(metric='combo',staking_policy=batch['staking_policy'])
        self.assertFalse(_reusable(dict(staking_policy=dict(mode='fixed'),play_filter=dict(mode='all')),frozen))
