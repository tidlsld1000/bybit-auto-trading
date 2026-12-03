import unittest, threading
from unittest.mock import Mock, patch
from decimal import Decimal
from main import Bot

class RunSession(unittest.TestCase):
    def setUp(self):
        b=self.b=Bot.__new__(Bot)
        b.lock=threading.RLock(); b.entry_busy=False; b.state={'running':False,'managed':{},'pending':{},'v91_entered':True,'pnl_start_ms':123,'pnl_records':{'old':1},'v94':{'wins':['Buy'],'forced':None},'delta_usdt':'400'}
        b.clear_auto=Mock(); b.save=Mock(); b.initial_history=False
    def test_run_with_old_history(self):
        b=self.b; b.handle('/run'); self.assertTrue(b.initial_history); self.assertTrue(b.state['running']); self.assertEqual(b.state['pnl_records'],{'old':1}); self.assertEqual(b.state['v94']['wins'],['Buy']); self.assertEqual(b.state['delta_usdt'],'400')
    def test_run_already_running(self):
        b=self.b; b.state['running']=True; b.handle('/run'); self.assertFalse(b.initial_history); b.clear_auto.assert_not_called()
    def test_run_with_managed(self):
        b=self.b; b.state['managed']={'BTCUSDT':{'side':'Buy'}}; b.handle('/run'); self.assertFalse(b.initial_history)
    def test_pause_run_reseeds(self):
        b=self.b; b.handle('/run'); b.initial_history=False; b.handle('/pause'); b.handle('/run'); self.assertTrue(b.initial_history)
    def test_pending_blocks_run(self):
        b=self.b; b.state['pending']={'BTCUSDT':'x'}; b.handle('/run'); self.assertFalse(b.state['running'])
    def test_wait_for_history(self):
        b=self.b; b.handle('/run'); b.last_tick=None; b.history_ready=False; b.samples=[]; b.auto_tick('BTCUSDT',Decimal(60000),1); self.assertEqual(b.samples,[])
