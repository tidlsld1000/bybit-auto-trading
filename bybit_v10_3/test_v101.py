import unittest, threading
from unittest.mock import Mock, patch
from decimal import Decimal
from main import Bot

class TestMode(unittest.TestCase):
    def setUp(self):
        b=self.b=Bot.__new__(Bot)
        b.lock=threading.RLock(); b.trade_lock=threading.RLock(); b.entry_busy=False
        b.state={'running':False,'managed':{},'pending':{},'delta_usdt':'400','v94':{'wins':['Buy'],'forced':'Sell'}}
        b.clear_auto=Mock(); b.save=Mock(); b.positions=Mock(return_value=[]); b.open_orders=Mock(return_value=[])
        b.test_mode=False; b.test_single=False
    def test_auto(self):
        b=self.b; b.handle('/testauto'); self.assertTrue(b.state['running']); self.assertTrue(b.test_mode); self.assertFalse(b.initial_history); self.assertEqual(b.allowed_sides(),{'Buy','Sell'}); self.assertEqual(b.state['delta_usdt'],'400')
    def test_single(self):
        b=self.b; b.handle('/testshort'); self.assertTrue(b.test_single)
        with patch('main.threading.Thread') as thread:
            b.auto_tick('BTCUSDT',Decimal(60000),10); self.assertTrue(b.entry_busy); self.assertEqual(thread.call_args.kwargs['args'][2],'Sell'); b.auto_tick('BTCUSDT',Decimal(60000),11); thread.assert_called_once()
        b.place_entry=Mock(); b.entry_worker('BTCUSDT',Decimal(60000),'Sell'); self.assertFalse(b.state['running']); self.assertFalse(b.entry_busy)
    def test_existing(self):
        b=self.b; b.state['managed']={'BTCUSDT':{'test':True}}; b.handle('/testlong'); self.assertFalse(b.state['running']); self.assertIn('테스트 포지션',b.handle('/run'))
    def test_exchange_order(self):
        b=self.b; b.open_orders.return_value=[{}]; b.handle('/testauto'); self.assertFalse(b.state['running'])
    def test_off(self):
        b=self.b; b.handle('/testauto'); b.handle('/testoff'); self.assertFalse(b.test_mode); self.assertFalse(b.state['running']); self.assertEqual(b.state['v94']['forced'],'Sell')
    def test_live_block(self):
        with patch('main.DEMO',False): self.assertEqual(self.b.handle('/testauto'),'데모 전용')
