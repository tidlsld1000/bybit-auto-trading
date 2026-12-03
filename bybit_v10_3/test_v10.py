import unittest
from unittest.mock import patch, Mock
from decimal import Decimal as D
from main import Bot, maximum_qty
class V10(unittest.TestCase):
    def test_notice(self):
        b=Bot.__new__(Bot)
        with patch('main.time.monotonic',side_effect=[0,7199,7200]):
            self.assertEqual([b.should_send_monitor('t | 새 실시간 가격 관찰 시작') for _ in range(3)],[True,False,True])
        self.assertTrue(b.should_send_monitor('t | 실현 손익'))
    def test_size(self):
        q=maximum_qty(D(1000),D(60000),D('.001'),D(150),D('.00055'))
        self.assertEqual(q,D('.164'))
        self.assertLessEqual(q*D(60000)*D('1.002')*D('.1011'),D(1000))
    def test_cap(self):
        self.assertEqual(maximum_qty(D(100000),D(60000),D('.001'),D('.1'),D('.00055')),D('.1'))
    def test_managed(self):
        b=Bot.__new__(Bot); b.entry_busy=False; b.state={'managed':{'BTCUSDT':{}},'pending':{}}; b.candidate=('Buy',D(1),0); b.clear_auto=Mock()
        b.auto_tick('BTCUSDT',D(60000),1); b.clear_auto.assert_called_once()
    def test_managed_idle(self):
        b=Bot.__new__(Bot); b.entry_busy=False; b.state={'managed':{'BTCUSDT':{}},'pending':{}}; b.candidate=None; b.samples=[]; b.history_ready=False; b.entry_guard=None; b.clear_auto=Mock()
        b.auto_tick('BTCUSDT',D(60000),1); b.clear_auto.assert_not_called()
    def test_rounded_pnl(self):
        b=Bot.__new__(Bot); b.server_timestamp=lambda:2000; b.get_instrument=lambda s:{'priceFilter':{'tickSize':'0.1'}}
        row={'updatedTime':'1500','side':'Sell','avgEntryPrice':'60000.1','qty':'0.01','orderId':'x','closedPnl':'2'}
        order={'orderId':'x','symbol':'BTCUSDT','side':'Sell','reduceOnly':True,'createdTime':'1400','cumExecQty':'0.01'}
        b.signed_request=Mock(side_effect=[{'list':[row]},{'list':[order]}]); record={'opened_ms':1000,'side':'Buy','entry':'60000','qty':'0.01'}
        self.assertEqual(b.realized_for('BTCUSDT',record),D(2))
        b.signed_request=Mock(side_effect=[{'list':[row]},{'list':[dict(order,reduceOnly=False)]}])
        with self.assertRaisesRegex(RuntimeError,'not yet confirmed'): b.realized_for('BTCUSDT',record)
