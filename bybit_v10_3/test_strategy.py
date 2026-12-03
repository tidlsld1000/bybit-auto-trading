import unittest, time
from decimal import Decimal
from main import Bot
class Strategy(unittest.TestCase):
    def setUp(self):
        self.b=Bot.__new__(Bot)
        self.b.state={'delta_usdt':'300','v94':{'wins':[],'forced':None,'mode':'both'}}
        self.b.daily_valid_until=time.monotonic()+100
    def test_long_pair_loss(self):
        b=self.b
        b.apply_result('Buy',Decimal(1)); b.apply_result('Buy',Decimal(1))
        self.assertEqual(b.allowed_sides(),{'Sell'})
        b.apply_result('Sell',Decimal(-1)); self.assertEqual(b.state['delta_usdt'],'400')
        b.apply_result('Sell',Decimal(1)); b.apply_result('Sell',Decimal(1)); b.apply_result('Buy',Decimal(-1))
        self.assertEqual(b.state['delta_usdt'],'400')
        b.apply_result('Sell',Decimal(1)); b.apply_result('Sell',Decimal(1)); b.apply_result('Buy',Decimal(1))
        self.assertEqual(b.state['delta_usdt'],'300')
    def test_conflict(self):
        b=self.b; b.apply_result('Buy',Decimal(1)); b.apply_result('Buy',Decimal(1))
        b.state['v94']['mode']='Buy'; self.assertEqual(b.allowed_sides(),set())
        b.state['v94']['mode']='Sell'; self.assertEqual(b.allowed_sides(),{'Sell'})
        b.daily_valid_until=0; self.assertEqual(b.allowed_sides(),set())
    def test_mixed(self):
        b=self.b; b.apply_result('Buy',Decimal(1)); b.apply_result('Sell',Decimal(1)); self.assertIsNone(b.state['v94']['forced'])
        b.apply_result('Sell',Decimal(-1)); self.assertEqual(b.state['v94']['wins'],[])

class Stability(unittest.TestCase):
    def test_pending_tick_no_duplicate(self):
        b=Bot.__new__(Bot); b.entry_busy=True; b.entry_guard=None
        b.auto_tick('BTCUSDT',Decimal(60000),time.monotonic())
    def test_guard_invalidated(self):
        b=Bot.__new__(Bot); b.entry_busy=True; b.entry_guard=('Buy',Decimal(60000),time.monotonic())
        b.auto_tick('BTCUSDT',Decimal(59999),time.monotonic())
        self.assertIsNone(b.entry_guard)
    def test_closed_pnl_qty(self):
        b=Bot.__new__(Bot); b.server_timestamp=lambda:2000
        b.signed_request=lambda *a: {'list':[{'updatedTime':'1500','side':'Sell','avgEntryPrice':'60000','qty':'0.01','orderId':'x','closedPnl':'2'}]}
        self.assertEqual(b.realized_for('BTCUSDT',{'opened_ms':1000,'side':'Buy','entry':'60000','qty':'0.01'}),Decimal(2))

class Pagination(unittest.TestCase):
    def setUp(self):
        self.b=Bot.__new__(Bot); self.b.server_timestamp=lambda:2000
        self.record={'opened_ms':1000,'side':'Buy','entry':'60000','qty':'0.01'}
        self.row={'updatedTime':'1500','side':'Sell','avgEntryPrice':'60000','qty':'0.005','orderId':'a','closedPnl':'2'}
    def run_pages(self,pages):
        it=iter(pages); self.b.signed_request=lambda *a: next(it)
        return self.b.realized_for('BTCUSDT',self.record)
    def test_multiple_pages(self):
        self.assertEqual(self.run_pages([{'list':[self.row],'nextPageCursor':'x'},{'list':[dict(self.row,orderId='b',closedPnl='3')]}]),Decimal(5))
    def test_duplicate_overlap(self):
        self.assertEqual(self.run_pages([{'list':[self.row],'nextPageCursor':'x'},{'list':[self.row,dict(self.row,orderId='b')]}]),Decimal(4))
    def test_repeated_cursor(self):
        with self.assertRaisesRegex(RuntimeError,'Repeated'):
            self.run_pages([{'list':[],'nextPageCursor':'x'}]*2)
    def test_conflicting_duplicate(self):
        with self.assertRaisesRegex(RuntimeError,'Conflicting'):
            self.run_pages([{'list':[self.row],'nextPageCursor':'x'},{'list':[dict(self.row,closedPnl='9')]}])
    def test_incomplete_qty(self):
        with self.assertRaisesRegex(RuntimeError,'not yet confirmed'):
            self.run_pages([{'list':[self.row]}])
    def test_cursor_forwarded(self):
        calls=[]
        def request(*a):
            calls.append(a[2]); return {'list':[self.row],'nextPageCursor':'abc%3D'} if len(calls)==1 else {'list':[dict(self.row,orderId='b')]}
        self.b.signed_request=request
        self.assertEqual(self.b.realized_for('BTCUSDT',self.record),Decimal(4))
        self.assertEqual(calls[1]['cursor'],'abc%3D')

if __name__=='__main__': unittest.main()
