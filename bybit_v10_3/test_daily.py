import unittest, threading
from unittest.mock import Mock, patch
from main import Bot, BybitAPIError

class Daily(unittest.TestCase):
    def setUp(self):
        b=self.b=Bot.__new__(Bot)
        b.daily_valid_until=b.daily_checked=b.daily_retry_at=0
        b.state={'delta_usdt':'400','v94':{'day':0,'mode':'Buy','forced':'Sell'}}
        b.lock=threading.RLock(); b.sync_clock=Mock(); b.server_timestamp=lambda: 86400000*2+10000-250
        b.history_generation=0; b.save=Mock(); b.monitor_event=Mock()
        self.response=Mock(); self.response.json.return_value={'retCode':0,'result':{'list':[['86400000','100','110','90','101']]}}
    @patch('main.requests.get')
    def test_cache(self,get):
        get.return_value=self.response; self.b.refresh_daily(); self.b.refresh_daily()
        self.assertEqual(get.call_count,1); self.assertEqual(self.b.allowed_sides(),{'Sell'}); self.assertEqual(self.b.state['delta_usdt'],'300')
    @patch('main.requests.get')
    def test_error_backoff(self,get):
        self.response.json.return_value={'retCode':10006,'retMsg':'Too many visits'}; get.return_value=self.response
        with self.assertRaisesRegex(BybitAPIError,'10006'): self.b.refresh_daily()
        self.b.refresh_daily(); self.assertEqual(get.call_count,1); self.assertEqual(self.b.allowed_sides(),set())
    @patch('main.requests.get')
    def test_wrong_day(self,get):
        self.response.json.return_value={'retCode':0,'result':{'list':[['172800000','100','110','90','101']]}}; get.return_value=self.response
        with self.assertRaisesRegex(RuntimeError,'missing'): self.b.refresh_daily()
        self.assertEqual(self.b.allowed_sides(),set())
    @patch('main.requests.get')
    def test_expiry(self,get):
        get.return_value=self.response; self.b.refresh_daily(); self.b.daily_valid_until=0
        self.assertEqual(self.b.allowed_sides(),set())
        self.b.daily_retry_at=0; self.b.server_timestamp=lambda:86400000*3+10000-250
        self.response.json.return_value={'retCode':0,'result':{'list':[['172800000','100','110','90','94']]}}
        self.b.refresh_daily(); self.assertEqual(self.b.state['v94']['mode'],'Sell')
        self.assertEqual(self.b.allowed_sides(),{'Sell'})
