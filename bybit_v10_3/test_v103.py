import unittest
from unittest.mock import Mock, patch
from main import Bot, ClosedPnlPending

class CloseNotice(unittest.TestCase):
    def setUp(self):
        self.b = Bot.__new__(Bot)
        self.b.close_wait = {}
        self.b.alert = Mock()
        self.b.state = {'running': True, 'managed': {'BTCUSDT': {'qty':'0.168'}}}
        self.record = {'opened_ms': 1, 'entry':'58625.9', 'qty':'0.168'}
    def tick(self, t, record=None):
        with patch('main.time.monotonic', return_value=t):
            self.b.close_pending_notice('BTCUSDT', record or self.record, ClosedPnlPending('missing'))
    def test_grace(self):
        for t in (0,5,10,29): self.tick(t)
        self.b.alert.assert_not_called()
    def test_repeat(self):
        for t in (0,30,35,7229,7230): self.tick(t)
        self.assertEqual(self.b.alert.call_count,2)
    def test_preserve_state(self):
        self.tick(0); self.tick(30)
        self.assertTrue(self.b.state['running'])
        self.assertIn('BTCUSDT',self.b.state['managed'])
    def test_new_trade(self):
        self.tick(0); self.tick(30)
        self.tick(31,dict(self.record,opened_ms=2))
        self.assertEqual(self.b.alert.call_count,1)
    def test_recovery_reset(self):
        self.tick(0); self.b.close_wait.clear(); self.tick(40)
        self.b.alert.assert_not_called()
