import unittest
from unittest.mock import patch
from main import Bot

class HistoryNotice(unittest.TestCase):
    def setUp(self):
        self.bot = Bot.__new__(Bot)
        self.bot.history_notice_at = None
        self.line = 'timestamp | 과거 가격 조회 완료'

    def test_first_and_interval(self):
        with patch('main.time.monotonic', side_effect=[0, 1, 899, 900, 901, 1800]):
            self.assertEqual([self.bot.should_send_monitor(self.line) for _ in range(6)], [True, False, False, True, False, True])

    def test_other_events_unrestricted(self):
        with patch('main.time.monotonic', return_value=0):
            self.assertTrue(self.bot.should_send_monitor(self.line))
            for msg in ['진입 주문 제출', '실현 손익 -5', 'API 재시도', '새 실시간 가격 관찰 시작']:
                self.assertTrue(self.bot.should_send_monitor('timestamp | '+msg))
            self.assertFalse(self.bot.should_send_monitor(self.line))
