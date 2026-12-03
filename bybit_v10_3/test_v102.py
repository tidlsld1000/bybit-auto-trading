import unittest, threading, tempfile, json
from pathlib import Path
from unittest.mock import Mock, patch
from decimal import Decimal as D
from main import Bot, validate_roi
class ROISettings(unittest.TestCase):
    def setUp(self):
        self.b=Bot.__new__(Bot); self.b.lock=threading.RLock(); self.b.state={}; self.b.save=Mock()
    def test_defaults(self):
        self.assertEqual(self.b.roi_pair(),(D(10),D(10)))
        self.assertEqual(self.b.roi_pair(True),(D(1),D(1)))
    def test_independent(self):
        for cmd in ['/testsl 2','/testtp 3','/sl 5','/tp 15']: self.b.handle(cmd)
        self.assertEqual(self.b.roi_pair(),(D(5),D(15)))
        self.assertEqual(self.b.roi_pair(True),(D(2),D(3)))
    def test_invalid(self):
        for value in ['NaN','Infinity','0','-1','91','abc','1 2']:
            self.b.handle('/testsl '+value)
        self.assertEqual(self.b.state,{})
    def test_query(self):
        self.assertIn('테스트 SL 1%',self.b.handle('/settings'))
        self.assertIn('1%',self.b.handle('/testtp'))
    def test_existing_snapshot(self):
        self.b.state={'pending_roi':['1','1'],'managed':{'BTCUSDT':{'test':True}}}
        self.b.handle('/testtp 2')
        self.assertEqual(self.b.state['pending_roi'],['1','1'])
        self.assertEqual(self.b.state['managed'],{'BTCUSDT':{'test':True}})
    def test_persistence(self):
        with tempfile.TemporaryDirectory() as d, patch('main.STATE_PATH',Path(d)/'state.json'):
            self.b.save=Bot.save.__get__(self.b); self.b.handle('/testtp 2.5')
            self.b.state=self.b.load_state(); self.assertEqual(self.b.roi_pair(True),(D(1),D('2.5')))
