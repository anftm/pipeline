import copy
import unittest
import urllib.error
from unittest.mock import Mock
from scripts import search_source_watch as watch, search_source_watch_dispatch as dispatch

class SourceWatchTests(unittest.TestCase):
 def setUp(self):
  self.base={'generation':'a'*64,'source_revisions':dict.fromkeys(watch.fetch.REPOS,'b'*40)}
 def test_no_change_does_not_dispatch(self):
  r=watch.inspect(observe=lambda:copy.deepcopy(self.base),revision=lambda *_:'b'*40,token='x')
  self.assertFalse(r['update_needed']);self.assertEqual(r['remote_writes'],0)
 def test_changed_source_triggers(self):
  repo=watch.fetch.REPOS[0]
  r=watch.inspect(observe=lambda:copy.deepcopy(self.base),revision=lambda name,_:'c'*40 if name==repo else 'b'*40,token='x')
  self.assertEqual(r['changed'],[repo]);self.assertTrue(r['update_needed'])
 def test_transient_space_rollout_is_retried(self):
  base=copy.deepcopy(self.base)
  observe=Mock(side_effect=[ValueError('Space has not loaded the expected generation'),base,copy.deepcopy(self.base)])
  now={'t':0.0};sleeps=[]
  def sleep(seconds):
   sleeps.append(seconds);now['t']+=seconds
  r=watch.inspect(observe=observe,revision=lambda *_:'b'*40,token='x',clock=lambda:now['t'],
                  sleep=sleep,wait_seconds=10)
  self.assertFalse(r['update_needed']);self.assertEqual(sleeps,[5.0]);self.assertEqual(observe.call_count,3)
 def test_persistent_rollout_mismatch_fails_at_deadline(self):
  observe=Mock(side_effect=ValueError('Space has not loaded the expected generation'))
  now={'t':0.0};sleeps=[]
  def sleep(seconds):
   sleeps.append(seconds);now['t']+=seconds
  with self.assertRaisesRegex(ValueError,'Space has not loaded'):
   watch.inspect(observe=observe,revision=lambda *_:'b'*40,token='x',clock=lambda:now['t'],
                 sleep=sleep,wait_seconds=6)
  self.assertEqual(sleeps,[5.0,1.0]);self.assertEqual(now['t'],6.0);self.assertEqual(observe.call_count,3)
 def test_transient_http_failure_is_retried_but_non_transient_is_not(self):
  error=urllib.error.HTTPError('https://example.invalid',503,'busy',{},None)
  now={'t':0.0};sleeps=[];observe=Mock(side_effect=[error,copy.deepcopy(self.base),copy.deepcopy(self.base)])
  def sleep(seconds):
   sleeps.append(seconds);now['t']+=seconds
  watch.inspect(observe=observe,revision=lambda *_:'b'*40,token='x',clock=lambda:now['t'],
                sleep=sleep,wait_seconds=10)
  self.assertEqual(observe.call_count,3);error.close()
  bad=Mock(side_effect=ValueError('published search manifest does not match desired generation'))
  with self.assertRaisesRegex(ValueError,'manifest does not match'):
   watch.inspect(observe=bad,revision=lambda *_:'b'*40,token='x',clock=lambda:0,sleep=Mock(),wait_seconds=10)
  self.assertEqual(bad.call_count,1)
 def test_changing_pointer_fails_closed(self):
  other=copy.deepcopy(self.base);other['generation']='c'*64
  with self.assertRaisesRegex(ValueError,'changed during'):
   watch.inspect(observe=Mock(side_effect=[self.base,other]),revision=lambda *_:'b'*40,token='x')
 def test_active_sync_coalesced(self):
  api=Mock();api.runs.return_value=[{'id':1}]
  self.assertEqual(dispatch.dispatch(api,'a'*40)['status'],'coalesced');api.dispatch.assert_not_called()
 def test_idle_sync_dispatched_once(self):
  api=Mock();api.runs.return_value=[]
  self.assertEqual(dispatch.dispatch(api,'a'*40)['status'],'dispatched');api.dispatch.assert_called_once()
 def test_unknown_dispatch_not_retried(self):
  api=Mock();api.runs.return_value=[];api.dispatch.side_effect=TimeoutError()
  with self.assertRaises(TimeoutError):dispatch.dispatch(api,'a'*40)
  api.dispatch.assert_called_once()
