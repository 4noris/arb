import unittest
import uuid
import tempfile
import subprocess
from unittest.mock import patch
from pydantic import ValidationError
from pathlib import Path
from router.replication_preview import ReplicationPreview, ReplicationPreviewRunner
class PreviewTest(unittest.TestCase):
 def setUp(self):
  self.temporary=tempfile.TemporaryDirectory(prefix='fxc-preview-test-')
  self.addCleanup(self.temporary.cleanup)
 def runner(self):
  return ReplicationPreviewRunner(Path(__file__).resolve().parents[2],storage_root=self.temporary.name)
 def test_open_close_identity(self):
  runner=self.runner()
  registry={'definitions':[{'name':'XAUFUT','bid':{'provider':'SIM-SPOT','symbol':'GOLD'},'ask':{'provider':'SIM-FUT','symbol':'GC'}}]}
  identity=uuid.uuid4()
  request=ReplicationPreview(symbol='XAUFUT',request_id=identity)
  opened=runner.run(request,registry)
  self.assertEqual(opened['parents'][0]['State'],'Done')
  self.assertEqual(runner.run(request,registry),opened)
  closed=runner.run(ReplicationPreview(symbol='XAUFUT',request_id=uuid.uuid4(),test_close=True,close_of=identity),registry)
  self.assertEqual(closed['parents'][1]['State'],'Closed')
  self.assertEqual(closed['positions']['gross_ounces'],0)
  self.assertEqual(closed['parents'][1]['Children'][0]['Order']['CloseOfChildId'],str(identity)+'-0')
  with self.assertRaises(ValueError):runner.run(ReplicationPreview(symbol='XAUFUT',request_id=identity,lots='0.02'),registry)
  with self.assertRaises(ValueError):runner.run(ReplicationPreview(symbol='XAUFUT',request_id=uuid.uuid4(),lots='0.02',test_close=True,close_of=identity),registry)
 def test_unknown_symbol(self):
  with self.assertRaises(ValueError):self.runner().run(ReplicationPreview(symbol='MISSING',request_id=uuid.uuid4()),{'definitions':[]})
 def test_rejects_unexpected_live_flags(self):
  with self.assertRaises(ValidationError):ReplicationPreview(symbol='XAUFUT',request_id=uuid.uuid4(),live=True)
 def test_timeout_never_reexecutes_same_identity(self):
  runner=self.runner();request=ReplicationPreview(symbol='XAUFUT',request_id=uuid.uuid4())
  registry={'definitions':[{'name':'XAUFUT','bid':{'provider':'SIM-SPOT','symbol':'GOLD'},'ask':{'provider':'SIM-FUT','symbol':'GC'}}]}
  with patch('router.replication_preview.subprocess.run',side_effect=subprocess.TimeoutExpired('simulator',30)) as send:
   with self.assertRaisesRegex(ValueError,'timed out'):runner.run(request,registry)
   with self.assertRaisesRegex(ValueError,'outcome unavailable'):runner.run(request,registry)
   self.assertEqual(send.call_count,1)
   self.assertFalse(runner.active)
 def test_busy_id_never_dispatches_duplicate(self):
  runner=self.runner();request=ReplicationPreview(symbol='XAUFUT',request_id=uuid.uuid4())
  registry={'definitions':[{'name':'XAUFUT','bid':{'provider':'SIM-SPOT','symbol':'GOLD'},'ask':{'provider':'SIM-FUT','symbol':'GC'}}]}
  runner.active.add(str(request.request_id))
  with patch('router.replication_preview.subprocess.run') as send:
   with self.assertRaisesRegex(ValueError,'already running'):runner.run(request,registry)
   send.assert_not_called()
 def test_storage_failure_does_not_leak_active_slot(self):
  runner=self.runner();request=ReplicationPreview(symbol='XAUFUT',request_id=uuid.uuid4())
  registry={'definitions':[{'name':'XAUFUT','bid':{'provider':'SIM-SPOT','symbol':'GOLD'},'ask':{'provider':'SIM-FUT','symbol':'GC'}}]}
  with patch('pathlib.Path.write_text',side_effect=OSError('disk unavailable')):
   with self.assertRaises(OSError):runner.run(request,registry)
  self.assertFalse(runner.active)
if __name__ == '__main__': unittest.main()
