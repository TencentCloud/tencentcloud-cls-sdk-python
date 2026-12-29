import base64
import json
import struct
import unittest

import snappy

from tencentcloud.log.cls_pb2 import LogGroup
from tencentcloud.log.pulllog_response import PullLogResponse, VERSION


def pull_response(*groups):
    messages = []
    for group in groups:
        data = group.SerializeToString()
        header = struct.pack('>iqq36s36si', VERSION, 0, 0, b'', b'', len(data))
        messages.append(base64.b64encode(header + data).decode('ascii'))
    body = {'Response': {'Message': messages, 'NextOffset': 'next'}}
    return PullLogResponse(snappy.compress(json.dumps(body).encode('utf-8')), {})


class TestPullLogResponse(unittest.TestCase):
    def setUp(self):
        group = LogGroup(filename='server.log')
        group.logTags.add(key='env', value='prod')
        group.logs.add(time=1000).contents.add(key='message', value='first')
        group.logs.add(time=2000).contents.add(key='message', value='second')
        self.response = pull_response(group)

    def test_count_records_without_flattening(self):
        self.assertEqual(self.response.get_log_group_count(), 1)
        self.assertEqual(self.response.get_log_count(), 2)
        self.assertEqual(pull_response().get_log_count(), 0)

    def test_flatten_respects_timestamp_format_per_call(self):
        response = self.response
        self.assertEqual(response.get_flatten_logs_json(True)[0]['__timestamp__'], '1000')
        logs = response.get_flatten_logs_json()
        self.assertEqual([log['message'] for log in logs], ['first', 'second'])
        self.assertEqual(logs[0]['__timestamp__'], 1000)
        self.assertEqual(logs[0]['__tag__:env'], 'prod')
        self.assertEqual(response.get_flatten_logs_json(True)[1]['__timestamp__'], '2000')

    def test_grouped_logs(self):
        groups = self.response.get_log_group_json_list()
        self.assertEqual(groups[0]['filename'], 'server.log')
        self.assertEqual(groups[0]['logs'][1]['message'], 'second')
        self.assertEqual(pull_response().get_log_group_json_list(), [])
