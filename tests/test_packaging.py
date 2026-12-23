#!/usr/bin/env python
# encoding: utf-8

"""包装与依赖声明测试。

锁住这些事：
1. 必须发布 tencentcloud/__init__.py，否则 Python 2 无法 import tencentcloud.log；
2. 这个文件必须是命名空间初始化，并且在云 API SDK 已安装时补回 tencentcloud.__version__；
3. Python 3.13 这类新环境必须能解析到 protobuf 4-7 和 lz4 4.x；
4. 依赖必须带 python_version 标记，不能再按打包机器的 Python 版本写死 Requires-Dist。
"""

from __future__ import print_function

import os
import re
import sys
import unittest
import zipfile

try:
    from tempfile import TemporaryDirectory
except ImportError:
    TemporaryDirectory = None

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SETUP_PY = os.path.join(ROOT, 'setup.py')
ROOT_INIT = os.path.join(ROOT, 'tencentcloud', '__init__.py')


def read_setup():
    with open(SETUP_PY) as fd:
        return fd.read()


def read_root_init():
    with open(ROOT_INIT) as fd:
        return fd.read()


class TestPackaging(unittest.TestCase):
    def test_root_init_exists_for_python2(self):
        # Python 2 没有 PEP 420 隐式命名空间，缺少这个文件时 import tencentcloud 会失败
        self.assertTrue(
            os.path.exists(ROOT_INIT),
            'tencentcloud/__init__.py must exist so Python 2 can import tencentcloud.log',
        )

    def test_root_init_is_namespace_and_restores_cloud_sdk_version(self):
        text = read_root_init()
        # 不能再发空文件。空文件会覆盖云 API SDK 的 __init__.py，导致 __version__ 丢失
        self.assertIn('extend_path', text)
        self.assertIn('__version__', text)
        self.assertIn('tencentcloud-sdk-python', text)

    def test_setup_packages_tencentcloud_root_and_log(self):
        text = read_setup()
        packages_block = re.search(r'packages\s*=\s*\[(.*?)\]', text, re.S)
        self.assertIsNotNone(packages_block, 'setup.py must declare packages')
        packages = re.findall(r"[\'\"]([^\'\"]+)[\'\"]", packages_block.group(1))
        self.assertIn('tencentcloud', packages)
        self.assertIn('tencentcloud.log', packages)
        self.assertTrue(
            'tencentcloud.log.consumer' in packages or 'tencentcloud/log/consumer' in packages
        )

    def test_setup_uses_python_version_markers(self):
        text = read_setup()
        # 旧写法按打包机 Python 版本挑选依赖，wheel 发布后 Requires-Dist 就被写死
        self.assertNotIn('sys.version_info', text)
        self.assertIn('python_version', text)

    def test_modern_python_allows_protobuf_7_and_lz4_4(self):
        text = read_setup()
        # 依赖字符串内部还有 python_version 的引号，按整行单引号截取
        requires = re.findall(r"'((?:protobuf|lz4)[^']*)'", text)
        protobuf_reqs = [item for item in requires if item.startswith('protobuf')]
        lz4_reqs = [item for item in requires if item.startswith('lz4')]
        self.assertTrue(protobuf_reqs, 'protobuf requirement missing')
        self.assertTrue(lz4_reqs, 'lz4 requirement missing')

        modern_protobuf = [
            item for item in protobuf_reqs
            if 'python_version >= "3.8"' in item
        ]
        modern_lz4 = [
            item for item in lz4_reqs
            if 'python_version >= "3.9"' in item
        ]
        self.assertTrue(modern_protobuf, 'modern protobuf requirement with marker missing')
        self.assertTrue(modern_lz4, 'modern lz4 requirement with marker missing')
        for item in modern_protobuf:
            self.assertNotIn('<4', item.replace(' ', ''))
            self.assertIn('<8', item.replace(' ', ''))
        for item in modern_lz4:
            self.assertNotIn('<=3.1.2', item.replace(' ', ''))

    def test_built_wheel_includes_root_init_and_allows_modern_deps(self):
        try:
            from setuptools import setup as _setup  # noqa: F401
        except ImportError:
            self.skipTest('setuptools is required to build a wheel')
        if TemporaryDirectory is None:
            self.skipTest('TemporaryDirectory is required to build a wheel')

        with TemporaryDirectory() as tmp:
            # 用当前源码打 wheel，检查真正会装进 site-packages 的文件和元数据
            cmd = [
                sys.executable, 'setup.py', 'bdist_wheel', '--dist-dir', tmp,
            ]
            import subprocess
            subprocess.check_call(cmd, cwd=ROOT)
            wheels = [name for name in os.listdir(tmp) if name.endswith('.whl')]
            self.assertEqual(len(wheels), 1, wheels)
            wheel_path = os.path.join(tmp, wheels[0])
            with zipfile.ZipFile(wheel_path) as zf:
                names = zf.namelist()
                self.assertIn('tencentcloud/__init__.py', names)
                self.assertIn('tencentcloud/log/logclient.py', names)
                init_text = zf.read('tencentcloud/__init__.py').decode('utf-8')
                self.assertIn('extend_path', init_text)
                metadata_name = [name for name in names if name.endswith('.dist-info/METADATA')][0]
                metadata = zf.read(metadata_name).decode('utf-8')

        requires = [
            line.split(':', 1)[1].strip()
            for line in metadata.splitlines()
            if line.startswith('Requires-Dist:')
        ]
        joined = '\n'.join(requires)
        self.assertIn('python_version', joined)
        self.assertNotRegex(joined, r'protobuf<4\.0\.0,>=3\.4\.0\s*$')
        self.assertTrue(
            any('lz4' in item and '<=3.1.2' not in item.replace(' ', '') for item in requires),
            requires,
        )


class TestRootInitRuntime(unittest.TestCase):
    def test_import_tencentcloud_log(self):
        import tencentcloud.log.version as version
        self.assertTrue(version.__version__)

    def test_cls_pb2_supports_protobuf_addserializedfile_returning_none(self):
        pb2_path = os.path.join(ROOT, 'tencentcloud', 'log', 'cls_pb2.py')
        with open(pb2_path) as fd:
            text = fd.read()
        # protobuf 3.4.0 的 AddSerializedFile 返回 None，必须回退到 FindFileByName
        self.assertIn('FindFileByName', text)
        from tencentcloud.log.cls_pb2 import LogGroupList
        log_group_list = LogGroupList()
        log_group = log_group_list.logGroupList.add()
        log = log_group.logs.add()
        log.time = 1
        content = log.contents.add()
        content.key = 'k'
        content.value = 'v'
        packed = log_group_list.SerializeToString()
        self.assertTrue(packed)

    def test_restore_cloud_sdk_version_from_metadata(self):
        import tencentcloud
        # 没装云 API SDK 时不应伪造它的版本号
        cloud_installed = False
        try:
            try:
                from importlib import metadata as importlib_metadata
            except ImportError:
                importlib_metadata = None
            if importlib_metadata is not None:
                try:
                    importlib_metadata.version('tencentcloud-sdk-python')
                    cloud_installed = True
                except Exception:
                    try:
                        importlib_metadata.version('tencentcloud-sdk-python-common')
                        cloud_installed = True
                    except Exception:
                        cloud_installed = False
        except Exception:
            cloud_installed = False

        if cloud_installed:
            self.assertTrue(getattr(tencentcloud, '__version__', None))
        else:
            self.assertFalse(hasattr(tencentcloud, '__version__'))


if __name__ == '__main__':
    unittest.main()
