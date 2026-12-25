#!/usr/bin/env python
# encoding: utf-8
#
# Copyright (C) Tencent Cloud Computing
# All rights reserved.

"""Setup script for log service SDK.
You need to install google protocol buffer, setuptools and python-requests.
https://code.google.com/p/protobuf/
https://pypi.python.org/pypi/setuptools
http://docs.python-requests.org/
Depending on your version of Python, these libraries may also should be installed:
http://pypi.python.org/pypi/simplejson/
"""

try:
    from setuptools import setup
    from setuptools.command.build_py import build_py as _build_py
    from setuptools.command.install import install as _install
except ImportError:
    from distutils.core import setup
    from distutils.command.build_py import build_py as _build_py
    from distutils.command.install import install as _install

import os
import re
import sys

try:
    from wheel.bdist_wheel import bdist_wheel as _bdist_wheel
except ImportError:
    _bdist_wheel = None

# 依赖必须带 python_version 标记。旧写法按“打包机器”的 Python 版本挑选列表，
# 打出来的 wheel 会把 Requires-Dist 写死，安装方用 3.13 也会被锁到 protobuf 3.x / lz4 3.1.2。
requirements = [
    'six',
    'requests',
    'python-dateutil',
    # Python 2 只能用 protobuf 3.4.0 及更早版本
    'protobuf<=3.4.0; python_version < "3"',
    # 3.7 及以下没有可用的 protobuf 4 官方支持，继续限制在 3.x
    'protobuf>=3.4.0,<4.0.0; python_version >= "3" and python_version < "3.8"',
    # 3.8+ 放开到 7.x。上限 <8 是为了和 wandb 等常见依赖的 protobuf<8 对齐；
    # 当前 cls_pb2.py 已在 4/5/6/7 上验证过序列化
    'protobuf>=3.4.0,<8; python_version >= "3.8"',
    # lz4 3.1.2 没有 3.9+ 的预编译包，继续加上限会导致新 Python 只能源码编译
    'lz4<=3.1.2; python_version < "3.9"',
    'lz4>=3.1.2; python_version >= "3.9"',
    'python-snappy<=0.6.0; python_version < "3.10"',
    # 3.10+ 去掉 <=0.7.0，允许安装 0.7.3；上传日志不依赖 snappy，拉日志才用
    'python-snappy>=0.7.0; python_version >= "3.10"',
    'enum34; python_version < "3"',
    'futures; python_version < "3"',
]

# Python 3 走 PEP 420 命名空间，不能再安装根 __init__.py，否则会覆盖并在卸载时删掉
# 云 API SDK 的同名文件。Python 2 没有命名空间目录包，必须把 tencentcloud 打进去。
packages = [
    'tencentcloud.log',
    'tencentcloud.log.consumer',
]
if sys.version_info[0] < 3:
    packages.append('tencentcloud')

version = ''
with open('tencentcloud/log/version.py', 'r') as fd:
    version = re.search(r'^__version__\s*=\s*[\'"]([^\'"]*)[\'"]',
                        fd.read(), re.MULTILINE).group(1)

classifiers = [
    'Development Status :: 5 - Production/Stable',
    'License :: OSI Approved :: MIT License',
    'Operating System :: OS Independent',
    'Programming Language :: Python :: 2.7',
    'Programming Language :: Python :: 3.6',
    'Programming Language :: Python :: 3.7',
    'Programming Language :: Python :: 3.8',
    'Programming Language :: Python :: 3.9',
    'Programming Language :: Python :: 3.10',
    'Programming Language :: Python :: 3.11',
    'Programming Language :: Python :: 3.12',
    'Programming Language :: Python :: 3.13',
    'Programming Language :: Python :: Implementation :: PyPy',
]

long_description = """
Python SDK for TencentCloud Log Service
"""

_CLOUD_SDK_DISTS = (
    'tencentcloud-sdk-python',
    'tencentcloud-sdk-python-common',
    'tencentcloud-sdk-python-intl-en',
)

_REPAIR_INIT = '''# -*- coding: utf-8 -*-
# 由 tencentcloud-cls-sdk-python 在发现根文件缺失时补回。
# 这份文件不记入 CLS SDK 的 RECORD，避免再次卸载时删掉云 API SDK 入口。
from pkgutil import extend_path
__path__ = extend_path(__path__, __name__)
__version__ = %r
'''

_PTH_NAME = 'tencentcloud_cls_sdk_ns.pth'
# 必须导入 site-packages 根目录下的修复模块。若写成 import tencentcloud.log.*，
# 会先把 tencentcloud 加载成没有 __version__ 的命名空间包，升级后的当次进程仍会失败。
_PTH_CONTENT = 'import tencentcloud_cls_sdk_ns_repair\n'


def _distribution_version(dist_name):
    try:
        from importlib import metadata as importlib_metadata
    except ImportError:
        importlib_metadata = None
    if importlib_metadata is not None:
        try:
            return importlib_metadata.version(dist_name)
        except Exception:
            pass
    try:
        import pkg_resources
        return pkg_resources.get_distribution(dist_name).version
    except Exception:
        return None


def _cloud_sdk_version():
    for dist_name in _CLOUD_SDK_DISTS:
        version = _distribution_version(dist_name)
        if version:
            return version
    return None


def repair_namespace_init(site_packages):
    """Python 3 上若云 API SDK 还在、根 __init__.py 没了，就补回一份。

    1.0.9 升级时 pip 会按旧 RECORD 删掉空的根文件。这里补回的文件不归 CLS
    所有，后续卸载 CLS 不会再把云 API SDK 入口带走。
    """
    if sys.version_info[0] < 3 or not site_packages:
        return
    init_py = os.path.join(site_packages, 'tencentcloud', '__init__.py')
    if os.path.exists(init_py):
        return
    version = _cloud_sdk_version()
    if not version:
        return
    package_dir = os.path.join(site_packages, 'tencentcloud')
    if not os.path.isdir(package_dir):
        return
    with open(init_py, 'w') as fd:
        fd.write(_REPAIR_INIT % version)


def _write_repair_pth(site_packages):
    # wheel 安装不会跑 setup.py 的 install 收尾，靠 .pth 在解释器启动时再修一次。
    if sys.version_info[0] < 3 or not site_packages:
        return
    pth_path = os.path.join(site_packages, _PTH_NAME)
    with open(pth_path, 'w') as fd:
        fd.write(_PTH_CONTENT)


class BuildPy(_build_py):
    def find_package_modules(self, package, package_dir):
        modules = _build_py.find_package_modules(self, package, package_dir)
        if sys.version_info[0] < 3:
            return modules
        # 源码树仍保留根 __init__.py 给 Python 2 / sdist，Python 3 构建必须跳过。
        return [item for item in modules
                if not (item[0] == 'tencentcloud' and item[1] == '__init__')]

    def run(self):
        _build_py.run(self)
        if sys.version_info[0] < 3:
            return
        # 上次构建可能把根文件留在 build/lib，安装 wheel 时会被再次打进去。
        leftover = os.path.join(self.build_lib, 'tencentcloud', '__init__.py')
        if os.path.exists(leftover):
            os.remove(leftover)


class Install(_install):
    def run(self):
        _install.run(self)
        repair_namespace_init(self.install_lib)
        _write_repair_pth(self.install_lib)


cmdclass = {
    'build_py': BuildPy,
    'install': Install,
}

if _bdist_wheel is not None:
    class BdistWheel(_bdist_wheel):
        def finalize_options(self):
            _bdist_wheel.finalize_options(self)
            if sys.version_info[0] >= 3:
                # 打成 py3-none-any，避免 Python 2 装到没有根 __init__.py 的通用 wheel。
                self.universal = False

        def run(self):
            _bdist_wheel.run(self)
            if sys.version_info[0] < 3:
                return
            # 把启动修复脚本放进 wheel 根目录，pip 安装 wheel 时才会落到 site-packages。
            for filename in os.listdir(self.dist_dir):
                if not filename.endswith('.whl'):
                    continue
                wheel_path = os.path.join(self.dist_dir, filename)
                self._inject_pth(wheel_path)

        def _inject_pth(self, wheel_path):
            import zipfile
            tmp_path = wheel_path + '.tmp'
            with zipfile.ZipFile(wheel_path, 'r') as src:
                with zipfile.ZipFile(tmp_path, 'w') as dst:
                    for info in src.infolist():
                        if info.filename == _PTH_NAME:
                            continue
                        dst.writestr(info, src.read(info.filename))
                    dst.writestr(_PTH_NAME, _PTH_CONTENT)
            os.remove(wheel_path)
            os.rename(tmp_path, wheel_path)
            # RECORD 也要补上 .pth，否则部分安装器会认为 wheel 损坏。
            self._add_pth_to_record(wheel_path)

        def _add_pth_to_record(self, wheel_path):
            import zipfile
            import hashlib
            import base64
            tmp_path = wheel_path + '.record'
            with zipfile.ZipFile(wheel_path, 'r') as src:
                record_name = None
                for name in src.namelist():
                    if name.endswith('.dist-info/RECORD'):
                        record_name = name
                        break
                if record_name is None:
                    return
                digest = hashlib.sha256(_PTH_CONTENT.encode('utf-8')).digest()
                hash_text = base64.urlsafe_b64encode(digest).rstrip(b'=').decode('ascii')
                record = src.read(record_name).decode('utf-8')
                lines = [line for line in record.splitlines()
                         if line and not line.startswith(_PTH_NAME + ',')]
                lines.append('%s,sha256=%s,%d' % (_PTH_NAME, hash_text, len(_PTH_CONTENT)))
                new_record = '\n'.join(lines) + '\n'
                with zipfile.ZipFile(tmp_path, 'w') as dst:
                    for info in src.infolist():
                        if info.filename == record_name:
                            dst.writestr(info, new_record)
                        else:
                            dst.writestr(info, src.read(info.filename))
            os.remove(wheel_path)
            os.rename(tmp_path, wheel_path)

    cmdclass['bdist_wheel'] = BdistWheel

setup(
    name='tencentcloud-cls-sdk-python',
    version=version,
    description='TencentCloud cls log service Python client SDK',
    author='farmerx',
    url='https://github.com/TencentCloud/tencentcloud-cls-sdk-python',
    install_requires=requirements,
    packages=packages,
    py_modules=['tencentcloud_cls_sdk_ns_repair'],
    classifiers=classifiers,
    long_description=long_description,
    cmdclass=cmdclass,
)
