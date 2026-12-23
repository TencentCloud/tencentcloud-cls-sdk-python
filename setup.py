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
except ImportError:
    from distutils.core import setup

import re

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

# Python 2 必须带上 tencentcloud/__init__.py，否则无法 import tencentcloud.log。
# 该文件是命名空间初始化，并会在云 API SDK 已安装时补回 __version__，
# 避免后安装本 SDK 覆盖空文件后，tencentcloud.__version__ 丢失。
packages = [
    'tencentcloud',
    'tencentcloud.log',
    'tencentcloud.log.consumer',
]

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

setup(
    name='tencentcloud-cls-sdk-python',
    version=version,
    description='TencentCloud cls log service Python client SDK',
    author='farmerx',
    url='https://github.com/TencentCloud/tencentcloud-cls-sdk-python',
    install_requires=requirements,
    packages=packages,
    classifiers=classifiers,
    long_description=long_description,
)
