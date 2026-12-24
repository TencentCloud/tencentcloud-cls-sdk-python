# -*- coding: utf-8 -*-
"""在导入 tencentcloud 之前补回缺失的根命名空间文件。

.pth 如果写成 import tencentcloud.log._ns_repair，解释器会先把 tencentcloud
加载成没有 __version__ 的命名空间包，再补文件也来不及。这个模块放在
site-packages 根目录，启动时只写文件，不导入 tencentcloud。
"""

from __future__ import absolute_import

import os
import sys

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


def cloud_sdk_version():
    for dist_name in _CLOUD_SDK_DISTS:
        version = _distribution_version(dist_name)
        if version:
            return version
    return None


def repair_init_file(package_dir):
    """根文件缺失且云 API SDK 已安装时写入命名空间初始化文件。返回版本号或 None。"""
    if sys.version_info[0] < 3 or not package_dir:
        return None
    init_py = os.path.join(package_dir, '__init__.py')
    if os.path.exists(init_py):
        return None
    version = cloud_sdk_version()
    if not version:
        return None
    if not os.path.isdir(package_dir):
        return None
    with open(init_py, 'w') as fd:
        fd.write(_REPAIR_INIT % version)
    return version


def repair_site_packages(site_packages):
    if not site_packages:
        return None
    return repair_init_file(os.path.join(site_packages, 'tencentcloud'))


# .pth 导入本模块时立刻修复。此时还没有 import tencentcloud。
repair_site_packages(os.path.dirname(os.path.abspath(__file__)))
