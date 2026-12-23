# -*- coding: utf-8 -*-
"""tencentcloud 命名空间初始化。

Python 2 不能把没有 __init__.py 的目录当成包，所以这个文件必须存在。
同时不能再发空文件：后安装本 SDK 会覆盖云 API SDK 的同名文件，
而云 API SDK 会读取 tencentcloud.__version__。这里把 tencentcloud
做成可跨发行版拼路径的命名空间，并在云 API SDK 已安装时从元数据补回版本号。
"""

from __future__ import absolute_import

import pkgutil

# 允许 tencentcloud.common 与 tencentcloud.log 分别来自不同安装位置
__path__ = pkgutil.extend_path(__path__, __name__)

# 云 API SDK 的发行版名字。优先读完整包，再读 common 子包。
_CLOUD_SDK_DISTS = (
    'tencentcloud-sdk-python',
    'tencentcloud-sdk-python-common',
    'tencentcloud-sdk-python-intl-en',
)


def _distribution_version(dist_name):
    """从已安装发行版元数据读取版本号。读不到时返回 None。"""
    try:
        from importlib import metadata as importlib_metadata
    except ImportError:
        importlib_metadata = None

    if importlib_metadata is not None:
        try:
            return importlib_metadata.version(dist_name)
        except Exception:
            pass

    # Python 2 和部分精简环境没有 importlib.metadata，退回 pkg_resources
    try:
        import pkg_resources
    except ImportError:
        return None
    try:
        return pkg_resources.get_distribution(dist_name).version
    except Exception:
        return None


def _restore_cloud_sdk_version():
    """云 API SDK 已安装时恢复 __version__，未安装时保持缺省，避免伪造版本号。"""
    for dist_name in _CLOUD_SDK_DISTS:
        version = _distribution_version(dist_name)
        if version:
            return version
    return None


_cloud_sdk_version = _restore_cloud_sdk_version()
if _cloud_sdk_version:
    __version__ = _cloud_sdk_version
