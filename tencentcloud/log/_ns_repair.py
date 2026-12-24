# -*- coding: utf-8 -*-
"""Python 3 导入 log 包时修复被旧版 CLS SDK 删掉的根命名空间文件。

1.0.9 会安装空的 tencentcloud/__init__.py。升级到不再携带该文件的版本后，
pip 会把空文件删掉。若启动时的 .pth 没跑到，这里再补一次。补文件时
tencentcloud 往往已经被加载成命名空间包，所以还要把 __version__ 写回
已经在 sys.modules 里的模块，否则云 API SDK 仍会读不到版本号。
"""

from __future__ import absolute_import

import os
import sys


def _load_repair_module():
    try:
        import tencentcloud_cls_sdk_ns_repair as repair
        return repair
    except ImportError:
        return None


def repair_if_needed():
    """根文件缺失且云 API SDK 已安装时补回 __init__.py，并修正已导入模块。"""
    if sys.version_info[0] < 3:
        return
    package_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    repair = _load_repair_module()
    version = None
    if repair is not None:
        version = repair.repair_init_file(package_dir)
        if version is None:
            version = repair.cloud_sdk_version()
    # 文件补上之后，当前进程里已经导入的 tencentcloud 不会自动重新执行 __init__.py。
    mod = sys.modules.get('tencentcloud')
    if mod is not None and version and not getattr(mod, '__version__', None):
        mod.__version__ = version


repair_if_needed()
