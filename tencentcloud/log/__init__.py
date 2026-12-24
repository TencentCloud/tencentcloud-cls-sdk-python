# -*- coding: utf-8 -*-
# Python 3 的 wheel 不再安装根 tencentcloud/__init__.py。导入 log 包时先检查
# 云 API SDK 的命名空间入口是否还在，避免 1.0.9 升级后出现没有 __version__。
from tencentcloud.log import _ns_repair as _ns_repair
