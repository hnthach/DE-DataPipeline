# config/__init__.py

# Lấy các lớp cấu hình và hàm từ database_config.py và đưa chúng vào namespace của package 'config'
from .database_config import (
    # MySQLConfig,
    # MongoDBConfig,
    get_database_config
)
from .spark_config import (
    SparkConnect,
    get_spark_config
)

# Đây là một practice tốt để kiểm soát những gì được export khi dùng 'from config import *'
__all__ = [
    # "MySQLConfig",
    # "MongoDBConfig",
    "get_database_config",
    "get_spark_config"
]