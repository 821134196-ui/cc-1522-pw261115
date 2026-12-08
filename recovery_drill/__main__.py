"""支持 ``python3 -m recovery_drill`` 调用。"""
from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
