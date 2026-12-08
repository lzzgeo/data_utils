#!/usr/bin/env python3
"""Python 3 entry point. The legacy destructive CLI is intentionally retired."""
from migration_core import main

if __name__ == '__main__':
    raise SystemExit(main())
