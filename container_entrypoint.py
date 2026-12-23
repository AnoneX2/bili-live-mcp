# -*- coding: utf-8 -*-
"""Top-level container entrypoint shim."""

from __future__ import annotations

import sys

from deploy.container.entrypoint import main

if __name__ == "__main__":
    sys.exit(main())
