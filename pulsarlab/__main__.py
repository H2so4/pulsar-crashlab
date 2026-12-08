"""python -m pulsarlab: the cluster lab UI (see README.md and docs/reference.md)."""

import sys

from .lab import serve

if __name__ == "__main__":
    sys.exit(serve())
