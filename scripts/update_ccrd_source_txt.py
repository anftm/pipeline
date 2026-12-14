#!/usr/bin/env python3
"""Refuse the retired legacy Search Space TXT and metadata importer."""


def main() -> int:
    raise SystemExit('legacy CCRD Space TXT update is disabled; use the coordinated CCRD release workflow')


if __name__ == '__main__':
    raise SystemExit(main())
