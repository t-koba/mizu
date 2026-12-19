"""Character-class checks shared by validation paths.

Unicode category Cc is exactly the C0 and C1 control ranges and Cs is
exactly the surrogate range, so one scan of a precompiled pattern replaces a
per-character category lookup.
"""
import re

#: Cc: C0 (0000-001F) and C1 (007F-009F) control characters.
CONTROL = re.compile("[\x00-\x1f\x7f-\x9f]")
#: Cc plus Cs: controls and lone surrogates.
UNSAFE = re.compile("[\x00-\x1f\x7f-\x9f\ud800-\udfff]")
