#!/usr/bin/env python3
import sys

for line in sys.stdin:
    line = line.strip()
    fields = line.split('\t')
    if len(fields) == 6:
        category = fields[3]
        amount = fields[4]
        try:
            float(amount)
            print(f"{category}\t{amount}")
        except ValueError:
            pass
