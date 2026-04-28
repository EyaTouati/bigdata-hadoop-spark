#!/usr/bin/env python3
import sys

current_category = None
current_total = 0

for line in sys.stdin:
    line = line.strip()
    fields = line.split('\t')
    if len(fields) == 2:
        category = fields[0]
        amount = fields[1]
        try:
            amount = float(amount)
            if category == current_category:
                current_total += amount
            else:
                if current_category is not None:
                    print(f"{current_category}\t{current_total:.2f}")
                current_category = category
                current_total = amount
        except ValueError:
            pass

if current_category is not None:
    print(f"{current_category}\t{current_total:.2f}")
