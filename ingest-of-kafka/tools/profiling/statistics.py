# این فایل آمار را از مقدارها و تعداد تکرارشان حساب می‌کند.
"""این فایل آمار را از مقدارها و تعداد تکرارشان حساب می‌کند."""

from decimal import Decimal, ROUND_CEILING
from math import sqrt

PERCENTILES = ("50", "90", "95", "99", "99.9")


# تعداد، میانگین، میانه، پراکندگی و صدک‌ها را از روی فراوانی‌ها برمی‌گرداند.
def summarize(frequencies, scale=1, percentiles=PERCENTILES):
    """تعداد، میانگین، میانه، پراکندگی و صدک‌ها را از روی فراوانی‌ها برمی‌گرداند.

    Args:
        frequencies: نگاشت هر مقدار به تعداد تکرار آن.
        scale: مقسوم‌علیه تبدیل مقادیر به واحد خروجی.
        percentiles: درصدهای مورد نیاز برای محاسبهٔ صدک.

    Returns:
        تعداد، شاخص‌های پراکندگی و صدک‌ها. شاخص‌های دادهٔ خالی نامشخص‌اند.
    """
    count = sum(frequencies.values())
    if not count:
        return {
            "count": 0, "min": None, "max": None, "mean": None, "median": None,
            "stddev_population": None, "percentiles": {f"P{p}": None for p in percentiles},
        }

    values = sorted(frequencies)
    mean = sum(value * frequencies[value] for value in values) / count
    ranks = {
        f"P{p}": int((Decimal(p) * count / 100).to_integral_value(rounding=ROUND_CEILING))
        for p in percentiles
    }
    ranks["median_low"] = (count + 1) // 2
    ranks["median_high"] = (count + 2) // 2
    pending = iter(sorted(ranks.items(), key=lambda entry: entry[1]))
    current = next(pending, None)
    selected = {}
    cumulative = 0
    for value in values:
        cumulative += frequencies[value]
        while current is not None and current[1] <= cumulative:
            selected[current[0]] = value / scale
            current = next(pending, None)
    median = (selected.pop("median_low") + selected.pop("median_high")) / 2
    return {
        "count": count,
        "min": values[0] / scale,
        "max": values[-1] / scale,
        "mean": mean / scale,
        "median": median,
        "stddev_population": sqrt(sum((value - mean) ** 2 * frequencies[value] for value in values) / count) / scale,
        "percentiles": selected,
    }
