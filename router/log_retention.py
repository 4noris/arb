"""Remove only old SDK daily diagnostics, never application/audit databases."""
from datetime import datetime, timedelta
from pathlib import Path
import re


def prune_daily_logs(directory,keep_days=7,today=None):
    if keep_days<1:raise ValueError('Keep at least one day')
    cutoff=(today or datetime.now().date())-timedelta(days=keep_days-1)
    removed=0
    for path in Path(directory).glob('*.log'):
        if path.is_symlink() or not re.fullmatch(r'\d{8}\.log',path.name):continue
        try:
            day=datetime.strptime(path.stem,'%Y%m%d').date()
            if day<cutoff:
                path.unlink();removed+=1
        except (ValueError,OSError):continue
    return removed
