import sys
from pathlib import Path as _Path
sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))
import argparse,sqlite3,csv
p=argparse.ArgumentParser(); p.add_argument('--database',default='data/experiments.sqlite'); p.add_argument('--output',default='data/metrics.csv'); a=p.parse_args(); db=sqlite3.connect(a.database); cur=db.execute('SELECT * FROM metrics');
with open(a.output,'w',newline='',encoding='utf-8') as f:
 w=csv.writer(f); w.writerow([d[0] for d in cur.description]); w.writerows(cur)
print(a.output)
