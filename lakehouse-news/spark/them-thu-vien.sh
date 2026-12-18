#!/bin/bash
# Tải thư viện cho Spark (Delta, đọc ghi S3, đọc Kafka) cùng các thư viện phụ thuộc,
# rồi chép vào /opt/spark/jars. Thư viện nào Spark đã có sẵn thì giữ bản của Spark.
set -euo pipefail
echo 'print("ok")' > /tmp/rong.py
/opt/spark/bin/spark-submit --master 'local[1]' --conf spark.jars.ivy=/tmp/ivy \
  --packages "$GOI_THU_VIEN" /tmp/rong.py
python3 - <<'PY'
import os, re, shutil
co_san = os.listdir('/opt/spark/jars')
them, bo = [], []
for f in sorted(os.listdir('/tmp/ivy/jars')):
    ten = f.split('_', 1)[1]                                   # bỏ tên nhóm phía trước
    goc = re.match(r'^(.+?)-\d[^_]*\.jar$', ten).group(1)      # tên thư viện, bỏ số phiên bản
    if any(re.match(re.escape(goc) + r'-\d', j) for j in co_san):
        bo.append(goc)
    else:
        shutil.copy(os.path.join('/tmp/ivy/jars', f), os.path.join('/opt/spark/jars', ten)); them.append(ten)
print('Thêm:', *them, sep='\n  ')
print('Giữ bản có sẵn của Spark:', ', '.join(bo))
PY
rm -rf /tmp/ivy /tmp/rong.py
