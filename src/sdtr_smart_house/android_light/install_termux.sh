#!/data/data/com.termux/files/usr/bin/bash
set -e
pkg install -y python
python -m pip install -r requirements.txt
