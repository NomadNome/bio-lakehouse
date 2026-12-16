#!/bin/bash
# Moves matching bio exports from ~/Downloads to inbox/ (only files < 25h old)
INBOX="$HOME/Projects/bio-lakehouse/inbox"
LOG="$HOME/.local/share/bio-lakehouse-logs/inbox-mover.log"
NOW=$(date +%s)
MAX_AGE=90000  # 25 hours in seconds
mkdir -p "$INBOX"

ENV_FILE="${ENV_FILE:-$HOME/Projects/bio-lakehouse/.env}"
if [ -f "$ENV_FILE" ]; then
    source "$ENV_FILE"
fi
peloton=()
if [ -n "${PELOTON_EXPORT_PREFIX:-}" ]; then
    peloton=("$HOME/Downloads/${PELOTON_EXPORT_PREFIX}"workouts*.csv)
fi
for f in ~/Downloads/export*.zip "${peloton[@]}" ~/Downloads/Nutrition-Summary*.csv ~/Downloads/File-Export-*/Nutrition-Summary*.csv; do
    [ -f "$f" ] || continue
    FILE_AGE=$(( NOW - $(stat -f %m "$f") ))
    [ "$FILE_AGE" -gt "$MAX_AGE" ] && continue
    mv "$f" "$INBOX/"
    echo "[$(date)] Moved $(basename "$f") to inbox" >> "$LOG"
done
