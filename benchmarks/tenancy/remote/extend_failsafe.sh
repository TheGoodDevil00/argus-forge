#!/bin/bash
set -euo pipefail
HOURS=${1:?hours required}
awk -v now="$(date +%s)" -v h="$HOURS" 'BEGIN{printf "%d\n", now + h*3600}' > /opt/argus/deadline
cat /opt/argus/deadline
