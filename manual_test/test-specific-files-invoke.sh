#!/bin/bash
set -euo pipefail

EVENT_FILE="test-specific-files-event.json" "$(dirname "$0")/logs-tail.sh"
