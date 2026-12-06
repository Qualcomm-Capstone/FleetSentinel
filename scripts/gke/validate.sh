#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
guard
python3 scripts/gke/check.py "$bucket"
for mode in "${@:-steady}"; do
  case "$mode" in
    steady|delay|restart) ;;
    *) echo 'Choose steady, delay or restart' >&2; exit 2 ;;
  esac
  file="$state/$mode-$(date +%s).json"
  echo "Starting $mode, writing $file"
  result=0
  python3 k8s/overlays/flink-monitoring/validation/run.py "$mode" "${RATE:-600}" \
    kubectl --context="$context" -n fleetsentinel > "$file" || result=$?
  if [[ -s "$file" ]]; then
    python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); print({k:v for k,v in r.items() if k not in ("expected","actual")})' "$file"
  fi
  [[ $result == 0 ]] || exit "$result"
  python3 scripts/gke/check.py "$bucket"
done
