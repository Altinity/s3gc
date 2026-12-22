#!/usr/bin/env sh
set -eu

phase="${S3GC_PHASE:-dry-run}"

case "${phase}" in
  collect)
    set -- --collectonly --keepdata
    if [ "${S3GC_FRESH_RUN:-false}" = "true" ]; then
      set -- "$@" --drop-collecttable
    fi
    ;;
  dry-run)
    set -- --usecollected --dry-run
    ;;
  scan)
    # Read-only: collect, then dry-run, in one Job. A scan must not be one
    # variable away from a delete, so any confirmation value is refused, not
    # only the valid one.
    if [ -n "${S3GC_DELETE_CONFIRMATION:-}" ]; then
      echo "Refusing scan: S3GC_DELETE_CONFIRMATION must be empty for a read-only scan" >&2
      exit 64
    fi
    # One run id for both steps, so their run-log rows read as one scan.
    if [ -z "${S3GC_RUNID:-}" ]; then
      S3GC_RUNID="$(date -u +%Y%m%dT%H%M%SZ)-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
    fi
    export S3GC_RUNID
    set -- --collectonly --keepdata
    if [ "${S3GC_FRESH_RUN:-false}" = "true" ]; then
      set -- "$@" --drop-collecttable
    fi
    # `set -e` stops here when collect fails; dry-run then never runs.
    echo "s3gc scan: collect"
    python /app/s3gc.py "$@"
    echo "s3gc scan: dry-run"
    exec python /app/s3gc.py --usecollected --dry-run
    ;;
  delete)
    if [ "${S3GC_DELETE_CONFIRMATION:-}" != "DELETE_ORPHANS" ]; then
      echo "Refusing delete: set S3GC_DELETE_CONFIRMATION=DELETE_ORPHANS" >&2
      exit 64
    fi
    if [ -z "${S3GC_CLUSTERNAME:-}" ] || [ -z "${S3GC_EXPECTED_REPLICAS:-}" ]; then
      echo "Refusing delete: S3GC_CLUSTERNAME and S3GC_EXPECTED_REPLICAS are required" >&2
      exit 64
    fi
    set -- --usecollected --keepdata --non-interactive
    ;;
  dev-automation)
    if [ "${S3GC_DELETE_CONFIRMATION:-}" != "DELETE_ORPHANS" ]; then
      echo "Refusing dev automation: set S3GC_DELETE_CONFIRMATION=DELETE_ORPHANS" >&2
      exit 64
    fi
    if [ -z "${S3GC_CLUSTERNAME:-}" ] || [ -z "${S3GC_EXPECTED_REPLICAS:-}" ]; then
      echo "Refusing dev automation: S3GC_CLUSTERNAME and S3GC_EXPECTED_REPLICAS are required" >&2
      exit 64
    fi

    # A fresh collection avoids mixing prior runs and their tombstones into an
    # automated development run. `set -e` stops subsequent stages on error.
    # Development fixtures are seeded and deleted within minutes, so this phase
    # -- and ONLY this phase -- may run below the 24 hour age minimum that
    # protects a part between its upload to S3 and its registration in
    # system.remote_data_paths. The prod phases above never pass this flag.
    echo "s3gc dev automation: collect"
    python /app/s3gc.py --collectonly --keepdata --drop-collecttable
    echo "s3gc dev automation: dry-run"
    python /app/s3gc.py --usecollected --dry-run --dev-allow-short-useage=true
    echo "s3gc dev automation: delete"
    exec python /app/s3gc.py --usecollected --keepdata --non-interactive --dev-allow-short-useage=true
    ;;
  *)
    echo "Invalid S3GC_PHASE=${phase}; use collect, dry-run, scan, delete, or dev-automation" >&2
    exit 64
    ;;
esac

exec python /app/s3gc.py "$@"
