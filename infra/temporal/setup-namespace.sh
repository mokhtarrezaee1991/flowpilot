#!/bin/sh
set -eu

for attempt in $(seq 1 20); do
    if timeout 4 temporal operator cluster health; then
        if timeout 4 temporal operator namespace describe --namespace default; then
            exit 0
        fi
        if timeout 4 temporal operator namespace create --namespace default --retention 168h &&
           timeout 4 temporal operator namespace describe --namespace default; then
            exit 0
        fi
    fi
    echo "Temporal namespace default not confirmed (attempt $attempt/20)" >&2
    if [ "$attempt" -lt 20 ]; then sleep 2; fi
done
echo "Temporal namespace default could not be confirmed" >&2
exit 1
