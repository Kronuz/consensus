#!/bin/bash
# DIAG: loop refused-dials (or the whole binary) in parallel copies; print every failure's log.
bin=$(realpath "$1"); mode=$MODE; fail=0; total=0
if [ "$mode" = burners ]; then for i in 1 2 3 4 5 6 7 8; do (while :; do :; done) & done; fi
if [ "$mode" = full ]; then copies=2; rounds=14; arg=; else copies=4; rounds=30; arg=refused-dials; fi
mkdir -p diag-out
for r in $(seq 1 $rounds); do
  pids=()
  for c in $(seq 1 $copies); do
    ( mkdir -p diag-out/$c; cd diag-out/$c; $bin $arg > out.txt 2>&1; echo $? > rc.txt ) &
    pids+=($!)
  done
  wait "${pids[@]}"
  for c in $(seq 1 $copies); do
    total=$((total+1))
    if [ "$(cat diag-out/$c/rc.txt)" != 0 ]; then fail=$((fail+1)); echo "=== round $r copy $c rc=$(cat diag-out/$c/rc.txt)"; grep -a -v TIME-WAIT diag-out/$c/out.txt | grep -a -v '^[[:space:]]*$' | tail -40; fi
  done
done
echo "mode $mode: runs $total failed $fail"
kill $(jobs -p) 2>/dev/null
exit 0
