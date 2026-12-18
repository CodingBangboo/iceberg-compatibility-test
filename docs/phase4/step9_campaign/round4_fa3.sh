#!/bin/bash
# Round 4 on fa3 (after round 2): re-measure the 34 capability cells whose evidence is lost.
C=/private/tmp/claude-501/s/600947019917/scratchpad/campaign
$C/run_atomic.sh $C/r4-c1120.tsv icebergcompat-fa3 8721 1.12.0 s9-r4-remeasure-c1120
$C/run_atomic.sh $C/r4-c1101.tsv icebergcompat-fa3 8721 1.12.0 s9-r4-remeasure-c1101
echo "== round4 done"
