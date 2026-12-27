#!/bin/bash
# run.sh FILM : games one after another in real Chrome on a real Mac, what each heap holds, and what it died of
set +e; cd "$(dirname "$0")/../.."; mkdir -p /tmp/w /tmp/e2e
(node tools/preview.ts > /tmp/w/preview.log 2>&1 &); sleep 4; cat /tmp/w/preview.log
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --version; sysctl -n hw.ncpu machdep.cpu.brand_string hw.memsize
cd tools/zzcrash; node setup2.cjs | tail -2 | cut -c1-300; sleep 2; node kp1.cjs | cut -c1-300
F="$1"
i=0; for g in $2; do for kp in true false; do i=$((i+1))
 echo "=== game $g key plays $kp film $F"
 DEBUG=pw:browser CORES=10 W=1100 H=700 node mem.cjs m$i 110 3000 $g "bbgmKeyPlays={\"on\":$kp,\"minutes\":2,\"closePoints\":8,\"closeMinutes\":3}" live-game-speed-25d=1 court3dGl=1 court3dFilm=$F > /tmp/w/o$i.txt 2>&1
 grep -v "pw:browser" /tmp/w/o$i.txt | awk 'NR%4==1||/CRASH/{print} /CRASH/{c=1} c' | cut -c1-420
 grep -iE "fatal|oom|CHECK|out of memory|v8|crash|trap" /tmp/w/o$i.txt | grep "pw:browser" | cut -c1-600 | tail -25
 sed -n '1p;$p' /tmp/w/log-m$i.txt | cut -c1-600; rm -rf /tmp/e2e/run-m$i
done; done
for f in $(ls -t ~/Library/Logs/DiagnosticReports/*.ips 2>/dev/null | head -3); do echo "### $f"; head -c 9000 "$f"; done
exit 0
