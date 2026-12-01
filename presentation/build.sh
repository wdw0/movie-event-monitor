#!/usr/bin/env sh
# Executado dentro do container de build (ver README.md).
set -eu
cd /work
node src/build.js
soffice --headless --convert-to pdf --outdir dist dist/movie-event-monitor-2.pptx >/dev/null
echo "Gerados: dist/movie-event-monitor-2.pptx e dist/movie-event-monitor-2.pdf"
