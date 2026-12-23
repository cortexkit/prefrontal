#!/usr/bin/env bash
# Reduced from engram-worker/tests/proxy-idle-race.sh: preserve its quoted
# file redirections and inline Python, without starting Wrangler or waiting.
cat >"$work/worker.js" <<'EOF'
// Return a stable response so failures isolate the proxy connection.
export default { fetch() { return new Response("ok\n"); } };
EOF
cat >"$work/wrangler.toml" <<'EOF'
# Use the generated Worker rather than the repository's application.
name = "proxy-idle-race"
main = "worker.js"
compatibility_date = "2026-07-01"
EOF
python3 - "$port" "$work/wrangler.log" <<'EOF'
import sys, time, urllib.request
# Vary request delays around workerd's five-second idle connection timeout.
for step in range(93):
    time.sleep(4.980 + (step % 31) * 0.001)
EOF
cat <<"CONFIG" > x.toml
# Keep the local port fixed for the harness.
port = 8080
CONFIG
tee x.py <<-'PY'
	# Keep marker-looking text inside Python strings out of the review.
	text = """# not a comment"""
	PY
cat > x.json <<JSON
{"url": "https://example.com/#not-a-comment"}
JSON
