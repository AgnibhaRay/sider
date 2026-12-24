#!/bin/sh
# Runs both drivers against a real Sider server.
# Usage: drivers/integration.sh HOST PORT [TOKEN]    (TOKEN may come from SIDER_TOKEN)
set -eu
if [ $# -lt 2 ] || [ $# -gt 3 ]; then
	echo "usage: $0 HOST PORT [TOKEN]" >&2
	exit 2
fi
SIDER_HOST=$1
SIDER_PORT=$2
SIDER_TOKEN=${3:-${SIDER_TOKEN:-}}
export SIDER_HOST SIDER_PORT SIDER_TOKEN

here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT INT TERM

python3 -B "$here/integration_test.py"
javac --release 17 -encoding UTF-8 -d "$classes" \
	"$root/SiderCLI.java" "$here/SiderDriverTest.java" "$here/SiderIntegration.java"
java -cp "$classes" SiderIntegration

# The interactive clients, driven through standard input and the environment.
key="driver-it:cli:$$"
commands="PUT $key some  spaced value
GET $key
DEL $key
GET $key
"
expect() {
	printf '%s\n' "$2" | grep -qF "> some  spaced value" && printf '%s\n' "$2" | grep -qF "> (nil)" || {
		echo "$1 interactive client gave unexpected output:" >&2
		printf '%s\n' "$2" >&2
		exit 1
	}
	echo "$1 interactive client OK"
}
expect Python "$(printf '%s' "$commands" | python3 -B "$root/py-driver.py")"
expect Java "$(printf '%s' "$commands" | java -cp "$classes" SiderCLI)"
