#!/bin/sh
# Tests both drivers against in-process fake servers. Needs python3 and a JDK 17+.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT INT TERM

python3 "$here/test_python_driver.py"
javac --release 17 -Xlint:all -Werror -encoding UTF-8 -d "$classes" "$root/SiderCLI.java" "$here"/*.java
java -cp "$classes" SiderDriverTest
