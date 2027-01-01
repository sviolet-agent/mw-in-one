#!/usr/bin/env sh
# mw-in-one launcher (POSIX sh / Git Bash / WSL / Linux)
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

find_jar() {
    if [ -n "${MW_JAR:-}" ] && [ -f "$MW_JAR" ]; then
        printf '%s\n' "$MW_JAR"
        return 0
    fi
    for candidate in \
        "$SCRIPT_DIR/mw-in-one.jar" \
        "$SCRIPT_DIR/../mw-in-one.jar" \
        "$SCRIPT_DIR/../apps/app/build/libs/mw-in-one.jar"; do
        if [ -f "$candidate" ]; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    return 1
}

if ! JAR=$(find_jar); then
    echo "mw-in-one.jar not found. Build it with './gradlew :app:bootJar', or set MW_JAR=/path/to/mw-in-one.jar." >&2
    exit 1
fi

if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
    JAVA_BIN="$JAVA_HOME/bin/java"
else
    JAVA_BIN=java
fi

# Regression-friendly defaults; override with the JAVA_OPTS environment variable.
JAVA_OPTS=${JAVA_OPTS:-"-Xms64m -Xmx384m"}

# Spring Boot reads ./config/application.yml (or ./config/application.properties) from the
# current working directory automatically. Run this script from the project root or from the
# root of the unpacked distribution so the external config is picked up.
exec "$JAVA_BIN" $JAVA_OPTS -jar "$JAR" "$@"