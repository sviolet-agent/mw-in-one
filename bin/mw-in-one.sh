#!/usr/bin/env sh
# mw-in-one launcher (POSIX sh / Git Bash / WSL / Linux)
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

# Resolve the application home so ./config/application.yml and ./data (Apollo persistence)
# always refer to the project / unpacked distribution, no matter where the script is invoked.
PARENT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
if [ -f "$PARENT_DIR/config/application.yml" ] || [ -f "$PARENT_DIR/apps/app/build/libs/mw-in-one.jar" ] \
        || [ -f "$PARENT_DIR/mw-in-one.jar" ]; then
    APP_HOME=$PARENT_DIR
elif [ -f "$SCRIPT_DIR/config/application.yml" ] || [ -f "$SCRIPT_DIR/mw-in-one.jar" ]; then
    APP_HOME=$SCRIPT_DIR
else
    APP_HOME=$PARENT_DIR
fi

# Resolve a relative MW_JAR against the invocation working directory before changing into APP_HOME.
if [ -n "${MW_JAR:-}" ]; then
    case "$MW_JAR" in
        /*|[A-Za-z]:[\\/]*) ;;
        *) MW_JAR="$PWD/$MW_JAR" ;;
    esac
fi

cd "$APP_HOME"

find_jar() {
    if [ -n "${MW_JAR:-}" ] && [ -f "$MW_JAR" ]; then
        printf '%s\n' "$MW_JAR"
        return 0
    fi
    for candidate in \
        "$APP_HOME/mw-in-one.jar" \
        "$APP_HOME/apps/app/build/libs/mw-in-one.jar" \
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

# Spring Boot reads ./config/application.yml (or ./config/application.properties) from
# APP_HOME automatically; plugin data such as Apollo configs is stored under APP_HOME/data.
exec "$JAVA_BIN" $JAVA_OPTS -jar "$JAR" "$@"
