#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(CDPATH='' cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

is_javac_21_plus() {
    local bin="$1"
    [[ -f "${bin}" && -x "${bin}" ]] || return 1
    local out
    out="$("${bin}" -version 2>&1)" || return 1
    local major
    major="$(printf '%s\n' "${out}" | sed -n 's/^javac \([0-9][0-9]*\).*/\1/p' | head -n 1)"
    [[ -n "${major}" && "${major}" -ge 21 ]]
}

resolve_javac() {
    if [[ -n "${MINISQL_JDK_HOME:-}" ]]; then
        if is_javac_21_plus "${MINISQL_JDK_HOME}/bin/javac"; then
            printf '%s\n' "${MINISQL_JDK_HOME}/bin/javac"
            return 0
        fi
        printf '%s\n' "Error: MINISQL_JDK_HOME is set to '${MINISQL_JDK_HOME}', but no working JDK 21+ javac was found there." >&2
        exit 1
    fi

    if [[ -n "${JAVA_HOME:-}" ]] && is_javac_21_plus "${JAVA_HOME}/bin/javac"; then
        printf '%s\n' "${JAVA_HOME}/bin/javac"
    elif command -v javac >/dev/null 2>&1 && is_javac_21_plus "$(command -v javac)"; then
        command -v javac
    else
        printf '%s\n' "Error: working javac (JDK 21+) not found. Set MINISQL_JDK_HOME or JAVA_HOME, or install JDK 21 on PATH." >&2
        exit 1
    fi
}

JAVAC="$(resolve_javac)"

rm -rf -- "${ROOT_DIR}/build/main" "${ROOT_DIR}/build/test"
mkdir -p -- "${ROOT_DIR}/build/main" "${ROOT_DIR}/build/test"

MAIN_SOURCES=()
while IFS= read -r -d '' file; do
    MAIN_SOURCES+=("${file}")
done < <(find "${ROOT_DIR}/src/main/java" -name '*.java' -print0 | sort -z)

TEST_SOURCES=()
while IFS= read -r -d '' file; do
    TEST_SOURCES+=("${file}")
done < <(find "${ROOT_DIR}/src/test/java" -name '*.java' -print0 | sort -z)

if [[ "${#MAIN_SOURCES[@]}" -eq 0 ]]; then
    printf '%s\n' "Error: no Java main sources found under ${ROOT_DIR}/src/main/java" >&2
    exit 1
fi

printf '%s\n' "[build] Compiling ${#MAIN_SOURCES[@]} main sources with ${JAVAC}..."
"${JAVAC}" --release 21 -Xlint:all -Werror -d "${ROOT_DIR}/build/main" "${MAIN_SOURCES[@]}"

if [[ "${#TEST_SOURCES[@]}" -eq 0 ]]; then
    printf '%s\n' "Error: no Java test sources found under ${ROOT_DIR}/src/test/java" >&2
    exit 1
fi

printf '%s\n' "[build] Compiling ${#TEST_SOURCES[@]} test sources..."
"${JAVAC}" --release 21 -Xlint:all -Werror -cp "${ROOT_DIR}/build/main" -d "${ROOT_DIR}/build/test" "${TEST_SOURCES[@]}"

printf '%s\n' "[build] Success (0 warnings)."
