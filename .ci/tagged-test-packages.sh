#!/bin/sh
set -eu

selector=${1:-}
case "$selector" in
    integration|e2e|e2e-relayincontainer) ;;
    *)
        echo "Usage: tagged-test-packages.sh [integration|e2e|e2e-relayincontainer]" >&2
        exit 2
        ;;
esac

packages=$(
    find . -type f -name '*_test.go' -exec awk -v selector="$selector" '
        FNR == 1 {
            found_constraint = 0
            found_package = 0
        }
        /^package[[:space:]]/ {
            found_package = 1
        }
        !found_constraint && !found_package && /^\/\/go:build[[:space:]]/ {
            found_constraint = 1
            if (selector == "e2e-relayincontainer") {
                expression = $0
                sub(/^\/\/go:build[[:space:]]+/, "", expression)
                if (expression !~ /\|/) {
                    gsub(/[()]/, " ", expression)
                    count = split(expression, terms, /&&/)
                    has_e2e = 0
                    has_relayincontainer = 0
                    valid = 1
                    for (i = 1; i <= count; i++) {
                        gsub(/[[:space:]]/, "", terms[i])
                        if (terms[i] == "e2e") {
                            has_e2e = 1
                        } else if (terms[i] == "relayincontainer") {
                            has_relayincontainer = 1
                        } else if (terms[i] !~ /^!?[[:alnum:]_.]+$/) {
                            valid = 0
                        }
                    }
                    if (valid && has_e2e && has_relayincontainer) {
                        print FILENAME
                    }
                }
            } else if ($0 ~ ("^//go:build[[:space:]]+" selector "([[:space:]&|()]|$)")) {
                print FILENAME
            }
        }
    ' {} + |
        sed 's#/[^/]*$##' |
        sort -u
)

if [ -z "$packages" ]; then
    echo "No *_test.go files match the $selector selector" >&2
    exit 1
fi

printf '%s\n' "$packages"
