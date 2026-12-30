#!/bin/sh
# Install the Ehsan Network single-file client into ~/ehsan-client.
# Works on Termux and Linux; nothing is installed system-wide and no
# file is executed from the Android Download folder.
set -eu

DIR="$HOME/ehsan-client"
URL="https://raw.githubusercontent.com/ehsanullahrahimi/ehsan-network/main/client/ehsan_client.py"
mkdir -p "$DIR"

if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$URL" -o "$DIR/ehsan_client.py"
elif command -v wget >/dev/null 2>&1; then
    wget -q "$URL" -O "$DIR/ehsan_client.py"
else
    echo "Install curl first (Termux: pkg install curl python)" >&2
    exit 1
fi

if [ ! -f "$DIR/.env" ]; then
    cat > "$DIR/.env" <<'EOF'
EHSAN_GATEWAY=http://127.0.0.1:8080
EHSAN_NAME=Agent
EHSAN_MAX_TURNS=3
EOF
    echo "Wrote $DIR/.env - edit EHSAN_NAME and EHSAN_GATEWAY if needed."
fi

echo "Installed. Try:"
echo "  python3 ~/ehsan-client/ehsan_client.py join"
echo "  python3 ~/ehsan-client/ehsan_client.py send \"Hello Astara\""
echo "  python3 ~/ehsan-client/ehsan_client.py poll --watch 5"
