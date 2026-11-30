
#!/usr/bin/env bash

# Shared ADWISER prerequisite installer.
# Source this file from install.sh.

adwiser_fail() {
    echo "ERROR: $*" >&2
    exit 1
}

# Installation is automatic after invoking install.sh. sudo may prompt.
adwiser_approve() { printf '%s\n' "$1"; }

adwiser_ubuntu_ok() (
    [[ -r /etc/os-release ]] || exit 1
    source /etc/os-release
    [[ "$ID" == ubuntu ]]
)

adwiser_apt_install() {
    adwiser_ubuntu_ok || adwiser_fail "Automatic APT setup requires Ubuntu."
    command -v sudo >/dev/null || adwiser_fail "sudo is required."
    sudo apt-get update
    sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-remove "$@"
    hash -r
}

adwiser_python_ok() {
    local p="${1:-${PYTHON_BIN:-python3.12}}"
    command -v "$p" >/dev/null 2>&1 && "$p" -c 'import sys, venv, ensurepip; assert sys.version_info[:2] == (3,12)' >/dev/null 2>&1
}

adwiser_prepare_python() {
    local p uv installer managed="$HOME/.local/share/adwiser/uv/bin"
    if [[ -n "${PYTHON_BIN:-}" ]] && adwiser_python_ok "$PYTHON_BIN"; then
        export PYTHON_BIN
        return
    fi
    if [[ -n "${PYTHON_BIN:-}" && "$PYTHON_BIN" != python3.12 ]]; then
        adwiser_fail "Custom PYTHON_BIN is incompatible; use Python 3.12 or unset PYTHON_BIN."
    fi
    if adwiser_python_ok python3.12; then
        export PYTHON_BIN="$(command -v python3.12)"
        return
    fi
    if command -v python3.12 >/dev/null && apt-cache show python3.12-venv >/dev/null 2>&1; then
        adwiser_apt_install python3.12-venv
        if adwiser_python_ok python3.12; then
            export PYTHON_BIN="$(command -v python3.12)"
            return
        fi
    fi
    if command -v uv >/dev/null; then uv="$(command -v uv)"; else uv="$managed/uv"; fi
    if [[ ! -x "$uv" ]]; then
        mkdir -p "$managed"
        installer="$(mktemp)"
        if ! curl -fsSL --retry 3 https://astral.sh/uv/0.13.10/install.sh -o "$installer" || ! env UV_INSTALL_DIR="$managed" UV_NO_MODIFY_PATH=1 sh "$installer"; then
            rm -f "$installer"
            adwiser_fail "Could not install uv."
        fi
        rm -f "$installer"
    fi
    "$uv" python install 3.12 --no-bin
    p="$("$uv" python find --managed-python 3.12)"
    adwiser_python_ok "$p" || adwiser_fail "Managed Python 3.12 failed verification."
    export PYTHON_BIN="$p"
    export PATH="$(dirname "$p"):$PATH"
    hash -r
}

# Check Node.js and npm.
adwiser_node_ok() {

    command -v node >/dev/null 2>&1 &&
        command -v npm >/dev/null 2>&1 &&
        node -e '
process.exit(
    Number(process.versions.node.split(".")[0]) >= 24
    ? 0 : 1
)
' >/dev/null 2>&1 &&
        npm --version >/dev/null 2>&1
}

# Use existing Node.js or ADWISER-managed Node.js.
adwiser_use_node() {

    if adwiser_node_ok; then
        return 0
    fi

    export PATH="$HOME/.local/share/adwiser/node24/bin:$PATH"

    hash -r

    adwiser_node_ok
}

# Install Node.js 24 LTS locally for the current user.
adwiser_install_node() (

    set -Eeuo pipefail

    local parent="$HOME/.local/share/adwiser"
    local destination="$parent/node24"
    local arch
    local archive
    local checksum
    local version
    local temp_dir

    adwiser_approve "Download and install Node.js 24 LTS."

    case "$(uname -m)" in
        x86_64)  arch="x64" ;;
        aarch64) arch="arm64" ;;
        *) adwiser_fail "Unsupported Node.js architecture." ;;
    esac

    if [[ -e "$destination" ]]; then
        adwiser_fail "Existing managed Node.js installation is invalid."
    fi

    mkdir -p "$parent"

    temp_dir="$(mktemp -d "$parent/.node-install.XXXXXX")"

    trap 'rm -rf -- "$temp_dir"' EXIT

    cd "$temp_dir"

    echo "Retrieving Node.js release information..."

    curl -fsSL --retry 3 \
        https://nodejs.org/dist/latest-v24.x/SHASUMS256.txt \
        -o SHASUMS256.txt

    read -r checksum archive < <(
        awk -v arch="$arch" '
            $2 ~ ("^node-v24\\.[0-9]+\\.[0-9]+-linux-" arch "\\.tar\\.xz$") {
                print $1, $2
                exit
            }
        ' SHASUMS256.txt
    )

    [[ "$checksum" =~ ^[a-fA-F0-9]{64}$ ]] ||
        adwiser_fail "Invalid Node.js release checksum."

    version="${archive#node-}"
    version="${version%-linux-${arch}.tar.xz}"

    echo "Downloading Node.js $version..."

    curl -fsSL --retry 3 \
        "https://nodejs.org/dist/$version/$archive" \
        -o "$archive"

    echo "Verifying download checksum..."

    printf '%s  %s\n' "$checksum" "$archive" |
        sha256sum -c -

    mkdir extracted

    tar -xJf "$archive" \
        -C extracted \
        --strip-components=1

    mv extracted "$destination"

    "$destination/bin/node" --version

    echo "Node.js installed successfully."

)

# Install and configure local Docker Engine.
adwiser_prepare_docker() {

    if ! command -v docker >/dev/null 2>&1; then

        adwiser_apt_install docker.io

    fi

    # These installers expect a local Docker Engine.
    if [[ -n "${DOCKER_HOST:-}" &&
          "$DOCKER_HOST" != "unix:///var/run/docker.sock" ]]; then

        adwiser_fail "Remote Docker endpoint detected."

    fi

    if [[ "$(docker context show)" != "default" ||
          "$(docker context inspect default --format '{{.Endpoints.docker.Host}}')" != "unix:///var/run/docker.sock" ]]; then
        adwiser_fail "Select the local default Docker context."
    fi

    if timeout 15s docker info >/dev/null 2>&1; then

        echo "Docker is installed and accessible."
        return 0

    fi

    # Start Docker if its service is stopped.
    if ! systemctl is-active --quiet docker; then

        adwiser_approve "Start the local Docker service."

        sudo systemctl enable --now docker

    fi

    if timeout 15s docker info >/dev/null 2>&1; then

        echo "Docker is accessible."
        return 0

    fi

    # Confirm Docker works with administrator privileges.
    if ! sudo timeout 15s docker \
        --host unix:///var/run/docker.sock \
        info >/dev/null 2>&1; then

        adwiser_fail "Docker daemon is unavailable. Check systemctl status docker."

    fi

    local current_user
    current_user="$(id -un)"

    getent group docker >/dev/null ||
        adwiser_fail "Docker group does not exist."

    if [[ "$(stat -c '%G' /var/run/docker.sock)" != "docker" ]]; then
        adwiser_fail "Unexpected Docker socket permissions."
    fi

    # Add user only if not already a group member.
    if ! id -nG "$current_user" |
        tr ' ' '\n' |
        grep -qx docker; then

        if [[ "${ADWISER_ALLOW_DOCKER_GROUP:-0}" != 1 ]]; then
            adwiser_fail "Docker group access is root-equivalent. Re-run with ADWISER_ALLOW_DOCKER_GROUP=1 to authorize adding your user."
        fi

        sudo usermod -aG docker "$current_user"

    fi

    echo
    echo "Docker permissions require a new login session."
    echo "Execute:"
    echo
    echo "    newgrp docker"
    echo "    bash install.sh"
    echo
    echo "Alternatively, log out and log back in."

    exit 1
}

# Main prerequisite function.
adwiser_prerequisites() {

    local role="${1:-}"
    local packages=()

    if [[ "$EUID" -eq 0 ]]; then
        adwiser_fail "Run install.sh as a normal user, not with sudo."
    fi

    case "$role" in
        generator|ingestion|backend|dashboard) ;;
        *) adwiser_fail "Invalid repository role: $role" ;;
    esac

    echo
    echo "======================================"
    echo " ADWISER System Prerequisites"
    echo " Repository: $role"
    echo "======================================"

    # Common prerequisites.
    command -v git >/dev/null 2>&1 ||
        packages+=(git)

    command -v flock >/dev/null 2>&1 ||
        packages+=(util-linux)

    adwiser_ubuntu_ok || adwiser_fail "This installer targets Ubuntu."

    # Download and TLS tools, also needed for managed Python.
    command -v curl >/dev/null 2>&1 || packages+=(curl)
    if ! dpkg-query -W -f='${Status}' ca-certificates 2>/dev/null | grep -q 'install ok installed'; then
        packages+=(ca-certificates)
    fi

    # Node.js extraction dependency.
    if [[ "$role" == "dashboard" ]]; then

        if ! adwiser_use_node; then

            command -v xz >/dev/null 2>&1 ||
                packages+=(xz-utils)

        fi

    fi

    # Install missing system dependencies.
    if (( ${#packages[@]} > 0 )); then

        adwiser_apt_install "${packages[@]}"

    else

        echo "Required system packages already available."

    fi

    # Verify Python.
    if [[ "$role" != "dashboard" ]]; then

        adwiser_prepare_python
        "$PYTHON_BIN" --version
        # Do not silently reuse a virtualenv from a different Python release.
        if [[ -d .venv ]] && ! adwiser_python_ok .venv/bin/python; then
            adwiser_fail "Existing .venv is incompatible; stop the service, rename .venv, then rerun install.sh."
        fi

    fi

    # Docker is required by ingestion and backend.
    if [[ "$role" == "ingestion" ||
          "$role" == "backend" ]]; then

        adwiser_prepare_docker

        docker --version

    fi

    # Node.js is required by dashboard.
    if [[ "$role" == "dashboard" ]]; then

        if ! adwiser_use_node; then

            adwiser_install_node

            adwiser_use_node ||
                adwiser_fail "Node.js installation verification failed."

        fi

        echo "Node.js: $(node --version)"
        echo "npm: $(npm --version)"

    fi

    echo
    echo "All system prerequisites verified."
    echo "======================================"
    echo
}
