#!/bin/zsh
#
# This script runs on your Mac (Zsh) to install Apache Spark in parallel
# on a list of remote VMs.
#
# PREREQUISITES:
# 1. You MUST have passwordless SSH access (key-based auth) set up for all VMs.
# 2. Java 11 and wget must already be installed on the VMs (requires sudo once, outside this script).
#

# --- Configuration ---

# 1. !! REQUIRED: Update this list with your 10 VMs (user@host)
# Example: "admin@10.0.1.1", "sai@node1.internal"
readonly VMS=("${(@f)$(cat hosts.txt)}")

# 2. Spark Configuration
readonly SPARK_VERSION="3.5.1"
readonly HADOOP_VERSION="3"
# Install Spark into the user's home to avoid sudo requirements
readonly INSTALL_DIR="${HOME}/spark"

# --- End of Configuration ---

# This function defines the set of commands to be run on each remote VM.
run_remote_install() {
    local vm_host=$1
    local spark_ver=$SPARK_VERSION
    local hadoop_ver=$HADOOP_VERSION
    local install_dir=$INSTALL_DIR

    echo "--- [STARTING] $vm_host ---"

    # The ONLY change is -T (no TTY) has been changed to -tt (force TTY)
    ssh -tt "$vm_host" <<'EOF'
        # This script block runs on the REMOTE VM (e.g., in Bash)
        set -e # Exit immediately if any command fails

        # --- Remote Variables (must be redefined here) ---
        SPARK_VER="3.5.1"
        HADOOP_VER="3"
        INSTALL_DIR="$HOME/spark"
        
        SPARK_FILENAME="spark-${SPARK_VER}-bin-hadoop${HADOOP_VER}"
        SPARK_TGZ="${SPARK_FILENAME}.tgz"
        SPARK_URL="https://archive.apache.org/dist/spark/spark-${SPARK_VER}/${SPARK_TGZ}"

        echo "($HOSTNAME) 1. Checking Java and wget (no sudo path)..."
        if ! command -v java >/dev/null 2>&1; then
            echo "($HOSTNAME) ERROR: Java is not installed. Please install OpenJDK 11 manually (sudo required) and rerun." >&2
            exit 1
        fi
        if ! command -v wget >/dev/null 2>&1; then
            echo "($HOSTNAME) ERROR: wget is not installed. Please install wget manually (sudo required) and rerun." >&2
            exit 1
        fi

        echo "($HOSTNAME) 2. Checking for existing Spark installation..."
        if [ -d "$INSTALL_DIR" ]; then
            echo "($HOSTNAME) Spark directory $INSTALL_DIR already exists. Skipping install."
        else
            echo "($HOSTNAME) 3. Downloading Spark $SPARK_VER (with retry logic)..."
            cd /tmp
            if [ ! -f "$SPARK_TGZ" ]; then
                # Retry logic: up to 3 attempts with exponential backoff
                ATTEMPT=1
                MAX_ATTEMPTS=3
                while [ $ATTEMPT -le $MAX_ATTEMPTS ]; do
                    echo "($HOSTNAME) Download attempt $ATTEMPT of $MAX_ATTEMPTS..."
                    if wget -T 60 --tries=2 "$SPARK_URL" 2>&1 | grep -v "^--" | grep -v "^Length\|^Saving\|^100%"; then
                        # Check if file was downloaded successfully
                        if [ -f "$SPARK_TGZ" ] && tar -tzf "$SPARK_TGZ" > /dev/null 2>&1; then
                            echo "($HOSTNAME) Download successful and file is valid."
                            break
                        else
                            echo "($HOSTNAME) Downloaded file is corrupted. Retrying..."
                            rm -f "$SPARK_TGZ"
                            ATTEMPT=$((ATTEMPT + 1))
                            if [ $ATTEMPT -le $MAX_ATTEMPTS ]; then
                                WAIT_TIME=$((ATTEMPT * 5))
                                echo "($HOSTNAME) Waiting ${WAIT_TIME}s before retry..."
                                sleep $WAIT_TIME
                            fi
                        fi
                    else
                        echo "($HOSTNAME) Download failed. Retrying..."
                        rm -f "$SPARK_TGZ"
                        ATTEMPT=$((ATTEMPT + 1))
                        if [ $ATTEMPT -le $MAX_ATTEMPTS ]; then
                            WAIT_TIME=$((ATTEMPT * 5))
                            echo "($HOSTNAME) Waiting ${WAIT_TIME}s before retry..."
                            sleep $WAIT_TIME
                        fi
                    fi
                done
                
                if [ ! -f "$SPARK_TGZ" ]; then
                    echo "($HOSTNAME) ERROR: Failed to download Spark after $MAX_ATTEMPTS attempts." >&2
                    exit 1
                fi
            fi

            echo "($HOSTNAME) 4. Extracting Spark to $INSTALL_DIR..."
            mkdir -p "$INSTALL_DIR"
            tar -xzf "$SPARK_TGZ" -C "$INSTALL_DIR" --strip-components=1
            rm "$SPARK_TGZ" # Clean up tarball
        fi

        echo "($HOSTNAME) 5. Verifying installation..."
        
        # We must call the binary by its full path since the new profile
        # script hasn't been sourced by this non-login shell.
        VERIFY_CMD="$INSTALL_DIR/bin/spark-submit"
        
        if [ -x "$VERIFY_CMD" ]; then
            echo "($HOSTNAME) Verification output (spark-submit --version):"
            # The '2>&1' redirects stderr to stdout to capture the version info
            "$VERIFY_CMD" --version 2>&1 
            echo "($HOSTNAME) SUCCESS: Spark is installed and executable."
        else
            echo "($HOSTNAME) FAILURE: $VERIFY_CMD was not found or is not executable."
            exit 1
        fi
EOF

    # Capture the exit code of the remote ssh command
    local exit_code=$?
    if [ $exit_code -eq 0 ]; then
        echo "--- [SUCCESS] $vm_host ---"
    else
        echo "--- [FAILURE] $vm_host (Exit Code: $exit_code) ---"
    fi
}

# --- Main Execution ---

echo "Starting parallel Spark installation on ${#VMS[@]} VMs..."
echo "Spark Version: $SPARK_VERSION"
echo "Target Directory: $INSTALL_DIR"
echo "--------------------------------------------------------"

# Loop through all VMs and launch the installation function in the background
for vm in "${VMS[@]}"; do
    run_remote_install "$vm" &
done

# 'wait' tells the script to pause here until ALL background
# jobs (launched with '&') have finished.
echo "Waiting for all remote installations to complete..."
wait

echo "--------------------------------------------------------"
echo "All parallel installations are complete."