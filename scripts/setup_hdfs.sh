#!/bin/bash

# HDFS Setup Script
# Downloads and configures Hadoop on all cluster nodes

HADOOP_VERSION="3.3.6"
HADOOP_TAR="hadoop-${HADOOP_VERSION}.tar.gz"
HADOOP_URL="https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/${HADOOP_TAR}"
INSTALL_DIR="/home/saik2/hadoop"
JAVA_HOME="/usr/lib/jvm/java-17-openjdk-17.0.17.0.10-1.el9.x86_64" # Correct path from VM check

# Hosts
NAMENODE="fa25-cs425-0201.cs.illinois.edu"
DATANODES=$(cat hosts.txt)

echo "=== Setting up HDFS Cluster ==="

# Function to setup Hadoop on a single node
setup_node() {
    local host=$1
    echo "Setting up $host..."
    
    ssh saik2@$host << EOF
        # Download Hadoop if not exists
        if [ ! -d "${INSTALL_DIR}" ]; then
            echo "Downloading Hadoop..."
            wget -q ${HADOOP_URL}
            tar -xzf ${HADOOP_TAR}
            mv hadoop-${HADOOP_VERSION} ${INSTALL_DIR}
            rm ${HADOOP_TAR}
        fi
        
        # Configure env vars
        echo "export JAVA_HOME=${JAVA_HOME}" >> ${INSTALL_DIR}/etc/hadoop/hadoop-env.sh
        
        # Configure core-site.xml
        cat > ${INSTALL_DIR}/etc/hadoop/core-site.xml << XML
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://${NAMENODE}:9000</value>
    </property>
</configuration>
XML

        # Configure hdfs-site.xml
        cat > ${INSTALL_DIR}/etc/hadoop/hdfs-site.xml << XML
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>1</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file://${INSTALL_DIR}/data/namenode</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file://${INSTALL_DIR}/data/datanode</value>
    </property>
</configuration>
XML

        # Configure workers (datanodes)
        echo "${DATANODES}" > ${INSTALL_DIR}/etc/hadoop/workers
        
        # Create data directories
        mkdir -p ${INSTALL_DIR}/data/namenode
        mkdir -p ${INSTALL_DIR}/data/datanode
EOF
}

# Setup all nodes
while read -r host; do
    setup_node $host &
done < hosts.txt

wait
echo "✓ Hadoop installed and configured on all nodes"

# Format NameNode (only on introducer)
echo "Formatting NameNode..."
ssh saik2@$NAMENODE "${INSTALL_DIR}/bin/hdfs namenode -format -force"

echo "=== HDFS Setup Complete ==="
echo "To start HDFS: ${INSTALL_DIR}/sbin/start-dfs.sh"
echo "To stop HDFS: ${INSTALL_DIR}/sbin/stop-dfs.sh"
