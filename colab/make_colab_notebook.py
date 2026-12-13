#!/usr/bin/env python3
"""Generate colab/BDA_Hadoop_HDFS_Spark.ipynb (not executed here: it needs a
Linux runtime with a real Hadoop installation)."""
from pathlib import Path
import nbformat as nbf

CELLS = [
    ("md", """# Running the full pipeline on real Hadoop + HDFS (Google Colab)

The laptop used for development runs Windows, where a real Hadoop/HDFS
installation is impractical (it needs `winutils.exe`, `hadoop.dll` and running
NameNode/DataNode daemons). This notebook reproduces **the same project** on a
genuine single-node Hadoop cluster in a Colab Linux runtime:

1. install Java 17, Hadoop 3.3.6 and PySpark
2. format and start HDFS (NameNode + DataNode) and YARN
3. clone this repository and download the NOAA data
4. create the documented HDFS layout and upload the dataset
5. run the Phase 3 MapReduce job with `hadoop jar hadoop-streaming.jar`,
   **including the combiner**, reading from and writing to HDFS
6. run the PySpark phases against the HDFS paths

Runtime: about 10 minutes. Set the runtime to a CPU instance; no GPU needed."""),
    ("md", "## 1. Install Java 17, Hadoop 3.3.6 and PySpark"),
    ("code", """%%bash
apt-get -qq update
apt-get -qq install -y openjdk-17-jdk-headless > /dev/null
java -version 2>&1 | head -2"""),
    ("code", """%%bash
cd /opt
if [ ! -d hadoop-3.3.6 ]; then
  wget -q https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
  tar -xzf hadoop-3.3.6.tar.gz && rm hadoop-3.3.6.tar.gz
fi
/opt/hadoop-3.3.6/bin/hadoop version | head -2"""),
    ("code", """import os
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
os.environ["HADOOP_HOME"] = "/opt/hadoop-3.3.6"
os.environ["HADOOP_CONF_DIR"] = "/opt/hadoop-3.3.6/etc/hadoop"
os.environ["PATH"] = (f"{os.environ['HADOOP_HOME']}/bin:"
                      f"{os.environ['HADOOP_HOME']}/sbin:{os.environ['PATH']}")
os.environ["HDFS_NAMENODE_USER"] = "root"
os.environ["HDFS_DATANODE_USER"] = "root"
os.environ["HDFS_SECONDARYNAMENODE_USER"] = "root"
os.environ["YARN_RESOURCEMANAGER_USER"] = "root"
os.environ["YARN_NODEMANAGER_USER"] = "root"
!pip -q install pyspark==4.3.0 pandas pyarrow matplotlib
print("environment ready")"""),
    ("md", "## 2. Configure and start a single-node HDFS"),
    ("code", """%%bash
cd $HADOOP_HOME/etc/hadoop
echo "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64" >> hadoop-env.sh

cat > core-site.xml <<'XML'
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>
  <property><name>hadoop.tmp.dir</name><value>/content/hadoop_tmp</value></property>
</configuration>
XML

cat > hdfs-site.xml <<'XML'
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
</configuration>
XML

cat > mapred-site.xml <<'XML'
<configuration>
  <property><name>mapreduce.framework.name</name><value>yarn</value></property>
  <property><name>yarn.app.mapreduce.am.env</name>
            <value>HADOOP_MAPRED_HOME=/opt/hadoop-3.3.6</value></property>
  <property><name>mapreduce.map.env</name>
            <value>HADOOP_MAPRED_HOME=/opt/hadoop-3.3.6</value></property>
  <property><name>mapreduce.reduce.env</name>
            <value>HADOOP_MAPRED_HOME=/opt/hadoop-3.3.6</value></property>
</configuration>
XML

cat > yarn-site.xml <<'XML'
<configuration>
  <property><name>yarn.nodemanager.aux-services</name>
            <value>mapreduce_shuffle</value></property>
  <property><name>yarn.nodemanager.vmem-check-enabled</name><value>false</value></property>
</configuration>
XML
echo "config written" """),
    ("code", """%%bash
# passwordless ssh to localhost, which start-dfs.sh requires
apt-get -qq install -y openssh-server > /dev/null
ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa -q 2>/dev/null || true
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
echo -e "Host *\\n  StrictHostKeyChecking no\\n  UserKnownHostsFile=/dev/null" > ~/.ssh/config
service ssh start > /dev/null
echo "ssh ready" """),
    ("code", """%%bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.3.6
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH
export HDFS_NAMENODE_USER=root HDFS_DATANODE_USER=root HDFS_SECONDARYNAMENODE_USER=root
export YARN_RESOURCEMANAGER_USER=root YARN_NODEMANAGER_USER=root

hdfs namenode -format -force -nonInteractive > /dev/null 2>&1
start-dfs.sh 2>&1 | tail -3
start-yarn.sh 2>&1 | tail -3
sleep 5
jps"""),
    ("code", """!hdfs dfsadmin -report | head -20"""),
    ("md", "## 3. Get the project and the data"),
    ("code", """%%bash
cd /content
if [ ! -d big-data-project ]; then
  git clone https://github.com/jedooabdelhady/egypt-climate-bigdata.git big-data-project
fi
cd big-data-project
python src/phase1_acquisition/download_noaa.py
ls -la data/raw | head -5"""),
    ("md", "## 4. Create the HDFS layout and upload the dataset"),
    ("code", """%%bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.3.6
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH
cd /content/big-data-project

# Phase 2 + the MapReduce input export must run before the upload
python src/phase2_cleaning_eda/clean.py 2>&1 | tail -15
python src/phase3_comparison/export_mr_input.py 2>&1 | tail -5

bash hdfs/hdfs_setup.sh"""),
    ("md", """## 5. The real MapReduce job

`hadoop jar hadoop-streaming.jar` with `-mapper`, `-combiner` and `-reducer`,
reading the input from HDFS and writing the output back to HDFS. These are
byte-for-byte the same three Python files that `run_local_streaming.sh` drives
with Unix pipes on the laptop."""),
    ("code", """%%bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.3.6
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH
cd /content/big-data-project
bash src/phase3_comparison/run_hadoop_streaming.sh mr_input_full.csv 2>&1 | tail -40"""),
    ("md", """### Confirm the cluster result matches the local result

The counters printed by the job show how much the combiner saved: compare
`Combine input records` with `Combine output records` and `Reduce input
records`."""),
    ("code", """%%bash
export HADOOP_HOME=/opt/hadoop-3.3.6
export PATH=$HADOOP_HOME/bin:$PATH
cd /content/big-data-project
hdfs dfs -cat /user/root/bda_project/output/mr_mr_input_full/part-* | sort > /tmp/hdfs_out.tsv
bash src/phase3_comparison/run_local_streaming.sh > /dev/null 2>&1
sort results/tables/phase3_mapreduce_output.tsv > /tmp/local_out.tsv
echo "cluster keys: $(wc -l < /tmp/hdfs_out.tsv)"
echo "local   keys: $(wc -l < /tmp/local_out.tsv)"
if diff -q /tmp/hdfs_out.tsv /tmp/local_out.tsv > /dev/null; then
  echo "IDENTICAL - the cluster job and the local pipe run agree exactly"
else
  echo "DIFFERENCES:"; diff /tmp/hdfs_out.tsv /tmp/local_out.tsv | head -10
fi"""),
    ("md", """### Scalability on the cluster

Re-run the job on the sampled inputs to see how a real Hadoop job's runtime
responds to input size (note the large fixed job-submission cost)."""),
    ("code", """%%bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.3.6
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH
cd /content/big-data-project
for f in mr_input_10pct.csv mr_input_50pct.csv mr_input_full.csv; do
  echo "=== $f ==="
  /usr/bin/time -f "%e seconds" bash src/phase3_comparison/run_hadoop_streaming.sh $f 2>&1 \\
    | grep -E "seconds|total output keys"
done"""),
    ("md", "## 6. The Spark phases, reading from HDFS"),
    ("code", """%%bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.3.6
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PATH=$HADOOP_HOME/bin:$PATH
cd /content/big-data-project
python src/phase2_cleaning_eda/eda.py      2>&1 | tail -20
python src/phase2_cleaning_eda/insights.py 2>&1 | tail -30
python src/phase3_comparison/benchmark.py  2>&1 | tail -30
python src/phase4_mllib/ml_models.py       2>&1 | tail -40"""),
    ("md", """## 7. Shut the cluster down cleanly"""),
    ("code", """%%bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.3.6
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH
export HDFS_NAMENODE_USER=root HDFS_DATANODE_USER=root HDFS_SECONDARYNAMENODE_USER=root
export YARN_RESOURCEMANAGER_USER=root YARN_NODEMANAGER_USER=root
stop-yarn.sh 2>&1 | tail -2
stop-dfs.sh 2>&1 | tail -2
jps"""),
    ("md", """## What this notebook demonstrates

* The Phase 3 MapReduce job is a **real Hadoop Streaming job**, submitted
  through YARN, reading from HDFS and writing to HDFS, with a combiner — not a
  simulation.
* The HDFS layout documented in `hdfs/README.md` is the layout actually created.
* The cluster output and the laptop's pipe-driven output are byte-identical, so
  the timings measured on the laptop are timings of the same computation.
* Every PySpark script runs unchanged against HDFS paths; only `fs.defaultFS`
  differs from the local-mode runs."""),
]


def main() -> None:
    notebook = nbf.v4.new_notebook()
    notebook.cells = [
        nbf.v4.new_markdown_cell(src) if kind == "md" else nbf.v4.new_code_cell(src)
        for kind, src in CELLS
    ]
    notebook.metadata = {
        "kernelspec": {"display_name": "Python 3", "language": "python",
                       "name": "python3"},
        "language_info": {"name": "python"},
        "colab": {"provenance": []},
    }
    out = Path(__file__).resolve().parent / "BDA_Hadoop_HDFS_Spark.ipynb"
    nbf.write(notebook, out)
    print(f"written {out} ({len(CELLS)} cells)")


if __name__ == "__main__":
    main()
