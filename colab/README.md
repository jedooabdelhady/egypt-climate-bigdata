# Running on a real Hadoop cluster

`BDA_Hadoop_HDFS_Spark.ipynb` installs Hadoop 3.3.6 and Spark in a Google Colab
Linux runtime, formats a single-node HDFS, starts the NameNode, DataNode and
YARN, and runs this project's pipeline against it — including the Phase 3
MapReduce job submitted with `hadoop jar hadoop-streaming.jar … -combiner …`.

**Why it exists.** Development happened on Windows, where a real Hadoop
installation needs `winutils.exe`, `hadoop.dll` and running daemons, none of
which is practical on a student laptop. Rather than skip HDFS, the project
keeps every Hadoop-facing script cluster-ready and runs them here.

**To use it:** open the notebook in Google Colab
(File → Upload notebook), set the runtime to CPU, and run all cells. It takes
about 10 minutes end to end.

The notebook also verifies that the cluster's MapReduce output is
**byte-identical** to the output of `run_local_streaming.sh` on the laptop, so
the two runs are confirmed to be the same computation.
