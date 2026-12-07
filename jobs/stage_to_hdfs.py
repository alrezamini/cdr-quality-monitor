import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("StageInputToHDFS").getOrCreate()
jvm = spark._jvm
conf = spark._jsc.hadoopConfiguration()
hdfs_url = os.environ["HDFS_URL"]
lab_dir = os.environ["HDFS_LAB_DIR"]
dataset = os.environ["DATASET"]

fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(hdfs_url), conf)
target_dir = jvm.org.apache.hadoop.fs.Path(f"{hdfs_url}{lab_dir}/input/{dataset}")
fs.mkdirs(target_dir)

for fname in ["cdr.jsonl.gz", "cell_inventory.csv"]:
    src = jvm.org.apache.hadoop.fs.Path(f"file:///local_data/{fname}")
    dst = jvm.org.apache.hadoop.fs.Path(f"{hdfs_url}{lab_dir}/input/{dataset}/{fname}")
    fs.copyFromLocalFile(False, True, src, dst)
    print(f"Staged {fname} -> {dst}")

spark.stop()
