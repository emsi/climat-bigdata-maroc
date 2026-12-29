"""Session Spark commune, dimensionnée par SPARK_COEURS et SPARK_MEMOIRE."""
import os

from pyspark.sql import SparkSession

from commun import charger_config


def ouvrir(nom, catalogue=None):
    """catalogue : None (lecture de fichiers), "local" (banc d'essai) ou "hive" (tables partagées).

    Le catalogue local n'accepte qu'une session à la fois ; "hive" demande
    docker compose --profile hive up -d."""
    config = charger_config()
    memoire = os.environ.get("SPARK_MEMOIRE", "1536m")
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", f"--driver-memory {memoire} --conf spark.driver.extraJavaOptions="
                          "-Dderby.stream.error.file=/travail/derby.log pyspark-shell")
    session = (
        SparkSession.builder.appName(nom)
        .master(f"local[{os.environ.get('SPARK_COEURS', '2')}]")
        .config("spark.hadoop.fs.defaultFS", config["hdfs"])
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.local.dir", "/travail/tmp")
        .config("spark.sql.warehouse.dir", f"{config['hdfs']}{config['racine_hdfs']}/entrepot")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if catalogue == "local":
        session = session.config("spark.hadoop.javax.jdo.option.ConnectionURL",
                                 "jdbc:derby:;databaseName=/travail/catalogue;create=true")
    elif catalogue == "hive":
        session = session.config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
    elif catalogue is not None:
        raise ValueError(f"catalogue inconnu : {catalogue}")
    if catalogue:
        session = session.enableHiveSupport()
    spark = session.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
