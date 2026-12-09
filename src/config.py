"""Configuration commune (reprend l'en-tête des TP2 / TP5 / TP6)."""
import os
import sys

# --- Environnement (TP1 / TP2) ---
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
sys.stdout.reconfigure(encoding="utf-8")   # accents corrects dans la console Windows

# Spark 4.2 exige Java 17+ : on force le JDK 17 s'il est présent
JDK17 = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot"
if os.path.isdir(JDK17):
    os.environ["JAVA_HOME"] = JDK17
    os.environ["PATH"] = os.path.join(JDK17, "bin") + os.pathsep + os.environ["PATH"]

# winutils (TP1 étape 4 / TP6) : adapter si besoin
HADOOP_HOME = os.environ.get("HADOOP_HOME", r"C:\winutils")
os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["PATH"] += os.pathsep + os.path.join(HADOOP_HOME, "bin")

# --- Connexion MySQL (TP5) ---
JAR = "C:/spark/spark-4.2.0-bin-hadoop3/jars/mysql-connector-j-26.10.0.jar"
jdbc_url = ("jdbc:mysql://localhost:3306/gestion_factures"
            "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC")
connection_props = {
    "user": "root",
    "password": "",  # mot de passe XAMPP par défaut
    "driver": "com.mysql.cj.jdbc.Driver",
}

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(RACINE, "data")

TABLES = ["fournisseur", "acteur", "facture", "historique_statut", "paiement"]


def creer_session(app_name, master="local[1,4]"):
    # local[1] + faulthandler : configuration du TP3 (Ex6) / TP5.
    # « ,4 » = jusqu'à 4 tentatives par tâche (reprise des tâches, Support2 p.56) :
    # sous Windows le worker Python s'arrête parfois au démarrage (Connection reset).
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder
             .appName(app_name)
             .master(master)
             .config("spark.pyspark.python", sys.executable)          # même Python driver/workers
             .config("spark.pyspark.driver.python", sys.executable)
             .config("spark.python.worker.faulthandler.enabled", "true")
             .config("spark.driver.extraClassPath", JAR)
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def lire_table(spark, table):
    """Lecture d'une table MySQL dans un DataFrame (TP5 - spark.read.jdbc)."""
    return spark.read.jdbc(url=jdbc_url, table=table, properties=connection_props)
