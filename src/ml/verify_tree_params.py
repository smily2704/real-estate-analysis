import os
import sys
from pathlib import Path

PROJECT_ROOT = Path("E:/Big Data Project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

os.environ["HADOOP_HOME"] = "E:\\hadoop"
os.environ["PATH"] = "E:\\hadoop\\bin;E:\\Java\\jdk-17\\bin;" + os.environ.get("PATH", "")

from src.ml.model_utils import get_spark_session
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor, DecisionTreeRegressor

spark = get_spark_session(app_name="ParamCheck")
try:
    dt = DecisionTreeRegressor()
    rf = RandomForestRegressor()
    gbt = GBTRegressor()

    print(f"DecisionTree params: maxBins={dt.hasParam('maxBins')}, maxDepth={dt.hasParam('maxDepth')}, minInstancesPerNode={dt.hasParam('minInstancesPerNode')}")
    print(f"RandomForest params: maxBins={rf.hasParam('maxBins')}, numTrees={rf.hasParam('numTrees')}, maxDepth={rf.hasParam('maxDepth')}, subsamplingRate={rf.hasParam('subsamplingRate')}")
    print(f"GBT params: maxBins={gbt.hasParam('maxBins')}, maxIter={gbt.hasParam('maxIter')}, maxDepth={gbt.hasParam('maxDepth')}, stepSize={gbt.hasParam('stepSize')}, subsamplingRate={gbt.hasParam('subsamplingRate')}")
finally:
    spark.stop()
