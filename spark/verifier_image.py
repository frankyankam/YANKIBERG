import sys

import pandas
import pyarrow
import pyspark
import google.protobuf

print("Python :", sys.version.split()[0])
print("PySpark :", pyspark.__version__)
print("pandas :", pandas.__version__)
print("pyarrow :", pyarrow.__version__)
print("protobuf :", google.protobuf.__version__)