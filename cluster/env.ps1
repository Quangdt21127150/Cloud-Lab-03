# Biến môi trường dùng chung cho Spark trên Windows (dot-source: . .\cluster\env.ps1)
$env:JAVA_HOME             = "C:\Program Files\Java\jdk-21"
$env:SPARK_HOME            = "D:\spark"
$env:HADOOP_HOME           = "D:\hadoop"          # chứa bin\winutils.exe, bin\hadoop.dll
$env:PYSPARK_PYTHON        = "C:\Users\Admin\miniconda3\envs\spark-lab03\python.exe"
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:SPARK_LOCAL_IP        = "127.0.0.1"
$env:SPARK_LOCAL_HOSTNAME  = "localhost"
$env:PYTHONIOENCODING      = "utf-8"
if ($env:Path -notlike "*D:\spark\bin*") { $env:Path = "D:\spark\bin;D:\hadoop\bin;$env:JAVA_HOME\bin;$env:Path" }

# Thư mục dự án truy cập qua đường dẫn ASCII (junction D:\lab03) để tránh lỗi
# khi Spark/Hadoop xử lý ký tự tiếng Việt và khoảng trắng trong "D:\Cao học\...\DVĐM\Lab03".
$global:LAB = "D:\lab03"
