# Khởi động Spark Standalone cluster cục bộ trên Windows: 1 Master + N Worker.
# Trên Windows không dùng được sbin/start-*.sh, nên gọi trực tiếp các lớp Master/Worker qua spark-class.
#   Master : spark://127.0.0.1:7077, Web UI http://127.0.0.1:8080
#   Worker i: Web UI http://127.0.0.1:808(i), mỗi worker có $Cores core và $Memory RAM
param(
    [int]$Workers = 2,
    [int]$Cores   = 4,
    [string]$Memory = "3g"
)
. "$PSScriptRoot\env.ps1"
$logs = "$LAB\cluster\logs"
$env:SPARK_LOCAL_DIRS = "$LAB\cluster\tmp"      # thư mục tạm của Worker/Executor
New-Item -ItemType Directory -Force $env:SPARK_LOCAL_DIRS | Out-Null
New-Item -ItemType Directory -Force $logs | Out-Null

$master = Start-Process -FilePath "$env:SPARK_HOME\bin\spark-class.cmd" `
    -ArgumentList "org.apache.spark.deploy.master.Master --host 127.0.0.1 --port 7077 --webui-port 8080" `
    -RedirectStandardOutput "$logs\master.out" -RedirectStandardError "$logs\master.log" `
    -WindowStyle Hidden -PassThru
"Master  PID=$($master.Id)  spark://127.0.0.1:7077  UI http://127.0.0.1:8080"
Start-Sleep -Seconds 8

$pids = @($master.Id)
for ($i = 1; $i -le $Workers; $i++) {
    $dir = "$LAB\cluster\work\worker$i"
    New-Item -ItemType Directory -Force $dir | Out-Null
    $w = Start-Process -FilePath "$env:SPARK_HOME\bin\spark-class.cmd" `
        -ArgumentList "org.apache.spark.deploy.worker.Worker spark://127.0.0.1:7077 --host 127.0.0.1 --cores $Cores --memory $Memory --webui-port $(8080 + $i) --work-dir $dir" `
        -RedirectStandardOutput "$logs\worker$i.out" -RedirectStandardError "$logs\worker$i.log" `
        -WindowStyle Hidden -PassThru
    "Worker$i PID=$($w.Id)  cores=$Cores memory=$Memory  UI http://127.0.0.1:$(8080 + $i)"
    $pids += $w.Id
}
$pids -join "," | Set-Content "$logs\pids.txt"
Start-Sleep -Seconds 10
$state = Invoke-RestMethod http://127.0.0.1:8080/json/
"Master status=$($state.status) aliveworkers=$($state.aliveworkers) cores=$($state.cores) memory=$($state.memory)MB"

