# Submit chương trình đếm HCMUS lên Spark Standalone cluster (client deploy mode:
# Driver chạy trong tiến trình spark-submit, 2 Executor chạy trên 2 Worker).
param([string[]]$ExtraArgs = @())
. "$PSScriptRoot\env.ps1"
Set-Location $LAB
spark-submit `
    --master spark://127.0.0.1:7077 `
    --deploy-mode client `
    --properties-file "$LAB\cluster\spark-defaults.conf" `
    src\hcmus_count.py --input "$LAB\datasets" --output "$LAB\outputs\cluster_result" @ExtraArgs
