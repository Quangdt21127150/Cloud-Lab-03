# Dừng các tiến trình Master/Worker do start-cluster.ps1 khởi động (theo PID đã lưu).
. "$PSScriptRoot\env.ps1"
$f = "$LAB\cluster\logs\pids.txt"
if (-not (Test-Path $f)) { "Không tìm thấy $f"; return }
foreach ($id in (Get-Content $f) -split ",") {
    # spark-class.cmd sinh ra tiến trình java con -> dừng cả cây tiến trình
    taskkill /PID $id /T /F 2>$null | Out-Null
    "Đã dừng PID $id"
}
Remove-Item $f
