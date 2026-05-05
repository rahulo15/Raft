# cluster5.ps1 - The 5-Node Quorum Test

Write-Host "Booting 5-Node Raft Cluster..."

Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go types.go 1111 2222 3333 4444 5555`""
Start-Sleep -Milliseconds 300 

Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go types.go 2222 1111 3333 4444 5555`""
Start-Sleep -Milliseconds 300 

Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go types.go 3333 1111 2222 4444 5555`""
Start-Sleep -Milliseconds 300 

Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go types.go 4444 1111 2222 3333 5555`""
Start-Sleep -Milliseconds 300 

Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go types.go 5555 1111 2222 3333 4444`""

Write-Host "5 Nodes Live."