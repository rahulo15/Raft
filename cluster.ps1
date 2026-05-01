# cluster.ps1 - Automates booting the 5-Node Raft Cluster

Write-Host "Booting Raft Cluster..."

# Node 1
Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go 2222 3333 4444 5555`""
Start-Sleep -Milliseconds 500 # Give it a half second to bind to the port

# Node 2
Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go 3333 2222 4444 5555`""
Start-Sleep -Milliseconds 500

# Node 3
Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go 4444 2222 3333 5555`""
Start-Sleep -Milliseconds 500

# Node 4
Start-Process powershell -ArgumentList "-NoExit -Command `"go run main.go 5555 2222 3333 4444`""

Write-Host "Cluster booted! Check the new windows."