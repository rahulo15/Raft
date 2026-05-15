Write-Host "Compiling the database engine..."

go build -o engine.exe main.go types.go

Write-Host "Booting 5-Node Raft Cluster..."

Start-Process powershell -ArgumentList "-NoExit -Command `".\engine.exe 1111 2222 3333 4444 5555`""
Start-Sleep -Milliseconds 200 

Start-Process powershell -ArgumentList "-NoExit -Command `".\engine.exe 2222 1111 3333 4444 5555`""
Start-Sleep -Milliseconds 200 

Start-Process powershell -ArgumentList "-NoExit -Command `".\engine.exe 3333 1111 2222 4444 5555`""
Start-Sleep -Milliseconds 200 

Start-Process powershell -ArgumentList "-NoExit -Command `".\engine.exe 4444 1111 2222 3333 5555`""
Start-Sleep -Milliseconds 200 

Start-Process powershell -ArgumentList "-NoExit -Command `".\engine.exe 5555 1111 2222 3333 4444`""

Write-Host "5 Nodes Live. Ready for chaos."