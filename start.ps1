$PM2_NAME = "obs-api"
$SCRIPT   = "server.js"
$CWD      = $PSScriptRoot

# Same Node as the PM2 daemon (fnm Node 22) — don't depend on whatever this window has on PATH.
$node22 = (fnm list 2>&1 | Select-String 'v22' | Select-Object -First 1) -replace '.*?(v\d+\.\d+\.\d+).*', '$1'
$node22Path = "$env:APPDATA\fnm\node-versions\$node22\installation"
if (-not ($node22 -and (Test-Path "$node22Path\npx.cmd"))) {
    Write-Host "[$PM2_NAME] ERROR: fnm Node 22 not found at $node22Path — run: fnm install 22" -ForegroundColor Red
    exit 1
}
$env:PATH = "$node22Path;" + $env:PATH

$existing = npx --yes pm2 describe $PM2_NAME 2>$null | Select-String "status"

if ($existing) {
    Write-Host "[$PM2_NAME] Restarting existing PM2 process..."
    npx pm2 restart $PM2_NAME
} else {
    Write-Host "[$PM2_NAME] Starting new PM2 process..."
    npx pm2 start $SCRIPT --name $PM2_NAME --cwd $CWD --interpreter node
}

npx pm2 logs $PM2_NAME --lines 20
