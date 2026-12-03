# Set up the current PowerShell session and enter the pinned F1 workshop.
$workshopBin = Join-Path $PSScriptRoot '.tools/bin'
if ((Test-Path -LiteralPath $workshopBin) -and ($workshopBin -notin ($env:Path -split ';'))) {
    $env:Path = "$workshopBin;$env:Path"
}
$env:UV_CACHE_DIR = Join-Path $PSScriptRoot '.tools/uv-cache'
$env:UV_PYTHON_INSTALL_DIR = Join-Path $PSScriptRoot '.tools/python'
Set-Location -LiteralPath (Join-Path $PSScriptRoot 'quickstart-streamhouse')
