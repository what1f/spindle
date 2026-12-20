# Install spindle CLI from GitHub Releases on Windows.
#
#   & ([scriptblock]::Create((irm https://raw.githubusercontent.com/what1f/spindle/main/install.ps1)))
#   & ([scriptblock]::Create((irm https://raw.githubusercontent.com/what1f/spindle/main/install.ps1))) v0.1.0
#
# Env: SPINDLE_INSTALL_DIR (default %LOCALAPPDATA%\spindle\bin), GITHUB_TOKEN (optional).
param(
    [string]$Version = ''
)
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$Repo = 'what1f/spindle'
$Tool = 'spindle'
$Dir = if ($env:SPINDLE_INSTALL_DIR) { $env:SPINDLE_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'spindle\bin' }
$Arch = switch ($env:PROCESSOR_ARCHITECTURE) {
    'AMD64' { 'amd64' }
    'ARM64' { 'arm64' }
    default { throw "unsupported architecture $env:PROCESSOR_ARCHITECTURE" }
}
$Asset = "$Tool-windows-$Arch.exe"
$Headers = @{ 'User-Agent' = 'spindle-installer' }
if ($env:GITHUB_TOKEN) { $Headers['Authorization'] = "Bearer $env:GITHUB_TOKEN" }

if ($Version) {
    $Tag = "v$($Version.TrimStart('v'))"
} else {
    $Tag = Invoke-RestMethod "https://api.github.com/repos/$Repo/releases?per_page=20" -Headers $Headers |
        Where-Object { -not $_.draft -and -not $_.prerelease -and $_.tag_name -match '^v\d+\.\d+\.\d+$' -and ($_.assets.name -contains $Asset) } |
        Select-Object -First 1 -ExpandProperty tag_name
    if (-not $Tag) { throw "no release with $Asset found for $Repo" }
}

$Base = "https://github.com/$Repo/releases/download/$Tag"
$Tmp = Join-Path ([IO.Path]::GetTempPath()) ([IO.Path]::GetRandomFileName())
New-Item -ItemType Directory -Path $Tmp | Out-Null
try {
    Invoke-WebRequest "$Base/$Asset" -OutFile (Join-Path $Tmp $Asset) -Headers $Headers
    Invoke-WebRequest "$Base/checksums.txt" -OutFile (Join-Path $Tmp 'checksums.txt') -Headers $Headers
    $line = Get-Content (Join-Path $Tmp 'checksums.txt') | Where-Object { ($_ -split '\s+')[1] -eq $Asset }
    $expected = ($line -split '\s+')[0]
    $actual = (Get-FileHash (Join-Path $Tmp $Asset) -Algorithm SHA256).Hash.ToLower()
    if (-not $expected -or $expected -ne $actual) { throw "checksum mismatch for $Asset" }

    New-Item -ItemType Directory -Force -Path $Dir | Out-Null
    Move-Item -Force (Join-Path $Tmp $Asset) (Join-Path $Dir "$Tool.exe")
} finally {
    Remove-Item -Recurse -Force $Tmp
}
Write-Host "installed $Tool $($Tag.TrimStart('v')) to $Dir\$Tool.exe"

$userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
if (($userPath -split ';') -notcontains $Dir) {
    [Environment]::SetEnvironmentVariable('Path', "$userPath;$Dir", 'User')
    Write-Host "added $Dir to your user PATH; restart the terminal to use $Tool"
}
