$ErrorActionPreference = 'Stop'
$backend = Split-Path -Parent $PSScriptRoot
$root = Split-Path -Parent $backend
$prefix = Join-Path $root '.conda'
$cache = Join-Path $root 'data\cache'
$tempDir = Join-Path $root "data\tmp\setup-$PID"
$conda = (Get-Command conda.exe -ErrorAction Stop).Source

$settings = @{
    CONDA_PKGS_DIRS = "$cache\conda"
    CONDA_ENVS_PATH = "$cache\envs"
    CONDA_REGISTER_ENVS = 'false'
    CONDA_NO_PLUGINS = 'true'
    CONDA_SOLVER = 'classic'
    CONDA_NUMBER_CHANNEL_NOTICES = '0'
    PIP_CACHE_DIR = "$cache\pip"
    HF_HOME = "$cache\huggingface"
    PLAYWRIGHT_BROWSERS_PATH = "$cache\ms-playwright"
    PYTHONNOUSERSITE = '1'
    PYTHONDONTWRITEBYTECODE = '1'
    USERPROFILE = "$cache\home"
    HOME = "$cache\home"
    APPDATA = "$cache\home\Roaming"
    LOCALAPPDATA = "$cache\home\Local"
    TEMP = $tempDir
    TMP = $tempDir
    TMPDIR = $tempDir
}
New-Item -ItemType Directory -Force -Path $tempDir, $settings.USERPROFILE | Out-Null

$previous = @{ Path = $env:Path }
try {
    foreach ($key in $settings.Keys) {
        $previous[$key] = [Environment]::GetEnvironmentVariable($key)
        [Environment]::SetEnvironmentVariable($key, $settings[$key], 'Process')
    }
    $action = if (Test-Path "$prefix\conda-meta\history") { 'install' } else { 'create' }
    & $conda $action --yes --prefix $prefix --file "$backend\config\conda-win-64.lock"
    if ($LASTEXITCODE) { exit $LASTEXITCODE }

    $env:Path = "$prefix\Library\bin;$prefix\Scripts;$prefix;$env:Path"
    & "$prefix\python.exe" -m pip install --disable-pip-version-check --no-build-isolation --timeout 90 -r "$backend\config\requirements.txt"
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
    & "$prefix\python.exe" -m pip check
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
    # 前端浏览器测试用的 Chromium 装在 data/cache/ms-playwright，已存在时直接跳过。
    & "$prefix\python.exe" -m playwright install chromium
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
    & "$prefix\python.exe" "$backend\common\graphframes_jars.py"
    exit $LASTEXITCODE
} finally {
    foreach ($key in $previous.Keys) {
        if ($null -eq $previous[$key]) {
            Remove-Item -LiteralPath "Env:\$key"
        } else {
            [Environment]::SetEnvironmentVariable($key, $previous[$key], 'Process')
        }
    }
    if (-not (Get-ChildItem -LiteralPath $tempDir -Force)) {
        Remove-Item -LiteralPath $tempDir
    }
}
