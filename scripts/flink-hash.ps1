# Content hash of the Flink job's sources (flink/src + pom.xml): decides whether the jar is stale.
function Get-FlinkSourceHash([string]$repo) {
    $flink = Join-Path $repo "flink"
    $files = @(Get-ChildItem -Recurse -File (Join-Path $flink "src")) + @(Get-Item (Join-Path $flink "pom.xml"))
    $sha = [System.Security.Cryptography.SHA256]::Create()
    $sb = New-Object System.Text.StringBuilder
    foreach ($f in ($files | Sort-Object FullName)) {
        $rel = $f.FullName.Substring($flink.Length).Replace("\", "/")
        $h = [BitConverter]::ToString($sha.ComputeHash([IO.File]::ReadAllBytes($f.FullName))).Replace("-", "")
        [void]$sb.Append("$rel $h`n")
    }
    return [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($sb.ToString()))).Replace("-", "").ToLower()
}
