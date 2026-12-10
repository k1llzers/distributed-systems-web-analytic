# Host CPU load sampler for measured runs on Windows (the load generator shares the host, docs/04 Методика 1):
# every 2 s appends "epochMs,busyPercent" (all logical CPUs, from GetSystemTimes) to <outFile>.
# Stops when <outFile>.stop exists, or after 3 hours.
param([Parameter(Mandatory = $true)][string]$OutFile)
Add-Type -TypeDefinition 'using System;using System.Runtime.InteropServices;public static class HostCpu{[DllImport("kernel32.dll")]public static extern bool GetSystemTimes(out long idle,out long kernel,out long user);}'
"epochMs,hostCpuPct" | Out-File -FilePath $OutFile -Encoding ascii
$i = 0; $k = 0; $u = 0
[HostCpu]::GetSystemTimes([ref]$i, [ref]$k, [ref]$u) | Out-Null
$deadline = (Get-Date).AddHours(3)
while (-not (Test-Path "$OutFile.stop") -and (Get-Date) -lt $deadline) {
    Start-Sleep -Seconds 2
    $i2 = 0; $k2 = 0; $u2 = 0
    [HostCpu]::GetSystemTimes([ref]$i2, [ref]$k2, [ref]$u2) | Out-Null
    $total = ($k2 - $k) + ($u2 - $u) # kernel time includes idle time
    if ($total -gt 0) {
        $busy = 100.0 * ($total - ($i2 - $i)) / $total
        "{0},{1}" -f [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds(), [math]::Round($busy, 1).ToString([Globalization.CultureInfo]::InvariantCulture) |
            Out-File -FilePath $OutFile -Append -Encoding ascii
    }
    $i = $i2; $k = $k2; $u = $u2
}
Remove-Item "$OutFile.stop" -ErrorAction SilentlyContinue
