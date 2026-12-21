param([string]$Output)
Add-Type -AssemblyName System.Drawing
Add-Type -AssemblyName UIAutomationClient
Add-Type -AssemblyName UIAutomationTypes
Add-Type @"
using System;
using System.Runtime.InteropServices;
public static class WindowCapture {
[StructLayout(LayoutKind.Sequential)] public struct RECT { public int Left,Top,Right,Bottom; }
[DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out RECT r);
[DllImport("user32.dll")] public static extern bool PrintWindow(IntPtr h, IntPtr dc, uint flags);
}
"@
$ids=@(Get-Process PBIDesktop | Select-Object -ExpandProperty Id)
$win=[System.Windows.Automation.AutomationElement]::RootElement.FindAll([System.Windows.Automation.TreeScope]::Children,[System.Windows.Automation.Condition]::TrueCondition) | Where-Object {$_.Current.ProcessId -in $ids -and $_.Current.Name -eq 'AeroWatch'} | Select-Object -First 1
if(!$win){throw 'Fenêtre Power BI AeroWatch non trouvée'}
$h=[IntPtr]$win.Current.NativeWindowHandle
$r=New-Object WindowCapture+RECT
if(![WindowCapture]::GetWindowRect($h,[ref]$r)){throw 'GetWindowRect'}
$b=New-Object Drawing.Bitmap(($r.Right-$r.Left),($r.Bottom-$r.Top))
$g=[Drawing.Graphics]::FromImage($b);$dc=$g.GetHdc()
try {$ok=[WindowCapture]::PrintWindow($h,$dc,2)} finally {$g.ReleaseHdc($dc)}
if(!$ok){$g.Dispose();$b.Dispose();throw 'PrintWindow failed'}
$b.Save($Output,[Drawing.Imaging.ImageFormat]::Png);$g.Dispose();$b.Dispose()
