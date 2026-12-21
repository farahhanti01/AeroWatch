param([int]$TimeoutSeconds=180,[switch]$ValidateOnly)
# Power BI Desktop must have AeroWatch.pbip open. This script reads local engine
# metadata and refreshes only the named project, without external publication.
$ErrorActionPreference = 'Stop'
[Reflection.Assembly]::LoadFrom('C:\Program Files\Microsoft Power BI Desktop\bin\Microsoft.PowerBI.AdomdClient.dll') | Out-Null
$workspaces=Get-ChildItem "$env:LOCALAPPDATA\Microsoft\Power BI Desktop\AnalysisServicesWorkspaces" -Recurse -Filter msmdsrv.port.txt
$connections=@()
foreach($file in $workspaces){
  $port=([IO.File]::ReadAllText($file.FullName)-replace '[^0-9]','')
  if(!$port){continue}
  $connection=New-Object Microsoft.AnalysisServices.AdomdClient.AdomdConnection("Data Source=localhost:$port;Connect Timeout=3")
  try{
    $connection.Open()
    $command=$connection.CreateCommand()
    $command.CommandText='SELECT * FROM $SYSTEM.TMSCHEMA_MEASURES'
    $reader=$command.ExecuteReader()
    $names=@()
    while($reader.Read()){$names+=$reader['Name']}
    $reader.Close()
    if(@('Positions','Appareils distincts','Positions cube détaillé','Rapports METAR')|Where-Object {$_ -notin $names}){$connection.Close();continue}
    $connections+=,$connection
  }catch{if($connection.State -eq 'Open'){$connection.Close()}}
}
if($connections.Count -ne 1){foreach($connection in $connections){$connection.Close()};throw 'Ouvrir un seul projet AeroWatch dans Power BI Desktop.'}
$c=$connections[0]
try{
  $q=$c.CreateCommand();$q.CommandText='SELECT * FROM $SYSTEM.DBSCHEMA_CATALOGS';$r=$q.ExecuteReader()
  if(!$r.Read()){throw 'Modèle introuvable'}
  $name=$r['CATALOG_NAME'];$r.Close()
  $q.CommandTimeout=$TimeoutSeconds
  $q.CommandText=(@{refresh=@{type='full';objects=@(@{database=$name})}}|ConvertTo-Json -Compress -Depth 6)
  if(!$ValidateOnly){[void]$q.ExecuteNonQuery()}
  $q.CommandText=Get-Content -Raw -Encoding UTF8 (Join-Path $PSScriptRoot 'validation.dax')
  $r=$q.ExecuteReader();$out=[ordered]@{}
  if($r.Read()){for($i=0;$i -lt $r.FieldCount;$i++){$out[$r.GetName($i)]=$r.GetValue($i)}}
  $r.Close();$out|ConvertTo-Json
} finally{$c.Close()}

