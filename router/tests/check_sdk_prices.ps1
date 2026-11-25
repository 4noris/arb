$ErrorActionPreference='Stop'
Add-Type -AssemblyName System.Web.Extensions
$root=Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$exe=Join-Path $root 'router\bridge\bin\next\RouterBridge.exe'
if(-not(Test-Path -LiteralPath $exe)){$exe=Join-Path $root 'router\bridge\bin\RouterBridge.exe'}
$assembly=[Reflection.Assembly]::LoadFrom($exe)
$type=$assembly.GetType('Connection')
$flags=[Reflection.BindingFlags]'NonPublic,Static'
$decode=$type.GetMethod('IsPricePacket',$flags)
$serializer=New-Object System.Web.Script.Serialization.JavaScriptSerializer
foreach($sample in @('{"command":"event","type":"providerPrices"}','{"command":"event","type":"providerPrices","action":"update"}','{"command":"event","type":"basePrices"}')){
 if(-not $decode.Invoke($null,@($serializer.DeserializeObject($sample)))){throw 'Valid price event rejected'}
}
foreach($sample in @('{"command":"event","type":"providerPrices","action":"delete"}','{"command":"getconfig","type":"providerPrices"}')){
 if($decode.Invoke($null,@($serializer.DeserializeObject($sample)))){throw 'Non-update price event accepted'}
}
$normalize=$type.GetMethod('NormalizedTime',$flags)
$zone=[TimeZoneInfo]::FindSystemTimeZoneById('GMT Standard Time')
$stamp=[DateTime]::SpecifyKind([DateTime]::new(2026,11,19,20,0,0),[DateTimeKind]::Local)
$value=$normalize.Invoke($null,@($stamp,$zone))
if($value -ne '2026-11-19T20:00:00.0000000Z'){throw 'Host timezone leaked into source timestamp'}
$stamp=[DateTime]::SpecifyKind([DateTime]::new(2026,6,1,12,0,0),[DateTimeKind]::Local)
$value=$normalize.Invoke($null,@($stamp,$zone))
if($value -ne '2026-06-01T11:00:00.0000000Z'){throw 'Hub daylight-saving conversion failed'}
Write-Output 'PASS: real SDK decoder accepts missing action; explicit deletes rejected; negotiated Hub timezone conversion verified without a network connection.'
