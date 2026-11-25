export function ConnectionStatus({service,status}:{service:'mt5'|'bridge';status:string}){
  const online=status==='connected';
  const label=service==='mt5'?'MT5':'Bridge';
  return <span className="connection-status" aria-label={`${label}: ${status.replaceAll('_',' ')}`} title={`${label}: ${status.replaceAll('_',' ')}`}>
    <span aria-hidden="true" className="connection-light" data-service={service} data-online={online}/>
    <span>{label}</span>
  </span>;
}
