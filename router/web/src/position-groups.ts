type Position={ticket:string;comment?:string};
type Account<P extends Position>={account:string;symbol:string;position_details?:P[]};
type Group={id:string;expanded?:boolean;legs:{account:string;symbol:string;ticket?:string;comment:string}[]};
export function groupPositions<P extends Position,A extends Account<P>>(accounts:A[],groups:Group[]){
  const rows=accounts.flatMap((account,index)=>(account.position_details??[]).map(position=>({account,position,index})));
  const key=(row:typeof rows[number])=>row.account.account+'\0'+row.position.ticket;
  const counts=new Map<string,number>();for(const row of rows)counts.set(key(row),(counts.get(key(row))??0)+1);
  const used=new Set<string>();
  const paired=groups.flatMap(group=>{
    const matches=group.legs.map(leg=>rows.filter(row=>!used.has(key(row))&&counts.get(key(row))===1&&row.account.account===leg.account&&row.account.symbol===leg.symbol&&row.position.comment===leg.comment&&(!leg.ticket||row.position.ticket===leg.ticket)));
    if(matches.length<2||matches.some(match=>match.length>1)||matches.every(match=>match.length===0))return [];
    const pair=matches.flat().sort((a,b)=>a.index-b.index);
    if(new Set(pair.map(key)).size!==pair.length||!group.expanded&&pair.length===2&&pair[0].index===pair[1].index)return [];
    pair.forEach(row=>used.add(key(row)));
    return [{id:group.id,rows:pair,matched:true}];
  });
  const blocks=[...paired,...rows.filter(row=>!used.has(key(row))).map(row=>({id:'ticket-'+row.account.account+'-'+row.position.ticket,rows:[row],matched:false}))];
  return {rows,paired,blocks,ambiguous:[...counts].filter(([,count])=>count>1).map(([id])=>id)};
}
