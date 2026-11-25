import type {TradingControl,Action} from './shared';
export function ModeControl({trading,ready,action,compact=false}:{trading:TradingControl;ready:boolean;action:Action;compact?:boolean}){
  return <div className={compact?'mode-control compact':'mode-control'} role="group" aria-label="Operating mode">
    <button type="button" aria-pressed={trading.effective_mode==='read'} disabled={!ready} onClick={()=>void action('operator/mode',{mode:'read'},'Read mode selected. New trade admission is stopped; monitoring continues.')}>Read mode</button>
    <button type="button" aria-pressed={trading.effective_mode==='trade'} disabled={!ready} onClick={()=>void action('operator/mode',{mode:'trade'},'Trade mode enabled.')}>Trade mode</button>
  </div>;
}
