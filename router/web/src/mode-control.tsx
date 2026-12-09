import type {TradingControl,Action} from './shared';
import {ToggleSwitch} from './toggle-switch';
export function ModeControl({trading,ready,action,compact=false}:{trading:TradingControl;ready:boolean;action:Action;compact?:boolean}){
  const on=trading.effective_mode==='trade';
  return <div className={compact?'mode-control compact':'mode-control'} role="group" aria-label="Operating mode" title={on?'Stop new account trade submissions.':trading.can_enable_trade?'Validate the saved MT5 accounts and quotes, then enable trading and release the emergency stop.':'Save two MT5 accounts and symbols, connect both sessions, and reconcile any outstanding pair.'}>
    <span>Trade mode</span><ToggleSwitch label="Trade mode" on={on} disabled={!ready||(!on&&!trading.can_enable_trade)} onChange={()=>void action('operator/mode',{mode:on?'read':'trade',revision:trading.manual_revision},on?'Read mode selected. New trade admission is stopped; monitoring continues.':'MT5 account Trade mode enabled.')}/>
  </div>;
}
