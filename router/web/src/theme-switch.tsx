import {useEffect,useState} from 'react';

type Theme='dark'|'light';
export function ThemeSwitch(){
  const [theme,setTheme]=useState<Theme>(()=>document.documentElement.dataset.theme==='light'?'light':'dark');
  useEffect(()=>{
    document.documentElement.dataset.theme=theme;
    try{localStorage.setItem('bridge-theme',theme);}catch{/* Theme still works without storage. */}
  },[theme]);
  return <button type="button" className="theme-icon" aria-label={theme==='dark'?'Switch to light theme':'Switch to dark theme'} title={theme==='dark'?'Switch to light theme':'Switch to dark theme'} onClick={()=>setTheme(current=>current==='dark'?'light':'dark')}>
    <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true"><circle cx="12" cy="12" r="6"/><path d="M12 6a6 6 0 0 1 0 12Z" fill="currentColor" stroke="none"/><path d="M12 1v2M12 21v2M1 12h2M21 12h2M4.2 4.2l1.4 1.4m12.8 12.8 1.4 1.4M4.2 19.8l1.4-1.4M18.4 5.6l1.4-1.4" strokeLinecap="round"/></svg>
  </button>;
}
