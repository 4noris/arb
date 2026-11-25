import {useEffect,useState} from 'react';

type Theme='dark'|'light';
export function ThemeSwitch(){
  const [theme,setTheme]=useState<Theme>(()=>document.documentElement.dataset.theme==='light'?'light':'dark');
  useEffect(()=>{
    document.documentElement.dataset.theme=theme;
    try{localStorage.setItem('bridge-theme',theme);}catch{/* Theme still works without storage. */}
  },[theme]);
  return <div className="theme-switch" role="group" aria-label="Theme"><button type="button" aria-pressed={theme==='dark'} onClick={()=>setTheme('dark')}>Black</button><button type="button" aria-pressed={theme==='light'} onClick={()=>setTheme('light')}>White</button></div>;
}
