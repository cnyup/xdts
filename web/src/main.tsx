import { HashRouter } from 'react-router-dom'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { App } from './App'
import { ErrorBoundary } from './components/ErrorBoundary'
import './style.css'
import './styles/shell.css'
import './styles/login.css'
import './styles/dashboard.css'
import './styles/workspace.css'

createRoot(document.getElementById('root')!).render(<StrictMode><ErrorBoundary><HashRouter><App /></HashRouter></ErrorBoundary></StrictMode>)
