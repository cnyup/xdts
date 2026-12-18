import { useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { ArrowRight, Eye, EyeOff, LockKeyhole, UserRound } from 'lucide-react'
import { useConsole } from '../store'
import { FlowToggle } from './FlowPath'
import { LoginMesh } from './LoginMesh'
import { text } from '../i18n'

export function Login() {
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [paused, setPaused] = useState(false)
  const [visible, setVisible] = useState(false)
  const passwordInput = useRef<HTMLInputElement>(null)
  const { login, busy, error } = useConsole()
  async function submit(event: FormEvent) {
    event.preventDefault()
    setVisible(false)
    await login(username, password)
    setPassword('')
    if (!useConsole.getState().user) window.requestAnimationFrame(() => passwordInput.current?.focus())
  }
  return (
    <main className="login-layout">
      <section className={paused ? 'login-scene flow-paused' : 'login-scene'} aria-label={text.appSubtitle}>
        <div className="wordmark">
          <img width="40" height="40" src="/assets/xdts.svg" alt="" />
          XDTS
        </div>
        <div className="login-copy">
          <p>MySQL 数据同步</p>
        </div>
        <LoginMesh />
        <div className="scene-caption">
          <FlowToggle paused={paused} onChange={setPaused} />
        </div>
      </section>
      <section className="login-area">
        <form onSubmit={(event) => void submit(event)} className="login-form" aria-busy={busy}>
          <div className="wordmark">
            <img width="34" height="34" src="/assets/xdts.svg" alt="" />
            XDTS
          </div>
          <h1>{text.loginTitle}</h1>
          <p>{text.loginDescription}</p>
          <label htmlFor="username">{text.username}</label>
          <div className="login-input">
            <UserRound size={18} />
            <input
              id="username"
              placeholder="请输入用户名"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              autoComplete="username"
              required
              autoFocus
              disabled={busy}
            />
          </div>
          <label htmlFor="password">{text.password}</label>
          <div className="login-input">
            <LockKeyhole size={18} />
            <input
              ref={passwordInput}
              id="password"
              placeholder="请输入密码"
              type={visible ? 'text' : 'password'}
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              autoComplete="current-password"
              required
              disabled={busy}
            />
            <button
              type="button"
              aria-controls="password"
              aria-label={visible ? '隐藏密码' : '显示密码'}
              className="icon-button"
              onClick={() => setVisible(!visible)}
            >
              {visible ? <EyeOff size={17} /> : <Eye size={17} />}
            </button>
          </div>
          {error && (
            <div className="form-error" role="alert">
              {error}
            </div>
          )}
          <button className="button primary" type="submit" disabled={busy}>
            {busy ? '正在登录…' : text.login}
            <ArrowRight size={17} />
          </button>
        </form>
      </section>
    </main>
  )
}
