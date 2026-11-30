import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ButtonHTMLAttributes,
  type ReactNode
} from 'react'
import { AlertTriangle, CheckCircle2, Info, XCircle } from 'lucide-react'

type Tone = 'info' | 'ok' | 'warn' | 'danger'

const toneIcon = { info: Info, ok: CheckCircle2, warn: AlertTriangle, danger: XCircle } as const
const toneColor = { info: 'var(--info)', ok: 'var(--ok)', warn: 'var(--warn)', danger: 'var(--danger)' } as const

// ── Small pieces ─────────────────────────────────────────────────────────────

interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: 'default' | 'primary' | 'danger' | 'ghost'
  size?: 'default' | 'small'
  busy?: boolean
  block?: boolean
}

export function Button({ variant = 'default', size = 'default', busy, block, className, children, disabled, ...rest }: ButtonProps) {
  const classes = ['btn', variant !== 'default' && variant, size === 'small' && 'small', block && 'block', className]
    .filter(Boolean)
    .join(' ')
  return (
    <button type="button" className={classes} disabled={disabled || busy} {...rest}>
      {busy && <span className="spinner" style={{ width: 14, height: 14 }} />}
      {children}
    </button>
  )
}

export function Spinner({ large }: { large?: boolean }) {
  return <span className={large ? 'spinner large' : 'spinner'} role="status" aria-label="Loading" />
}

export function Loading({ label = 'Loading…', full }: { label?: string; full?: boolean }) {
  return (
    <div className={full ? 'center full' : 'center'}>
      <Spinner large />
      <span>{label}</span>
    </div>
  )
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="center">
      <strong style={{ color: 'var(--text)' }}>{title}</strong>
      {children && <span>{children}</span>}
    </div>
  )
}

export function Notice({ tone = 'info', children, action }: { tone?: Tone; children: ReactNode; action?: ReactNode }) {
  const Icon = toneIcon[tone]
  return (
    <div className={`notice ${tone}`} role={tone === 'danger' ? 'alert' : 'status'}>
      <Icon />
      <div className="grow">{children}</div>
      {action}
    </div>
  )
}

/** Standard "could not load" block with a retry button. */
export function LoadError({ message, onRetry }: { message: string; onRetry?: () => void }) {
  return (
    <Notice tone="danger" action={onRetry && <Button size="small" onClick={onRetry}>Try again</Button>}>
      {message}
    </Notice>
  )
}

export function Badge({ tone, children }: { tone?: Tone | 'teal'; children: ReactNode }) {
  return <span className={tone ? `badge ${tone}` : 'badge'}>{children}</span>
}

export function Card({ title, actions, children, flush, className, style }: {
  title?: ReactNode
  actions?: ReactNode
  children: ReactNode
  flush?: boolean
  className?: string
  style?: React.CSSProperties
}) {
  return (
    <section className={['card', flush && 'flush', className].filter(Boolean).join(' ')} style={style}>
      {(title || actions) && (
        <div className="card-title" style={flush ? { padding: '14px 18px 0' } : undefined}>
          {typeof title === 'string' ? <h2>{title}</h2> : title}
          {actions && <div className="row">{actions}</div>}
        </div>
      )}
      {children}
    </section>
  )
}

export function Stat({ label, value, hint, tone }: { label: string; value: ReactNode; hint?: ReactNode; tone?: Tone }) {
  return (
    <div className="card stat">
      <span className="label muted">{label}</span>
      <span className="value" style={tone ? { color: toneColor[tone] } : undefined}>{value}</span>
      {hint && <span className="small muted">{hint}</span>}
    </div>
  )
}

export function Field({ label, hint, children }: { label: string; hint?: ReactNode; children: ReactNode }) {
  return (
    <div className="field">
      <label>{label}</label>
      {children}
      {hint && <span className="hint">{hint}</span>}
    </div>
  )
}

export function Progress({ value, indeterminate, thin }: { value: number; indeterminate?: boolean; thin?: boolean }) {
  const classes = ['progress', indeterminate && 'indeterminate', thin && 'thin'].filter(Boolean).join(' ')
  const pct = Math.max(0, Math.min(100, value))
  return (
    <div className={classes} role="progressbar" aria-valuemin={0} aria-valuemax={100} aria-valuenow={indeterminate ? undefined : pct}>
      <i style={{ width: `${pct}%` }} />
    </div>
  )
}

export function Tabs<T extends string>({ tabs, value, onChange }: {
  tabs: { id: T; label: string }[]
  value: T
  onChange: (id: T) => void
}) {
  return (
    <div className="tabs" role="tablist">
      {tabs.map((tab) => (
        <button
          key={tab.id}
          type="button"
          role="tab"
          aria-selected={tab.id === value}
          className={tab.id === value ? 'tab active' : 'tab'}
          onClick={() => onChange(tab.id)}
        >
          {tab.label}
        </button>
      ))}
    </div>
  )
}

// ── Modal + app-wide dialogs ─────────────────────────────────────────────────

export function Modal({ title, tone, wide, onClose, footer, children }: {
  title: string
  tone?: Tone
  wide?: boolean
  onClose: () => void
  footer?: ReactNode
  children: ReactNode
}) {
  const ref = useRef<HTMLDivElement>(null)
  const Icon = tone ? toneIcon[tone] : null

  useEffect(() => {
    const previous = document.activeElement as HTMLElement | null
    ref.current?.focus()
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === 'Escape') onClose()
    }
    window.addEventListener('keydown', onKey)
    return () => {
      window.removeEventListener('keydown', onKey)
      previous?.focus?.()
    }
  }, [onClose])

  return (
    <div className="overlay" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div ref={ref} className={wide ? 'dialog wide' : 'dialog'} role="dialog" aria-modal="true" aria-label={title} tabIndex={-1}>
        <div className="dialog-head">
          {Icon && tone && <Icon style={{ color: toneColor[tone] }} />}
          <h2>{title}</h2>
        </div>
        <div className="dialog-body">{children}</div>
        <div className="dialog-foot">{footer ?? <Button variant="primary" onClick={onClose}>OK</Button>}</div>
      </div>
    </div>
  )
}

interface DialogRequest {
  title: string
  message: ReactNode
  tone?: Tone
  confirm?: { yes: string; no: string }
  resolve: (value: boolean) => void
}

interface Dialogs {
  alert: (title: string, message: ReactNode, tone?: Tone) => Promise<void>
  confirm: (title: string, message: ReactNode, options?: { yes?: string; no?: string; tone?: Tone }) => Promise<boolean>
}

const DialogContext = createContext<Dialogs | null>(null)

/** Replaces the WPF CustomDialog / MessageBox calls. */
export function DialogProvider({ children }: { children: ReactNode }) {
  const [queue, setQueue] = useState<DialogRequest[]>([])

  const alert = useCallback<Dialogs['alert']>(
    (title, message, tone = 'info') =>
      new Promise<void>((resolve) => setQueue((q) => [...q, { title, message, tone, resolve: () => resolve() }])),
    []
  )

  const confirm = useCallback<Dialogs['confirm']>(
    (title, message, options) =>
      new Promise<boolean>((resolve) =>
        setQueue((q) => [
          ...q,
          { title, message, tone: options?.tone ?? 'warn', confirm: { yes: options?.yes ?? 'Yes', no: options?.no ?? 'No' }, resolve }
        ])
      ),
    []
  )

  const value = useMemo(() => ({ alert, confirm }), [alert, confirm])
  const current = queue[0]
  const close = useCallback(
    (result: boolean) => {
      current?.resolve(result)
      setQueue((q) => q.slice(1))
    },
    [current]
  )
  const dismiss = useCallback(() => close(false), [close])

  return (
    <DialogContext.Provider value={value}>
      {children}
      {current && (
        <Modal
          title={current.title}
          tone={current.tone}
          onClose={dismiss}
          footer={
            current.confirm ? (
              <>
                <Button onClick={() => close(false)}>{current.confirm.no}</Button>
                <Button variant="primary" onClick={() => close(true)}>{current.confirm.yes}</Button>
              </>
            ) : undefined
          }
        >
          {current.message}
        </Modal>
      )}
    </DialogContext.Provider>
  )
}

export function useDialogs(): Dialogs {
  const value = useContext(DialogContext)
  if (!value) throw new Error('useDialogs must be used inside DialogProvider')
  return value
}
