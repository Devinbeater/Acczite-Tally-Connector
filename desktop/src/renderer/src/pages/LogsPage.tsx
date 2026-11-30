import { useMemo, useState } from 'react'
import { useSync } from '../lib/sync'
import { fmt, toCsv } from '../lib/format'
import { Badge, Button, Card, Empty } from '../components/ui'

const LEVELS = ['ALL', 'INFO', 'WARNING', 'ERROR', 'DEBUG', 'SUCCESS'] as const

function tone(level: string): 'danger' | 'warn' | 'ok' | 'info' | undefined {
  const l = level.toUpperCase()
  if (l === 'ERROR' || l === 'CRITICAL') return 'danger'
  if (l.startsWith('WARN')) return 'warn'
  if (l === 'SUCCESS') return 'ok'
  if (l === 'INFO') return 'info'
  return undefined
}

export default function LogsPage() {
  const { logs } = useSync()
  const [level, setLevel] = useState<(typeof LEVELS)[number]>('ALL')
  const [search, setSearch] = useState('')

  const visible = useMemo(() => {
    const needle = search.trim().toLowerCase()
    return logs
      .filter((l) => level === 'ALL' || l.level.toUpperCase().startsWith(level === 'WARNING' ? 'WARN' : level))
      .filter((l) => !needle || l.message.toLowerCase().includes(needle) || l.module.toLowerCase().includes(needle))
      .slice()
      .reverse()
  }, [logs, level, search])

  const exportCsv = async (): Promise<void> => {
    const csv = toCsv(['Time', 'Level', 'Module', 'Message'], visible.map((l) => [l.timestamp, l.level, l.module, l.message]))
    await window.acczite.saveTextFile('acczite-logs.csv', csv)
  }

  return (
    <div className="page fill">
      <div className="row wrap">
        <input className="input" style={{ maxWidth: 320 }} placeholder="Search messages…" value={search} onChange={(e) => setSearch(e.target.value)} />
        <select className="select" style={{ width: 150 }} value={level} onChange={(e) => setLevel(e.target.value as (typeof LEVELS)[number])}>
          {LEVELS.map((l) => <option key={l}>{l}</option>)}
        </select>
        <span className="muted grow">{fmt.int(visible.length)} of {fmt.int(logs.length)} entries (the engine keeps the latest 1,000)</span>
        <Button disabled={visible.length === 0} onClick={() => void exportCsv()}>Export CSV</Button>
      </div>

      <Card flush className="grow" style={{ display: 'flex', minHeight: 0 }}>
        {visible.length === 0 ? (
          <Empty title="No log entries">Entries appear here while a synchronization runs.</Empty>
        ) : (
          <div className="table-wrap" style={{ flex: 1 }}>
            <table className="table">
              <thead>
                <tr><th style={{ width: 100 }}>Time</th><th style={{ width: 110 }}>Level</th><th style={{ width: 150 }}>Module</th><th>Message</th></tr>
              </thead>
              <tbody>
                {visible.map((l, i) => (
                  <tr key={`${l.timestamp}-${i}`}>
                    <td className="mono">{fmt.time(l.timestamp)}</td>
                    <td><Badge tone={tone(l.level)}>{l.level}</Badge></td>
                    <td className="mono">{l.module}</td>
                    <td style={{ whiteSpace: 'pre-wrap', wordBreak: 'break-word' }}>{l.message}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>
    </div>
  )
}
