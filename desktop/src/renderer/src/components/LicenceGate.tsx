import { useNavigate } from 'react-router-dom'
import { EngineError, errorMessage } from '../lib/api'
import { describeLicence, STATUS_LABEL, useLicense, type LicenceStatus } from '../lib/license'
import { Button, Notice, useDialogs } from './ui'

/** True when the engine currently says syncing is not allowed. Buttons that start a sync use it. */
export function useSyncBlocked(): boolean {
  const { license } = useLicense()
  return license !== null && !license.syncAllowed
}

/** Shown on sync screens while the engine does not allow syncing; nothing otherwise. */
export function SyncBlockedNotice() {
  const { license } = useLicense()
  const navigate = useNavigate()
  const message = describeLicence(license)
  if (!license || license.syncAllowed || !message) return null
  return (
    <Notice tone="danger" action={<Button size="small" onClick={() => navigate('/subscription')}>{message.action}</Button>}>
      <strong>{message.title}.</strong> {message.text}
    </Notice>
  )
}

/**
 * For a failed sync start: when the engine refused it because of the licence (402), explains it
 * and offers the Subscription screen, then returns true. Returns false for any other error.
 */
export function useLicenceRefusal(): (error: unknown) => Promise<boolean> {
  const dialogs = useDialogs()
  const navigate = useNavigate()
  return async (error: unknown): Promise<boolean> => {
    if (!(error instanceof EngineError) || error.status !== 402) return false
    const status = (error.body as { licenceStatus?: string } | null)?.licenceStatus
    const title = status && status in STATUS_LABEL ? `Licence: ${STATUS_LABEL[status as LicenceStatus].toLowerCase()}` : 'Syncing stopped by the licence'
    const open = await dialogs.confirm(title, errorMessage(error), { yes: 'Open Subscription', no: 'Close', tone: 'danger' })
    if (open) navigate('/subscription')
    return true
  }
}
