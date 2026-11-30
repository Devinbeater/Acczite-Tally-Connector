import { createContext, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { Button } from './ui'

export interface TourStep {
  /** Value of a `data-tour` attribute on the element to point at. Left out for a centred card. */
  target?: string
  title: string
  body: string
}

interface GuideContextValue {
  /** Starts the guided tour from its first step. */
  startTour: () => void
}

const GuideContext = createContext<GuideContextValue | null>(null)

export function useGuide(): GuideContextValue {
  const value = useContext(GuideContext)
  if (!value) throw new Error('useGuide must be used inside GuideProvider')
  return value
}

interface Box { top: number; left: number; width: number; height: number }

const CARD_WIDTH = 340
const GAP = 14
const PAD = 6

/**
 * Provides the tour to the screens below it. Steps whose target is not on screen
 * (for example a menu entry the user's role does not have) are left out.
 */
export function GuideProvider({ steps, onFinished, children }: { steps: TourStep[]; onFinished?: () => void; children: ReactNode }) {
  const [active, setActive] = useState<TourStep[] | null>(null)
  const [index, setIndex] = useState(0)

  const startTour = useCallback(() => {
    const present = steps.filter((s) => !s.target || document.querySelector(`[data-tour="${s.target}"]`))
    if (present.length === 0) return
    setIndex(0)
    setActive(present)
  }, [steps])

  const close = useCallback(() => {
    setActive(null)
    onFinished?.()
  }, [onFinished])

  const value = useMemo(() => ({ startTour }), [startTour])

  return (
    <GuideContext.Provider value={value}>
      {children}
      {active && (
        <TourOverlay
          step={active[index]!}
          index={index}
          count={active.length}
          onBack={() => setIndex((i) => Math.max(0, i - 1))}
          onNext={() => (index + 1 < active.length ? setIndex(index + 1) : close())}
          onClose={close}
        />
      )}
    </GuideContext.Provider>
  )
}

function TourOverlay({ step, index, count, onBack, onNext, onClose }: {
  step: TourStep
  index: number
  count: number
  onBack: () => void
  onNext: () => void
  onClose: () => void
}) {
  const [box, setBox] = useState<Box | null>(null)
  const cardRef = useRef<HTMLDivElement>(null)
  const [cardHeight, setCardHeight] = useState(180)

  // Find the element this step points at and keep the highlight on it while the window changes size.
  useLayoutEffect(() => {
    const measure = (): void => {
      const el = step.target ? document.querySelector<HTMLElement>(`[data-tour="${step.target}"]`) : null
      if (!el) {
        setBox(null)
        return
      }
      const r = el.getBoundingClientRect()
      setBox({ top: r.top - PAD, left: r.left - PAD, width: r.width + PAD * 2, height: r.height + PAD * 2 })
    }

    const el = step.target ? document.querySelector<HTMLElement>(`[data-tour="${step.target}"]`) : null
    // Centred, so the highlight's padding never falls off the edge of a short window.
    el?.scrollIntoView({ block: 'center' })
    measure()
    window.addEventListener('resize', measure)
    return () => window.removeEventListener('resize', measure)
  }, [step])

  useLayoutEffect(() => {
    if (cardRef.current) setCardHeight(cardRef.current.offsetHeight)
    cardRef.current?.focus()
  }, [step, box])

  useEffect(() => {
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === 'Escape') onClose()
      else if (e.key === 'ArrowRight' || e.key === 'Enter') onNext()
      else if (e.key === 'ArrowLeft') onBack()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onBack, onNext, onClose])

  const card = placeCard(box, cardHeight)
  const last = index === count - 1

  return (
    <div className="tour" role="dialog" aria-modal="true" aria-label={`Guided tour, step ${index + 1} of ${count}`}>
      {box ? <div className="tour-spot" style={box} /> : <div className="tour-dim" />}
      <div ref={cardRef} className="tour-card" style={{ top: card.top, left: card.left, width: CARD_WIDTH }} tabIndex={-1}>
        <span className="small muted">Step {index + 1} of {count}</span>
        <h2>{step.title}</h2>
        <p>{step.body}</p>
        <div className="row between">
          <Button variant="ghost" size="small" onClick={onClose}>{last ? 'Close' : 'Skip tour'}</Button>
          <div className="row" style={{ gap: 8 }}>
            {index > 0 && <Button size="small" onClick={onBack}>Back</Button>}
            <Button variant="primary" size="small" onClick={onNext}>{last ? 'Finish' : 'Next'}</Button>
          </div>
        </div>
      </div>
    </div>
  )
}

/** Beside the highlighted element when there is room, otherwise below or above it; centred when there is no element. */
function placeCard(box: Box | null, cardHeight: number): { top: number; left: number } {
  const vw = window.innerWidth
  const vh = window.innerHeight
  const clampTop = (top: number): number => Math.max(12, Math.min(top, vh - cardHeight - 12))
  const clampLeft = (left: number): number => Math.max(12, Math.min(left, vw - CARD_WIDTH - 12))

  if (!box) return { top: clampTop((vh - cardHeight) / 2), left: clampLeft((vw - CARD_WIDTH) / 2) }

  const right = box.left + box.width + GAP
  if (right + CARD_WIDTH <= vw - 12) return { top: clampTop(box.top), left: right }

  const below = box.top + box.height + GAP
  if (below + cardHeight <= vh - 12) return { top: below, left: clampLeft(box.left + box.width - CARD_WIDTH) }

  const leftSide = box.left - GAP - CARD_WIDTH
  if (leftSide >= 12) return { top: clampTop(box.top), left: leftSide }

  return { top: clampTop(box.top - GAP - cardHeight), left: clampLeft(box.left) }
}
