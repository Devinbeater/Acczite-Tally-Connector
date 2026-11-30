// Small per-computer UI preferences (which guides were already shown).
// Storage can be unavailable; the app must work without it.

const PREFIX = 'acczite.'

export const prefs = {
  get(key: string): string | null {
    try {
      return window.localStorage.getItem(PREFIX + key)
    } catch {
      return null
    }
  },
  set(key: string, value: string): void {
    try {
      window.localStorage.setItem(PREFIX + key, value)
    } catch {
      // Not remembered this time; the guide simply shows again.
    }
  }
}
