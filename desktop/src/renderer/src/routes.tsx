import { lazy, type ComponentType, type LazyExoticComponent } from 'react'
import {
  Activity, BarChart3, ListChecks, BookOpen, Boxes, Clock, Factory, Gem, Globe, HeartPulse, Landmark, LayoutDashboard,
  NotebookText, Receipt, RefreshCw, Scale, ScrollText, Search, Settings, ShieldAlert, TrendingUp, Users, Wallet,
  type LucideIcon
} from 'lucide-react'
import type { Role } from './lib/session'

export type NavGroup = 'top' | 'EXPLORE' | 'SYSTEM' | 'TOOLS' | 'HR & ADMIN' | 'bottom'

export interface RouteDef {
  path: string
  title: string
  component: LazyExoticComponent<ComponentType>
  /** Roles allowed to open the screen. Mirrors MainWindow.ApplyPermissions in the WPF app. */
  roles: readonly Role[]
  /** Present when the screen has a sidebar entry. */
  nav?: { group: NavGroup; label: string; icon: LucideIcon }
}

const ALL: readonly Role[] = ['admin', 'accountant', 'viewer']
const FINANCE: readonly Role[] = ['admin', 'accountant']
const ADMIN: readonly Role[] = ['admin']

export const routes: RouteDef[] = [
  { path: '/pulse', title: 'Business Pulse', roles: ALL, component: lazy(() => import('./pages/ExecutiveDashboardPage')), nav: { group: 'top', label: 'Business Pulse', icon: Activity } },
  { path: '/dashboard', title: 'Dashboard', roles: ALL, component: lazy(() => import('./pages/DashboardPage')), nav: { group: 'top', label: 'Sync Status', icon: LayoutDashboard } },

  { path: '/setup', title: 'Setup Guide', roles: ADMIN, component: lazy(() => import('./pages/SetupWizardPage')), nav: { group: 'top', label: 'Setup Guide', icon: ListChecks } },

  { path: '/vouchers', title: 'Voucher Explorer', roles: FINANCE, component: lazy(() => import('./pages/VoucherExplorerPage')), nav: { group: 'EXPLORE', label: 'Voucher Explorer', icon: Search } },
  { path: '/daybook', title: 'Daybook', roles: FINANCE, component: lazy(() => import('./pages/DaybookPage')), nav: { group: 'EXPLORE', label: 'Daybook', icon: BookOpen } },
  { path: '/ledgers', title: 'Ledger Explorer', roles: FINANCE, component: lazy(() => import('./pages/LedgerExplorerPage')), nav: { group: 'EXPLORE', label: 'Ledger Explorer', icon: NotebookText } },
  { path: '/trial-balance', title: 'Trial Balance', roles: FINANCE, component: lazy(() => import('./pages/TrialBalancePage')), nav: { group: 'EXPLORE', label: 'Trial Balance', icon: Scale } },
  { path: '/ledger-drilldown', title: 'Ledger Drill-Down', roles: FINANCE, component: lazy(() => import('./pages/LedgerDrillDownPage')) },
  { path: '/profit-loss', title: 'Profit & Loss Account', roles: FINANCE, component: lazy(() => import('./pages/ProfitAndLossPage')), nav: { group: 'EXPLORE', label: 'Profit & Loss', icon: TrendingUp } },
  { path: '/comparative-profit-loss', title: 'Comparative Profit & Loss', roles: FINANCE, component: lazy(() => import('./pages/ComparativePandLPage')) },
  { path: '/balance-sheet', title: 'Balance Sheet', roles: FINANCE, component: lazy(() => import('./pages/BalanceSheetPage')), nav: { group: 'EXPLORE', label: 'Balance Sheet', icon: Landmark } },
  { path: '/inventory', title: 'Inventory Explorer', roles: FINANCE, component: lazy(() => import('./pages/InventoryExplorerPage')), nav: { group: 'EXPLORE', label: 'Inventory Explorer', icon: Boxes } },
  { path: '/gst', title: 'GST Health Report', roles: FINANCE, component: lazy(() => import('./pages/GstReportingPage')), nav: { group: 'EXPLORE', label: 'GST Report', icon: Receipt } },

  { path: '/sync', title: 'Tally Sync Control', roles: ADMIN, component: lazy(() => import('./pages/TallySyncPage')), nav: { group: 'SYSTEM', label: 'Sync Tally Data', icon: RefreshCw } },
  { path: '/sync/run', title: 'Run Synchronization', roles: ADMIN, component: lazy(() => import('./pages/SyncRunPage')) },
  { path: '/timeline', title: 'Unified Global Timeline', roles: ALL, component: lazy(() => import('./pages/TimelinePage')), nav: { group: 'SYSTEM', label: 'Global Timeline', icon: Globe } },
  { path: '/risk', title: 'Customer Risk Monitor', roles: ADMIN, component: lazy(() => import('./pages/RiskMonitorPage')), nav: { group: 'SYSTEM', label: 'Customer Risk Monitor', icon: ShieldAlert } },
  { path: '/integration-hub', title: 'Enterprise Integration Hub', roles: ADMIN, component: lazy(() => import('./pages/UnifiedSyncPage')), nav: { group: 'SYSTEM', label: 'Sync Monitor', icon: HeartPulse } },
  { path: '/sync-monitor', title: 'Sync Monitor', roles: ADMIN, component: lazy(() => import('./pages/SyncMonitorPage')) },
  { path: '/mapping-review', title: 'Mapping Review', roles: ADMIN, component: lazy(() => import('./pages/MappingReviewPage')) },
  { path: '/anomalies', title: 'Anomaly Detection', roles: ADMIN, component: lazy(() => import('./pages/AnomalyDetectionPage')) },

  { path: '/attendance', title: 'Employee Attendance', roles: ADMIN, component: lazy(() => import('./pages/HrManagementPage')), nav: { group: 'TOOLS', label: 'Employee Attendance', icon: Clock } },
  { path: '/payroll', title: 'Payroll', roles: ADMIN, component: lazy(() => import('./pages/HrManagementPage')), nav: { group: 'TOOLS', label: 'Payroll', icon: Wallet } },
  { path: '/reports', title: 'Reports', roles: ADMIN, component: lazy(() => import('./pages/ReportsPage')), nav: { group: 'TOOLS', label: 'Reports', icon: BarChart3 } },
  { path: '/logs', title: 'System Logs', roles: ADMIN, component: lazy(() => import('./pages/LogsPage')), nav: { group: 'TOOLS', label: 'System Logs', icon: ScrollText } },

  { path: '/hr', title: 'HR Management', roles: ADMIN, component: lazy(() => import('./pages/HrManagementPage')), nav: { group: 'HR & ADMIN', label: 'HR Management', icon: Users } },
  { path: '/admin-inventory', title: 'Admin Inventory', roles: ADMIN, component: lazy(() => import('./pages/AdminInventoryPage')), nav: { group: 'HR & ADMIN', label: 'Admin Inventory', icon: Factory } },

  { path: '/settings', title: 'Settings', roles: ADMIN, component: lazy(() => import('./pages/SettingsPage')), nav: { group: 'bottom', label: 'Settings', icon: Settings } },
  { path: '/database', title: 'Database Configuration', roles: ADMIN, component: lazy(() => import('./pages/DatabaseConnectionPage')) },
  { path: '/subscription', title: 'Subscription', roles: ALL, component: lazy(() => import('./pages/SubscriptionPage')), nav: { group: 'bottom', label: 'Subscription', icon: Gem } },
  { path: '/search', title: 'Global Enterprise Search', roles: ALL, component: lazy(() => import('./pages/GlobalSearchPage')) }
]

export const navGroups: NavGroup[] = ['top', 'EXPLORE', 'SYSTEM', 'TOOLS', 'HR & ADMIN', 'bottom']

export function routeFor(pathname: string): RouteDef | undefined {
  return routes.find((r) => r.path === pathname)
}
