import type { ReactNode } from 'react'
import { HeadContent, Link, Outlet, Scripts, createRootRoute, useRouterState } from '@tanstack/react-router'
import {
  Database,
  FlaskConical,
  Gauge,
  ListFilter,
  PauseCircle,
  ShieldCheck,
  Server,
  TriangleAlert,
} from 'lucide-react'
import { getDashboardStatus } from '../server/functions'
import appStyles from '../styles.css?url'

const navItems = [
  { to: '/', label: 'Overview', icon: Gauge },
  { to: '/queues', label: 'Queues', icon: PauseCircle },
  { to: '/jobs', label: 'Jobs', icon: ListFilter },
  { to: '/failures', label: 'Failures', icon: TriangleAlert },
  { to: '/workers', label: 'Workers', icon: Server },
  { to: '/ops', label: 'Postgres Ops', icon: Database },
] as const

export const Route = createRootRoute({
  head: () => ({
    meta: [
      { charSet: 'utf-8' },
      { name: 'viewport', content: 'width=device-width, initial-scale=1' },
      { title: '@qffect/dashboard' },
    ],
    links: [{ rel: 'stylesheet', href: appStyles }],
  }),
  loader: () => getDashboardStatus(),
  component: RootComponent,
})

function RootComponent() {
  return (
    <RootDocument>
      <AppShell />
    </RootDocument>
  )
}

function RootDocument({ children }: Readonly<{ children: ReactNode }>) {
  return (
    <html lang="en">
      <head>
        <HeadContent />
      </head>
      <body>
        {children}
        <Scripts />
      </body>
    </html>
  )
}

function AppShell() {
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const status = Route.useLoaderData()

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <strong>qffect</strong>
          <span>Queue control panel</span>
        </div>
        <nav className="nav" aria-label="Dashboard">
          {navItems.map((item) => {
            const Icon = item.icon
            const current = item.to === '/' ? pathname === '/' : pathname.startsWith(item.to)
            return (
              <Link key={item.to} to={item.to} aria-current={current ? 'page' : undefined}>
                <Icon aria-hidden="true" />
                <span>{item.label}</span>
              </Link>
            )
          })}
        </nav>
        <div className="source-status">
          {status.mode === 'postgres' ? (
            <span className="status-pill info" title="Reading from the configured Postgres source.">
              <Database aria-hidden="true" />
              Postgres source
            </span>
          ) : (
            <span
              className="status-pill warning"
              title="Showing built-in demo data, not a database. Set QFFECT_DASHBOARD_POSTGRES_URL to read from Postgres."
            >
              <FlaskConical aria-hidden="true" />
              Demo data
            </span>
          )}
          {status.readOnly ? (
            <span className="status-pill warning" title="Mutating controls are disabled by dashboard read-only policy.">
              <ShieldCheck aria-hidden="true" />
              Read-only
            </span>
          ) : null}
        </div>
      </aside>
      <main className="main">
        <Outlet />
      </main>
    </div>
  )
}
