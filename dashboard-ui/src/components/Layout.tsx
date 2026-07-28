import React, { useState } from 'react'
import { NavLink, Outlet } from 'react-router-dom'
import {
  LayoutDashboard,
  FileText,
  Images,
  BarChart2,
  Cpu,
  ChevronLeft,
  ChevronRight,
} from 'lucide-react'

const NAV = [
  { to: '/',         label: 'Overview',   icon: LayoutDashboard, exact: true },
  { to: '/documents', label: 'Documentos', icon: FileText },
  { to: '/gallery',   label: 'Galeria UV', icon: Images },
  { to: '/reports',   label: 'Relatórios', icon: BarChart2 },
  { to: '/pipeline',  label: 'Pipeline',   icon: Cpu },
]

export default function Layout() {
  const [collapsed, setCollapsed] = useState(false)

  return (
    <div className="flex h-screen overflow-hidden">
      {/* ── Sidebar ─────────────────────────────────────────── */}
      <aside
        className={`
          relative flex flex-col bg-[#0f172a] transition-all duration-300 ease-in-out
          ${collapsed ? 'w-[60px]' : 'w-[220px]'}
        `}
      >
        {/* Logo */}
        <div className="flex items-center gap-3 px-4 h-16 border-b border-white/10 shrink-0">
          <div className="flex items-center justify-center w-8 h-8 bg-brand-600 rounded-lg shrink-0">
            <span className="text-white text-sm font-bold">AK</span>
          </div>
          {!collapsed && (
            <span className="text-white font-semibold text-sm whitespace-nowrap overflow-hidden">
              AK Passport
            </span>
          )}
        </div>

        {/* Nav */}
        <nav className="flex-1 px-2 py-4 space-y-1 overflow-y-auto">
          {NAV.map(({ to, label, icon: Icon, exact }) => (
            <NavLink
              key={to}
              to={to}
              end={exact}
              className={({ isActive }) =>
                `sidebar-link ${isActive ? 'active' : ''}`
              }
              title={collapsed ? label : undefined}
            >
              <Icon size={18} className="shrink-0" />
              {!collapsed && <span>{label}</span>}
            </NavLink>
          ))}
        </nav>

        {/* Version */}
        {!collapsed && (
          <div className="px-4 py-3 border-t border-white/10">
            <p className="text-slate-600 text-xs">v1.0 · ak-passport-pipeline</p>
          </div>
        )}

        {/* Collapse toggle */}
        <button
          onClick={() => setCollapsed(c => !c)}
          className="absolute -right-3 top-1/2 -translate-y-1/2 z-10 flex items-center justify-center w-6 h-6 bg-slate-700 hover:bg-brand-600 text-white rounded-full shadow-lg transition-colors"
        >
          {collapsed ? <ChevronRight size={12} /> : <ChevronLeft size={12} />}
        </button>
      </aside>

      {/* ── Main content ────────────────────────────────────── */}
      <main className="flex-1 overflow-y-auto bg-slate-50">
        <Outlet />
      </main>
    </div>
  )
}
