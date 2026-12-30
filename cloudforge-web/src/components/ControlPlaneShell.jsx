'use client';

import { useCallback, useEffect, useState } from 'react';
import Link from 'next/link';
import { usePathname } from 'next/navigation';
import {
  Activity,
  Boxes,
  Cpu,
  GitBranch,
  LayoutDashboard,
  RefreshCw,
  Server,
  ShieldAlert,
  Terminal,
} from 'lucide-react';

const NAV_ITEMS = [
  { href: '/', label: 'Overview', icon: LayoutDashboard },
  { href: '#projects', label: 'Projects', icon: Boxes, phase: 'Phase 2+' },
  { href: '#dag-runs', label: 'DAG Runs', icon: GitBranch, phase: 'Phase 2+' },
  { href: '#workers', label: 'Worker Pool', icon: Server, phase: 'Phase 2+' },
  { href: '#incidents', label: 'AI SRE', icon: ShieldAlert, phase: 'Phase 3+' },
];

function StatusDot({ status }) {
  const color =
    status === 'UP'
      ? 'bg-emerald-400 shadow-[0_0_8px_rgba(52,211,153,0.7)]'
      : status === 'DEGRADED'
        ? 'bg-amber-400 shadow-[0_0_8px_rgba(251,191,36,0.7)]'
        : 'bg-rose-500 shadow-[0_0_8px_rgba(244,63,94,0.7)]';

  return <span className={`inline-block h-2 w-2 rounded-full ${color}`} />;
}

export default function ControlPlaneShell({ children }) {
  const pathname = usePathname();
  const [health, setHealth] = useState({
    loading: true,
    status: 'CONNECTING',
    checks: {},
    javaVersion: null,
    virtualThreadsEnabled: null,
    lastChecked: null,
  });

  const fetchHealth = useCallback(async () => {
    try {
      const response = await fetch('/api/v1/health', { cache: 'no-store' });
      const payload = await response.json();
      setHealth({
        loading: false,
        status: payload.status || (response.ok ? 'UP' : 'DEGRADED'),
        checks: payload.checks || {},
        javaVersion: payload.javaVersion || null,
        virtualThreadsEnabled: payload.virtualThreadsEnabled ?? null,
        lastChecked: new Date().toLocaleTimeString(),
      });
    } catch {
      setHealth((prev) => ({
        ...prev,
        loading: false,
        status: 'OFFLINE',
        checks: {},
        lastChecked: new Date().toLocaleTimeString(),
      }));
    }
  }, []);

  useEffect(() => {
    fetchHealth();
    const timer = setInterval(fetchHealth, 10000);
    return () => clearInterval(timer);
  }, [fetchHealth]);

  const pgStatus = health.checks?.postgres?.status || 'UNKNOWN';
  const redisStatus = health.checks?.redis?.status || 'UNKNOWN';

  return (
    <div className="flex min-h-screen bg-forge-bg text-slate-100">
      <aside className="flex w-64 shrink-0 flex-col border-r border-forge-border bg-forge-panel">
        <div className="flex h-16 items-center gap-3 border-b border-forge-border px-5">
          <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-sky-500/15 text-sky-400 ring-1 ring-sky-500/30">
            <Cpu className="h-5 w-5" />
          </div>
          <div>
            <div className="text-sm font-semibold tracking-tight text-white">CloudForge</div>
            <div className="text-[11px] font-mono text-slate-400">FluxCore Engine v0.1</div>
          </div>
        </div>

        <nav className="flex-1 space-y-1 p-3">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const isActive = pathname === item.href;
            return (
              <Link
                key={item.label}
                href={item.href}
                className={`flex items-center justify-between rounded-md px-3 py-2 text-sm transition ${
                  isActive
                    ? 'bg-sky-500/15 text-sky-300 ring-1 ring-sky-500/30'
                    : 'text-slate-400 hover:bg-forge-elevated hover:text-slate-200'
                }`}
              >
                <span className="flex items-center gap-2.5">
                  <Icon className="h-4 w-4" />
                  <span>{item.label}</span>
                </span>
                {item.phase && (
                  <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] font-mono text-slate-400">
                    {item.phase}
                  </span>
                )}
              </Link>
            );
          })}
        </nav>

        <div className="border-t border-forge-border p-4 text-xs text-slate-400">
          <div className="flex items-center gap-2 font-mono text-slate-300">
            <Terminal className="h-3.5 w-3.5 text-sky-400" />
            <span>Phase 1: Foundation</span>
          </div>
          <p className="mt-1.5 leading-relaxed text-slate-500">
            Java 21 Virtual Threads, Protobuf gRPC, Flyway pgvector &amp; FluxCore DSA.
          </p>
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex h-16 items-center justify-between border-b border-forge-border bg-forge-panel/70 px-6 backdrop-blur">
          <div className="flex items-center gap-3">
            <Activity className="h-4 w-4 text-sky-400" />
            <span className="text-sm font-medium text-slate-200">Control Plane Telemetry</span>
            <span className="rounded border border-forge-border bg-forge-elevated px-2 py-0.5 font-mono text-[11px] text-slate-400">
              /api/v1/health
            </span>
          </div>

          <div className="flex items-center gap-3">
            <div className="hidden items-center gap-2 rounded-md border border-forge-border bg-forge-elevated px-2.5 py-1 text-xs md:flex">
              <StatusDot status={pgStatus} />
              <span className="font-mono text-slate-300">PG: {pgStatus}</span>
              {health.checks?.postgres?.latencyMs !== undefined && (
                <span className="font-mono text-slate-500">{health.checks.postgres.latencyMs}ms</span>
              )}
            </div>

            <div className="hidden items-center gap-2 rounded-md border border-forge-border bg-forge-elevated px-2.5 py-1 text-xs md:flex">
              <StatusDot status={redisStatus} />
              <span className="font-mono text-slate-300">Redis: {redisStatus}</span>
              {health.checks?.redis?.latencyMs !== undefined && (
                <span className="font-mono text-slate-500">{health.checks.redis.latencyMs}ms</span>
              )}
            </div>

            <div className="flex items-center gap-2 rounded-md border border-forge-border bg-forge-elevated px-3 py-1 text-xs font-mono">
              <StatusDot status={health.status} />
              <span className="text-slate-200">API: {health.status}</span>
            </div>

            <button
              type="button"
              onClick={fetchHealth}
              title="Refresh control plane health"
              className="inline-flex items-center gap-1.5 rounded-md border border-forge-border bg-forge-elevated px-2.5 py-1 text-xs text-slate-300 transition hover:border-sky-500/40 hover:text-white"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${health.loading ? 'animate-spin' : ''}`} />
              <span>Probe</span>
            </button>
          </div>
        </header>

        <main className="flex-1 overflow-y-auto p-6">{children}</main>
      </div>
    </div>
  );
}
