'use client';

import { useEffect, useState } from 'react';
import { CheckCircle2, Database, GitBranch, Layers, Radio, ServerCrash } from 'lucide-react';

const CAPABILITY_CARDS = [
  {
    title: 'FluxCore DAG Engine',
    detail: '3-color iterative CycleDetector, O(out-degree) KahnTopologicalScheduler, CriticalPathCalculator, SHA-256 ConsistentHashRing (150 vnodes), and indexed RetryDelayHeap.',
    badge: 'Pure Java 21',
    icon: GitBranch,
  },
  {
    title: 'Protobuf v3 gRPC Contracts',
    detail: 'Bidirectional WorkerOrchestrator.ConnectWorker stream with WorkerRegistration, Heartbeat, LogChunk, StepResult, CancelTask, and fenced TaskAssignment.',
    badge: 'cloudforge-proto',
    icon: Radio,
  },
  {
    title: 'PostgreSQL 16 + pgvector',
    detail: 'Flyway V1 schema with projects, deployments, dag_runs, fenced/versioned dag_nodes, deployment_configs, and hybrid GIN + HNSW incident_reports.',
    badge: 'Flyway Managed',
    icon: Database,
  },
  {
    title: 'Control Plane & Worker Shell',
    detail: 'Spring Boot 3.4.5 with Virtual Threads enabled, sealed FSM transition validator, Resilience4j, OpenTelemetry/Prometheus, and structured JSON MDC logs.',
    badge: 'Spring Boot 3.4',
    icon: Layers,
  },
];

export default function HomePage() {
  const [healthPayload, setHealthPayload] = useState(null);
  const [error, setError] = useState(null);

  useEffect(() => {
    let active = true;
    fetch('/api/v1/health', { cache: 'no-store' })
      .then(async (res) => {
        const data = await res.json();
        if (active) {
          setHealthPayload(data);
          setError(null);
        }
      })
      .catch((err) => {
        if (active) {
          setError(err?.message || 'Control plane unreachable at /api/v1/health');
        }
      });
    return () => {
      active = false;
    };
  }, []);

  return (
    <div className="mx-auto max-w-6xl space-y-6">
      <section className="rounded-xl border border-forge-border bg-forge-panel p-6">
        <div className="flex flex-col justify-between gap-4 md:flex-row md:items-center">
          <div>
            <span className="inline-flex items-center rounded-full bg-sky-500/10 px-2.5 py-0.5 font-mono text-xs text-sky-400 ring-1 ring-sky-500/30">
              PHASE 1 FOUNDATION
            </span>
            <h1 className="mt-2 text-2xl font-semibold tracking-tight text-white">
              CloudForge Distributed Orchestration Control Plane
            </h1>
            <p className="mt-1 text-sm text-slate-400">
              Next.js App Router JavaScript console connected via rewrite proxy to Spring Boot Control Plane.
            </p>
          </div>
          <div className="flex items-center gap-3 rounded-lg border border-forge-border bg-forge-elevated px-4 py-3 font-mono text-xs">
            {healthPayload?.status === 'UP' ? (
              <CheckCircle2 className="h-5 w-5 text-emerald-400" />
            ) : (
              <ServerCrash className="h-5 w-5 text-amber-400" />
            )}
            <div>
              <div className="text-slate-400">Readiness Probe</div>
              <div className="text-sm font-semibold text-white">
                {healthPayload ? healthPayload.status : error ? 'OFFLINE' : 'PROBING...'}
              </div>
            </div>
          </div>
        </div>
      </section>

      <section className="grid gap-4 md:grid-cols-2">
        {CAPABILITY_CARDS.map((card) => {
          const Icon = card.icon;
          return (
            <div
              key={card.title}
              className="rounded-xl border border-forge-border bg-forge-panel p-5 transition hover:border-sky-500/40"
            >
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-2.5">
                  <div className="rounded-lg bg-sky-500/10 p-2 text-sky-400">
                    <Icon className="h-4 w-4" />
                  </div>
                  <h2 className="text-sm font-semibold text-white">{card.title}</h2>
                </div>
                <span className="rounded bg-forge-elevated px-2 py-0.5 font-mono text-[11px] text-slate-300">
                  {card.badge}
                </span>
              </div>
              <p className="mt-3 text-sm leading-relaxed text-slate-400">{card.detail}</p>
            </div>
          );
        })}
      </section>

      <section className="rounded-xl border border-forge-border bg-forge-panel p-5">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold text-white">Live `/api/v1/health` Payload</h2>
          <span className="font-mono text-xs text-slate-500">Proxied to CONTROL_PLANE_URL</span>
        </div>
        <pre className="mt-3 overflow-x-auto rounded-lg border border-forge-border bg-forge-bg p-4 font-mono text-xs text-slate-300">
          {healthPayload
            ? JSON.stringify(healthPayload, null, 2)
            : JSON.stringify(
                {
                  status: 'OFFLINE',
                  message: error || 'Start cloudforge-control-plane on :8080 and infra via Docker Compose',
                },
                null,
                2
              )}
        </pre>
      </section>
    </div>
  );
}
