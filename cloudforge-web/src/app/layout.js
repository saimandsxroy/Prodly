import './globals.css';
import ControlPlaneShell from '../components/ControlPlaneShell';

export const metadata = {
  title: 'CloudForge Control Plane',
  description: 'Self-hosted cloud deployment platform powered by FluxCore DAG orchestration',
};

export default function RootLayout({ children }) {
  return (
    <html lang="en" className="dark">
      <body className="min-h-screen bg-forge-bg text-slate-100 antialiased">
        <ControlPlaneShell>{children}</ControlPlaneShell>
      </body>
    </html>
  );
}
