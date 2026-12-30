/** @type {import('next').NextConfig} */
const nextConfig = {
  reactStrictMode: true,
  async rewrites() {
    const controlPlaneUrl = process.env.CONTROL_PLANE_URL || 'http://localhost:8080';
    return [
      {
        source: '/api/:path*',
        destination: `${controlPlaneUrl}/api/:path*`,
      },
    ];
  },
};

export default nextConfig;
