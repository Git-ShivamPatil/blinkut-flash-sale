# Free public front door on Vercel (optional)

The backend runs on the Oracle Always Free server. This tiny Vercel project only proxies
every path to it, so the live link can sit on `*.vercel.app` next to the portfolio, with
Vercel's TLS and CDN in front. It holds no code and no secrets.

```bash
cd deploy/vercel
sed -i '' "s/BACKEND_HOST/<ip-with-dashes>.sslip.io/" vercel.json   # the server's HTTPS host
npx vercel@latest deploy --prod                                      # pick a project name, e.g. blinkut-flash-sale
```

Notes
- Vercel waits up to 120 s for a proxied response, enough for every endpoint including the ops
  copilot.
- Load tests should target the server's own host, not the proxy, so the numbers measure the
  backend.
