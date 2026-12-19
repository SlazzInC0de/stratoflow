# StratoFlow dashboard

A live view of the streaming pipeline: a fixed map of India with state borders and the sensor fleet coloured on the CPCB PM2.5 bands, packets flowing through Event Hubs and the Function into the lake or the dead-letter store, a ground-truth ledger, and chaos controls to break it.

- The sensor list at the top right of the map opens any sensor without a mouse.
- **Demo fleet** runs in the browser: the same fault injection and dedup / watermark logic as `emulator/` and `pipeline/`, ported to JavaScript so anyone can play with it without an Azure bill.
- **Live Azure** connects to the Function app's SignalR `negotiate` endpoint and shows real batch stats from `stratoflow_stream`. The map keeps showing the demo fleet, since batch stats carry no per-device data.

```bash
npm install
npm run dev                 # http://localhost:5173
npm run build               # static site in dist/ (Azure Static Web Apps)
SINGLE=1 npm run build      # one self-contained HTML file in dist-single/
node scripts/build-land.mjs <ne_10m_admin_0_countries_ind.geojson>            # country borders
node scripts/build-states.mjs <ne_10m_admin_1_states_provinces_lines.geojson> # state borders
```

The map uses Natural Earth's India point-of-view boundaries (`ne_10m_admin_0_countries_ind`), i.e. borders as recognised by India, clipped and simplified by `scripts/build-land.mjs`. State and union-territory lines come from Natural Earth's admin-1 boundary lines (`scripts/build-states.mjs`). Both datasets are public domain.

Live mode never shows a 0 it has not measured: pipeline numbers stay a dash until Azure sends its first batch, and while the Azure resources are paused the panel shows the last recorded live run instead.
