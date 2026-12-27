# Taking screenshots

1. Start the system with `docker compose up` and let it run for at least 5 minutes, so the charts have data and some alerts have opened.
2. Open http://localhost:8080 in a window about 1440 pixels wide.
3. Click an open alert to select its vehicle. Fuel drops and overspeeding give the clearest charts.
4. Choose the **5 min** or **15 min** range.
5. Capture the page. In Chrome or Edge, press `F12`, then `Ctrl+Shift+P`, and run **Capture screenshot**. For dark mode, first run **Emulate CSS prefers-color-scheme: dark**.
6. Save the image as `docs/images/dashboard.png`. The README shows that file.

Before publishing a screenshot:

- Keep the "© OpenStreetMap contributors" text on the map visible. The map licence requires it.
- Check that no other browser tabs, bookmarks or personal details are visible.

To show a problem sooner, start the vehicles with more frequent incidents. Add `SIMULATOR_INCIDENT_INTERVAL: 3m` to the simulator's `environment` in `compose.yaml`, then remove it afterwards.
