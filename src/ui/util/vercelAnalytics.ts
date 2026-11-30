import { computeRoute, inject, pageview } from "@vercel/analytics";

// Vercel Web Analytics: visitors and page views in the Vercel dashboard.
//
// Page views are sent by hand from the router's navigationEnd, like the GA
// page_view, rather than by the script's own pushState tracking. That way the
// refreshes that redraw a page while simming (noTrack) are never counted, and
// each view carries a route like /l/[lid]/roster/[abbrev]/[season] so the same
// page groups together across leagues.
//
// The script is small, loads deferred after the first page is up, and does
// nothing between navigations, so it costs nothing in a 3D game. Its requests
// go to /_vercel/insights on this origin; the service worker leaves them alone
// (not navigations, not precached).

// Local builds (dev server, preview, tests) have no /_vercel/insights.
const enabled =
	typeof location !== "undefined" &&
	location.hostname !== "localhost" &&
	location.hostname !== "127.0.0.1" &&
	!location.hostname.endsWith(".test");

let injected = false;

export const trackVercelPageview = (
	path: string,
	params: Record<string, string | undefined>,
) => {
	if (!enabled) {
		return;
	}

	if (!injected) {
		injected = true;
		inject({
			mode: "production",
			disableAutoTrack: true,
		});
	}

	const pathname = path.split(/[#?]/)[0]!;

	const definedParams: Record<string, string> = {};
	for (const [key, value] of Object.entries(params)) {
		if (value !== undefined) {
			definedParams[key] = value;
		}
	}

	pageview({
		route: computeRoute(pathname, definedParams),
		path: pathname,
	});
};
