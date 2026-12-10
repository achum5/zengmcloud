// THE PAGE'S OWN DRAWING, TIMED FOR THE FRAME RATE METER (see gpu/meter.ts):
// how long the live game's page (and the 3D court in it) took to render and
// commit since the meter last looked - the time between frames that is
// neither the picture's work nor the card's. Timed from the outermost of
// the two that rendered to its layout effect (the other inside it then).

let since: number | undefined;
let took = 0;
// (A render never committed - thrown away, or waiting on something - is
// let go of after this long, ms.)
const STALE_MS = 2000;

// At the top of a render: whether this render is the one timed.
export const renderBegins = (): boolean => {
	const now = performance.now();
	if (since !== undefined && now - since < STALE_MS) {
		return false;
	}
	since = now;
	return true;
};

// In its layout effect (after the page's changes are in): how long this one
// took (ms), if it was timed.
export const renderEnds = (): number | undefined => {
	if (since === undefined) {
		return undefined;
	}
	const ms = performance.now() - since;
	took += ms;
	since = undefined;
	return ms;
};

// A render this long (ms) or longer, not one told in the last second: to
// be told in the 3D log.
const LONG_MS = 40;
let longSaid = -Infinity;
export const renderLong = (ms: number | undefined): ms is number => {
	const now = performance.now();
	if (ms === undefined || ms < LONG_MS || now - longSaid < 1000) {
		return false;
	}
	longSaid = now;
	return true;
};

// Since the last look.
export const renderTaken = (): number => {
	const ms = took;
	took = 0;
	return ms;
};

// THE PAGE UNDER THE COURT (see gamecast AsFeed): drawn as work that can
// wait, in slices with the picture's frames in between - but put in (its
// changes to the page, and what reads the page's layout after them) all at
// once. That part timed: into the page's time, and a long one told (see
// renderLong).
let feedFrom: number | undefined;
export const feedBegins = () => {
	feedFrom = performance.now();
};
export const feedEnds = (): number | undefined => {
	if (feedFrom === undefined) {
		return undefined;
	}
	const ms = performance.now() - feedFrom;
	took += ms;
	feedFrom = undefined;
	return ms;
};
