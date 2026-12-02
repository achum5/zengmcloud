// THE PAGE FIRST, THE TEAM DAY PICTURE AFTER IT (see TeamDay.tsx): the
// picture waits for the page's spare moments - never the page for it.

// When somebody last did something on the page (tapped, typed, scrolled).
let lastInput = -Infinity;
let watching = false;
const INPUTS = [
	"pointerdown",
	"keydown",
	"wheel",
	"touchstart",
	"scroll",
] as const;
const touched = () => {
	lastInput = performance.now();
	for (const f of onInput) {
		f();
	}
};
const onInput = new Set<() => void>();
const watch = () => {
	if (watching || typeof window === "undefined") {
		return;
	}
	watching = true;
	for (const t of INPUTS) {
		window.addEventListener(t, touched, { passive: true, capture: true });
	}
};

// (Something done on the page in the last `ms`.)
export const touchedIn = (ms: number) => {
	watch();
	return performance.now() - lastInput < ms;
};

// Each time something is done on the page - the way to stop being told.
export const onTouched = (f: () => void) => {
	watch();
	onInput.add(f);
	return () => {
		onInput.delete(f);
	};
};

// Once nothing has been done on the page for `ms` and its thread has not
// been held up in that time either (a timer late is the thread busy: the
// page still putting itself together).
export const whenQuiet = (ms: number, signal?: AbortSignal): Promise<void> =>
	new Promise((done, failed) => {
		watch();
		const TICK = 100;
		let since = performance.now();
		let at = since;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const tick = () => {
			const now = performance.now();
			if (now - at > TICK + 50 || touchedIn(ms)) {
				since = now;
			}
			at = now;
			if (now - since >= ms) {
				done();
				return;
			}
			timer = setTimeout(tick, TICK);
		};
		timer = setTimeout(tick, TICK);
		signal?.addEventListener("abort", () => {
			clearTimeout(timer);
			failed(signal.reason);
		});
	});

// A spare moment of the page's (its thread free, nothing being done on it
// lately): how long is left of it, ms - at most `budget`, so a tap the moment
// it starts is answered in time. (As long as the browser says the page has
// nothing else to do, up to that: a page sitting still lends it most of its
// time, a busy one hardly any.)
const ric = typeof requestIdleCallback === "function";
// (Safari's share of a frame, ms: see below.)
const SAFARI_SLICE = 11;
export const idleSlice = (budget = 24): Promise<() => number> =>
	new Promise((done) => {
		const go = (deadline?: IdleDeadline) => {
			if (touchedIn(500)) {
				setTimeout(later, 250);
				return;
			}
			const t0 = performance.now();
			done(() =>
				Math.min(
					(ric ? budget : SAFARI_SLICE) - (performance.now() - t0),
					deadline ? deadline.timeRemaining() : Infinity,
				),
			);
		};
		const later = () => {
			if (ric) {
				requestIdleCallback(go, { timeout: 2000 });
			} else {
				// (No such thing in Safari: just after the page's next frame
				// is drawn, a share of the time to the one after - not a
				// sliver every so often, which had a phone a minute at it.)
				requestAnimationFrame(() => {
					setTimeout(go, 0);
				});
			}
		};
		later();
	});
