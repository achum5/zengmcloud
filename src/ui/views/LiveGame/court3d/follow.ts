// WATCHING SOMEONE ELSE'S SIM, SMOOTHLY.
//
// A device following a league-mate's live game has the whole game already
// (the sim finished before playback started); what it learns from the device
// in charge of simming is only how far along it is, a report every few
// hundred milliseconds that arrives late and unevenly. Running to each
// reported play and stopping there played the game in bursts - a stop at
// every line while the next report was on its way, then a sprint to catch up.
//
// So the follower keeps its own estimate of where the other court is - it
// runs on at the same speed between reports, and never past the play the
// other device hasn't reached yet - and plays a little behind that estimate,
// easing its speed up or down to hold the gap instead of stopping dead.
//
// That is how a device in charge of simming on an older build is followed.
// One that says where its court is gets played along with instead (below).

import type { CourtTimeline } from "./director.ts";
import type { CourtPart } from "./parts.ts";
import { BREAK_BEAT } from "./timeline.ts";
import { runBefore, runCount, runT0, runT1, runToX, runToY } from "./runs.ts";

// How far behind the other court to play (ms of game timeline): enough that
// a late report doesn't run the picture into a wall.
export const FOLLOW_BEHIND = 800;

// The other court's position, run on by dt (ms) at its rate, but never past
// the next play it hasn't shown yet.
export const advanceLead = (
	lead: number,
	target: number,
	dt: number,
	rate: number,
): number => Math.min(target, lead + dt * rate);

// How much faster or slower than the other court to run, from how far
// behind it this one is: steady at FOLLOW_BEHIND, easing toward it.
export const followRate = (lag: number): number =>
	Math.min(2.5, Math.max(0.5, 1 + (lag - FOLLOW_BEHIND) / 1500));

// PLAYING ALONG. The device in charge of simming says more than how far
// along its page is: where its court is in the show (`w`, ms of picture
// played - the same on any device playing the same game at the same speed,
// see Court3D's play.w), and in the game (`t`). So this device plays the
// game itself, the same way - the same speed, the same key plays, the same
// replays - a second behind the other court. Between reports the other
// court is taken to play on as it was; this one eases a touch faster or
// slower to hold the gap, stands still only when it has come up too close
// behind (the other device paused), and cuts only when far behind (joining
// late) or when the two pictures disagree about where the game is (a skip
// on the other device).

// One report from the device in charge of simming: where its court was in
// the show, in the game and in a replay (`rp`, -1 none); its page's cursor;
// whether it was paused; and when, by its clock (`at`) - and when it got
// here, by this one's (`recv`).
export type FollowReport = {
	t: number;
	w: number;
	rp: number;
	cursor: number;
	paused: boolean;
	at: number;
	recv: number;
	// What its court staged (see stagedAs) - absent from older builds.
	fp?: string;
};

// Where this court was, a moment at a time (and, said to whoever plays
// along, what it staged).
export type Shown = { w: number; t: number; rp: number; fp?: string };

// THE SAME GAME, OR NOT. Both courts stage the game from the same
// play-by-play - but a device still on an older build of the app (a tab not
// reloaded since an update) stages it differently, and then no point in one
// show is that point in the other's game: every check disagrees, and the cut
// back to where the other court was comes round again a second later, the
// same few seconds over and over. So a court says what it staged - this, its
// plays' moments to a tenth of a second - and one that staged something else
// is stepped line by line instead of playing along (see Court3D).
//
// A game staged a part at a time (see parts.ts) says its first part's: what
// every court staging it has had since it started, however far on each is
// now.
export const stagedAs = (tl: CourtTimeline & { opening?: number }): string => {
	let h = 0x811c9dc5;
	const add = (x: number) => {
		h ^= Math.round(x) | 0;
		h = Math.imul(h, 0x01000193);
	};
	const to = tl.opening ?? Infinity;
	// (Its own lines: the next part's first, joined live, begins before it
	// ends - see parts.ts, A LIVE JOIN.)
	const beats = tl.beats.filter((b) => b.preStart < to && b.end <= to + 1);
	add(beats.length);
	add(Math.min(tl.end, to) / 100);
	for (const b of beats) {
		add(b.i);
		add(b.actionStart / 100);
		add(b.end / 100);
	}
	for (const [a, b] of tl.fast) {
		if (a < to) {
			add(a / 100);
			add(Math.min(b, to) / 100);
		}
	}
	return (h >>> 0).toString(36);
};

// AND EVERY PART OF IT, AS FAR AS IT IS STAGED - the same game from the
// tip to the end, not only its first part: each part's plays' moments and
// every man's runs through them (to a tenth of a foot), from its first play
// to its last but one. Not from the last play of the part before to its
// first, or into its own last and on to the next's: each man's run there is
// one part's or the other's, or the two joined, as the parts were put
// together (see parts.ts joinTrack) - and a court that has only
// one of the two, a part behind or staged from a part on, was told it was
// showing another game.
// Said with what it opened with and the build that staged it: two courts
// that differ in a part both have are not showing the same game - and if
// the other one's build is the newer, this one is the one to load again.
const partAs = (tl: CourtTimeline, part: CourtPart): string => {
	let h = 0x811c9dc5;
	const add = (x: number) => {
		h ^= Math.round(x) | 0;
		h = Math.imul(h, 0x01000193);
	};
	// (The line it ends on, if that starts a period, is the next part's too -
	// up out of the huddles: see parts.ts's EACH PERIOD BEGINS AFRESH.)
	const beats = tl.beats.filter(
		(b, n) => b.i >= part.from && b.i <= part.to && b.i !== tl.beats[n - 1]?.i,
	);
	const t0 = beats[0]?.actionStart ?? 0;
	const plays = beats.filter((b) => !BREAK_BEAT.test(b.type));
	const t1 = (plays.at(-2) ?? beats.at(-1))?.actionStart ?? 0;
	add(beats.length);
	for (const b of beats) {
		add(b.i);
		add(b.actionStart / 100);
		add(b.end / 100);
	}
	for (const pid of [...tl.tracks.keys()].sort((a, b) => a - b)) {
		const tr = tl.tracks.get(pid)!;
		// (Only the runs of the part, not every run of the game to find them:
		// said of each of forty parts, each time one more came in.)
		const n = runCount(tr);
		for (let k = Math.max(0, runBefore(tr, t0 - 1)); k < n; k++) {
			const m0 = runT0(tr, k);
			if (m0 > t1) {
				break;
			}
			const m1 = runT1(tr, k);
			if (m0 >= t0 && m1 <= t1) {
				add(pid);
				add(m0 / 100);
				add(m1 / 100);
				add(runToX(tr, k) * 10);
				add(runToY(tr, k) * 10);
			}
		}
	}
	return (h >>> 0).toString(36);
};
// A GAME STAGED FROM A PART ON (the part the page went on to, not staged
// yet - see stageCourt.ts PACED): each part is staged the same whatever
// came before it, and put on the end of the game so far as it is, so its
// plays and runs are the very ones a court staging it from the tip has for
// that part (see parts.ts mergeCourt - what goes on as it takes over is
// worked out as it is drawn: evaluate.ts's tookOver). So it says the parts
// it has, each in its place in the game - those before it said as nothing,
// and no opening (it has not staged it) - and is checked against the other
// court's in the parts both have.
const printed = new WeakMap<CourtTimeline, Map<number, string>>();
// (Said of a part once: more of the game put on after it, it says the same.)
export const printedOn = (sofar: CourtTimeline, was: CourtTimeline) => {
	const kept = printed.get(was);
	if (kept) {
		printed.set(sofar, kept);
	}
};
// (`version`: the build's - see window.bbgmVersion.)
export const stagedFully = (
	tl: CourtTimeline & {
		opening?: number;
		upTo?: number;
		from?: number;
		fresh?: number;
		rough?: readonly CourtPart[];
	},
	parts: readonly CourtPart[],
	version: string,
): string => {
	let kept = printed.get(tl);
	if (!kept) {
		kept = new Map();
		printed.set(tl, kept);
	}
	// (From a part on: the part of the first line it takes up - not what it
	// keeps of the line still going on as it takes over, the end of the
	// period before: see parts.ts trimBefore.)
	const took = tl.from ?? tl.fresh;
	const tip = took === undefined;
	const firstLine = tip
		? -Infinity
		: (tl.beats.find((b) => b.preStart >= took && !BREAK_BEAT.test(b.type))
				?.i ?? Infinity);
	const each: string[] = [];
	for (const part of parts) {
		if (part.to >= (tl.upTo ?? Infinity)) {
			break;
		}
		// (Or only laid out: every line where it is, but not what the other
		// court has of it - see director.ts's ROUGH.)
		if (
			part.to < firstLine ||
			tl.rough?.some((other) => other.from === part.from)
		) {
			each.push("");
			continue;
		}
		let h = kept.get(part.from);
		if (h === undefined) {
			h = partAs(tl, part);
			kept.set(part.from, h);
		}
		each.push(h);
	}
	return `${tip ? stagedAs(tl) : ""}|${each.join(",")}@${version}`;
};
// What another court said it staged - a build from before this says its
// first part's alone - and whether it is this one's: the same first part,
// and the same in every later part both have staged. (Where not, the first
// part that differs.) A part one of them has not staged (from a part on,
// see stagedFully) says nothing either way.
const readStaged = (said: string) => {
	const at = said.indexOf("@");
	const head = at < 0 ? said : said.slice(0, at);
	const bar = head.indexOf("|");
	return {
		opening: bar < 0 ? head : head.slice(0, bar),
		parts:
			bar < 0 || bar === head.length - 1 ? [] : head.slice(bar + 1).split(","),
		version: at < 0 ? undefined : said.slice(at + 1),
	};
};
export const sameStaging = (
	theirs: string,
	ours: string,
): { same: boolean; part?: number; version?: string } => {
	const a = readStaged(theirs);
	const b = readStaged(ours);
	if (a.opening !== "" && b.opening !== "" && a.opening !== b.opening) {
		return { same: false, part: 0, version: a.version };
	}
	const n = Math.min(a.parts.length, b.parts.length);
	for (let k = 0; k < n; k++) {
		const x = a.parts[k]!;
		const y = b.parts[k]!;
		if (x !== "" && y !== "" && x !== y) {
			return { same: false, part: k, version: a.version };
		}
	}
	return { same: true, version: a.version };
};
// Whether a build is newer than another (its version is the date and
// minute it was built: see tools/build/generateVersionNumber.ts).
const BUILT = /^\d{4}(?:\.\d{2}){2}\.\d{4}$/;
export const newerBuild = (a: string | undefined, b: string | undefined) =>
	a !== undefined && b !== undefined && BUILT.test(a) && BUILT.test(b) && a > b;

// WHOLE POSSESSIONS OR ON TO THE ACTION (see pacing.ts) - said along with
// what the court staged, the same game either way: a court playing along
// plays it as the other one does. (A build from before this says the
// staging alone, and differs in it besides: stepped line by line.)
const WHOLE = "~w";
export const saidAs = (fp: string | undefined, whole: boolean) =>
	fp !== undefined && whole ? fp + WHOLE : fp;
export const heardAs = (said: string): { fp: string; whole: boolean } =>
	said.endsWith(WHOLE)
		? { fp: said.slice(0, -WHOLE.length), whole: true }
		: { fp: said, whole: false };

export type Follow = {
	// The latest reports, oldest first.
	reports: FollowReport[];
	// The ones not yet checked against what this court showed then.
	checks: FollowReport[];
	shown: Shown[];
	// How far behind where it should be this court is (show ms; ahead is
	// negative), smoothed.
	gap: number;
	holding: boolean;
	// The other court started over (its page reloaded): cut to it.
	restart: boolean;
};

// How far behind the other court to play (show ms): watching together, the
// two screens should look like one - only enough slack that a report a
// little late doesn't run this one into the other's picture.
export const SYNC_BEHIND = 400;
// How long past its last report the other court is taken to keep playing -
// past that, it has stopped (its tab put away, say) until it says so.
const RUN_ON = 3000;
// Within this of the gap, dead on the other court's speed; further off, a
// little faster or slower, but never more than this.
const EASE = 200;
const EASE_GAIN = 2500;
const SLOWEST = 0.8;
const FASTEST = 1.3;
// This much too close behind: stand still until the other court is clear.
const HOLD_AT = 600;
// This far behind: cut to where the other court was.
const SNAP_AT = 3000;
// (How quickly the gap's measure follows each frame's, ms.)
const SMOOTH_MS = 600;
// This far apart about where the game was, at the same point in the show
// (show ms): cut to where the other court was.
export const SYNC_SLIP = 400;
// A report is checked once this court is this far past it, so a cut just
// there (a key play gone on to) is in what it showed either way.
const CHECK_AFTER = 300;
const KEEP_SHOWN = 4000;

export const makeFollow = (): Follow => ({
	reports: [],
	checks: [],
	shown: [],
	gap: 0,
	// (Until it has a gap behind the other court, standing still.)
	holding: true,
	restart: false,
});

export const addReport = (f: Follow, r: FollowReport) => {
	const last = f.reports.at(-1);
	if (last && r.at === last.at) {
		return;
	}
	if (last && r.w < last.w - 1) {
		f.reports = [];
		f.checks = [];
		f.restart = true;
	}
	f.reports.push(r);
	if (f.reports.length > 20) {
		f.reports.shift();
	}
	f.checks.push(r);
	if (f.checks.length > 60) {
		f.checks.shift();
	}
};

// Where the other court is in the show now (this device's clock, ms): on
// from its last report by the time since, less the quickest a report has
// come (which also takes out the difference between the two clocks).
export const otherAt = (f: Follow, now: number): number | undefined => {
	const r = f.reports.at(-1);
	if (!r) {
		return undefined;
	}
	if (r.paused) {
		return r.w;
	}
	let lag = Infinity;
	for (const x of f.reports) {
		lag = Math.min(lag, x.recv - x.at);
	}
	return r.w + Math.min(RUN_ON, Math.max(0, now - r.at - lag));
};

// This frame: how much of the show to play (ms - `dt` at the other court's
// pace), or a cut to where it was.
export const followStep = (
	f: Follow,
	w: number,
	now: number,
	dt: number,
): { ms: number; snap?: FollowReport } => {
	const r = f.reports.at(-1);
	const other = otherAt(f, now);
	if (!r || other === undefined) {
		return { ms: 0 };
	}
	// Paused, it stops on a picture: on to that one, then hold there.
	const goal = r.paused ? other : other - SYNC_BEHIND;
	const off = goal - w;
	if (f.restart || off > SNAP_AT) {
		f.restart = false;
		f.gap = 0;
		f.holding = true;
		// The latest place it was, at or before where this one should be.
		const to = f.reports.findLast((x) => x.w <= goal) ?? r;
		f.checks = f.checks.filter((x) => x.w > to.w);
		f.shown = [];
		return { ms: 0, snap: to };
	}
	f.gap += (off - f.gap) * Math.min(1, dt / SMOOTH_MS);
	let k: number;
	if (r.paused) {
		k = off > 0 ? 1 : 0;
		f.holding = off <= 0;
	} else {
		// (Standing still, it goes again the moment the gap is back - not
		// slowly, from a measure still catching up.)
		if (f.holding ? off > -EASE : f.gap < -HOLD_AT) {
			f.holding = !f.holding;
		}
		if (f.holding) {
			f.gap = off;
		}
		const over = Math.max(0, Math.abs(f.gap) - EASE) / EASE_GAIN;
		k = f.holding
			? 0
			: Math.min(FASTEST, Math.max(SLOWEST, 1 + Math.sign(f.gap) * over));
	}
	// Never past the other court.
	return { ms: Math.min(dt * k, Math.max(0, other - w)) };
};

// What this court showed (each frame, and both sides of a cut).
export const noteShown = (f: Follow, at: Shown) => {
	f.shown.push(at);
	while (f.shown.length > 2 && f.shown[1]!.w < at.w - KEEP_SHOWN) {
		f.shown.shift();
	}
};

// The reports to check now this court has played to `w`.
export const dueChecks = (f: Follow, w: number): FollowReport[] => {
	const due: FollowReport[] = [];
	while (
		f.checks.length > 0 &&
		f.checks[0]!.w <= (f.checks[0]!.paused ? w + 1 : w - CHECK_AFTER)
	) {
		due.push(f.checks.shift()!);
	}
	return due;
};

// Whether this court, at that point in the show, was where the other court
// was - `per` being how many game (or replay) ms a show ms is there. A
// report from before what this court remembers can't be checked: it agrees.
export const agrees = (
	f: Follow,
	r: FollowReport,
	per: (t: number, rp: number) => number,
): boolean => {
	const near = (x: Shown) => {
		if (x.rp >= 0 !== r.rp >= 0) {
			return false;
		}
		const scale = per(r.t, r.rp);
		const dw = r.w - x.w;
		return r.rp >= 0
			? Math.abs(x.t - r.t) < 1 &&
					Math.abs(x.rp + dw * scale - r.rp) <= SYNC_SLIP * scale
			: Math.abs(x.t + dw * scale - r.t) <= SYNC_SLIP * scale;
	};
	const { shown } = f;
	if (shown.length === 0 || shown[0]!.w > r.w) {
		return true;
	}
	// The moments either side of it (and every moment at it, both sides of
	// any cut there - or of a replay ending).
	for (let i = 0; i < shown.length; i++) {
		const x = shown[i]!;
		const next = shown[i + 1];
		if (
			(Math.abs(x.w - r.w) <= 1 || (x.w <= r.w && (!next || next.w >= r.w))) &&
			(near(x) || (next !== undefined && near(next)))
		) {
			return true;
		}
	}
	return false;
};

// Cut to where the other court was.
export const cutTo = (f: Follow, r: FollowReport) => {
	f.checks = f.checks.filter((x) => x.w > r.w);
	f.shown = [];
	f.gap = 0;
	f.holding = true;
};
