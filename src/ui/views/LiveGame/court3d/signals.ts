import type { BallSeg, CourtTimeline, Gesture, Track } from "./director.ts";
import { floorSpotTo, liveSeg } from "./evaluate.ts";
import { COURT_H, rimX, switchedAt, withBaskets } from "./geometry.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./stepper.ts";

// WHAT HE SAYS WITH HIS HANDS DURING PLAY. Nobody on an NBA floor plays in
// silence: a man with room shows his hands for it, a man rolling to the rim
// puts one up, the screener's man points out where it is coming, two who have
// just switched each point at the one they have now, a helper has an arm at
// the ball and an arm at his man, the man bringing it up holds up the play
// and sends a teammate to his spot. (The 2025 Cup final, 14 stretches of 8 s
// counted by eye: about 2.2 a man a minute - the man with the ball 4.4, his
// mates 1.9, the men guarding them 1.8 - mostly .3-.8 s, the arm half bent.)
//
// All of it is read off what is really happening, once everybody's way
// through the play is settled, whoever staged it: who has room, who has whom,
// who is about to go where. So it is the same on every device and however
// the game is cut in parts: a possession says the same whatever came before
// it. Nothing is moved and nothing drawn from the game's luck; how an arm
// looks saying it is signalArms.ts's.

export type Signal =
	// A finger at a man or a spot.
	| "point"
	// Calling for it: a hand up, or both shown at his chest.
	| "hand"
	| "show"
	// His man sealed on his back: the far hand up for it.
	| "seal"
	// An arm at the ball and an arm at his man.
	| "guide"
	// Come on up; go on through; easy now.
	| "wave"
	| "sweep"
	| "settle"
	// The play, held up for everybody.
	| "play";

// Looked at so often (ms).
const STEP = 200;
const at = (seconds: number) => Math.round((seconds * 1000) / STEP);
// How long each is up (ms), the shortest and the longest.
const LASTS: Record<Signal, [number, number]> = {
	point: [520, 1050],
	hand: [600, 1300],
	show: [550, 1200],
	seal: [900, 1900],
	guide: [700, 1700],
	wave: [600, 1000],
	sweep: [600, 950],
	settle: [650, 1150],
	play: [900, 1700],
};
// Cut off by what he does next, still worth saying at this long (ms).
const LEAST = 420;
// A man says one thing at a time, and leaves it a while (ms) - half as long
// again the quiet ones, half as long the talkers.
const REST = 2100;
// (Not so long the one running the play: he has the most to say.)
const RUNS_IT = new Set<Signal>(["wave", "sweep", "settle", "play"]);
// At most this many arms up saying something at once.
const AT_ONCE = 3;
// And no two of them start within this (ms) of each other.
const APART = 130;

type Who = { tr: Track; talk: number };
type Said = {
	who: Who;
	t: number;
	say: Signal;
	// How surely he says it (0-1), before how much of a talker he is.
	p: number;
	at?: Gesture["at"];
	to?: number;
	// (How long it can go on, at the most: whatever it is about is over.)
	till?: number;
};
type Level = (pid: number, keys: RatingKey[]) => number | undefined;

// One team's possession: from when it has the ball till it doesn't.
type Possession = { t0: number; t1: number; team: Track["team"] };

const holderOf = (s: BallSeg): number | undefined =>
	s.kind === "hold"
		? s.pid
		: s.kind === "fly" && "pid" in s.from
			? s.from.pid
			: undefined;

// The last of `list` begun by t.
const lastBy = (list: readonly { t0: number }[], t: number): number => {
	let lo = 0;
	let hi = list.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t0 <= t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo - 1;
};

const possessionsOf = (tl: CourtTimeline, from: number): Possession[] => {
	const out: Possession[] = [];
	// (Nobody has anything to call at the line.)
	const lines = tl.beats.filter((b) => b.type === "ft" || b.type === "missFt");
	let li = 0;
	let now: Possession | undefined;
	// (Nor with the game given up on: see letUp.ts.)
	const till = tl.letUp?.t0 ?? Infinity;
	const over = () => {
		if (now) {
			now.t1 = Math.min(now.t1, till);
		}
		if (now && now.t1 > from && now.t1 - now.t0 >= 1500) {
			out.push(now);
		}
		now = undefined;
	};
	for (const [i, s] of tl.ball.entries()) {
		const end = tl.ball[i + 1]?.t0 ?? tl.end;
		if (end <= from) {
			continue;
		}
		while (li < lines.length && lines[li]!.end <= s.t0) {
			li += 1;
		}
		const pid = holderOf(s);
		const team =
			pid === undefined || pid < 0 ? undefined : tl.tracks.get(pid)?.team;
		if (
			!liveSeg(tl.ball, i) ||
			("dead" in s && s.dead) ||
			(lines[li] && lines[li]!.preStart <= s.t0)
		) {
			over();
			continue;
		}
		// (A bounce pass, up off the floor: still theirs.)
		if (team === undefined) {
			if (now) {
				now.t1 = end;
			}
			continue;
		}
		if (now?.team !== team) {
			over();
			now = { t0: s.t0, t1: end, team };
		}
		now!.t1 = end;
	}
	over();
	return out;
};

// WHERE EVERYBODY IS, all through a possession, at every step of it: ten men
// (kept and used again for the next one, nothing made for each).
const MEN = 10;
let xs: Float32Array[] = [];
let ys: Float32Array[] = [];
let has = new Int32Array(0);
// Who each man has (among the ten), as it goes on.
let mans: Int8Array[] = [];
let room = 0;
const roomFor = (n: number) => {
	if (n <= room) {
		return;
	}
	room = Math.max(256, n * 2);
	xs = Array.from({ length: MEN }, () => new Float32Array(room));
	ys = Array.from({ length: MEN }, () => new Float32Array(room));
	mans = Array.from({ length: MEN }, () => new Int8Array(room));
	has = new Int32Array(room);
};

// WHO HAS WHOM. Every way five can have five, and the one that has them
// nearest the men they would have - between him and the rim - over the last
// second or so; another only once it is clearly the better.
const waysOf = (n: number): number[][] => {
	if (n === 0) {
		return [[]];
	}
	return waysOf(n - 1).flatMap((w) =>
		Array.from({ length: n }, (_, k) => [
			...w.slice(0, k),
			n - 1,
			...w.slice(k),
		]),
	);
};
let WAYS: number[][] | undefined;
const GOAL_SIDE = 3;
const HAD_MS = 900;
const CLEARLY = 6;
const had = new Float64Array(25);
const whoHasWhom = (n: number, rim: number) => {
	WAYS ??= waysOf(5);
	const keep = Math.exp(-STEP / HAD_MS);
	let way: number[] | undefined;
	for (let i = 0; i < n; i++) {
		for (let o = 0; o < 5; o++) {
			const ox = xs[o]![i]!;
			const oy = ys[o]![i]!;
			const rx = rim - ox;
			const ry = COURT_H / 2 - oy;
			const r = Math.max(1, Math.hypot(rx, ry));
			const k = Math.min(GOAL_SIDE, r / 2) / r;
			for (let d = 0; d < 5; d++) {
				const far = Math.min(
					30,
					Math.hypot(
						ox + rx * k - xs[5 + d]![i]!,
						oy + ry * k - ys[5 + d]![i]!,
					),
				);
				const j = d * 5 + o;
				had[j] = i === 0 ? far : had[j]! * keep + far * (1 - keep);
			}
		}
		const costs = (w: number[]) =>
			had[w[0]!]! +
			had[5 + w[1]!]! +
			had[10 + w[2]!]! +
			had[15 + w[3]!]! +
			had[20 + w[4]!]!;
		let best = way;
		let least = way ? costs(way) - CLEARLY : Infinity;
		for (const w of WAYS) {
			const c = costs(w);
			if (c < least) {
				least = c;
				best = w;
			}
		}
		way = best!;
		for (let d = 0; d < 5; d++) {
			mans[5 + d]![i] = way[d]!;
			mans[way[d]!]![i] = 5 + d;
		}
	}
};

const apart = (a: number, b: number, i: number, j = i) =>
	Math.hypot(xs[a]![i]! - xs[b]![j]!, ys[a]![i]! - ys[b]![j]!);
const goneBy = (a: number, i: number, j: number) => apart(a, a, i, j);
// How fast he is going over the step from i (feet a second).
const paceOf = (a: number, i: number, n: number) =>
	(goneBy(a, Math.max(0, i - 1), Math.min(n - 1, i + 1)) * 500) / STEP;

const spotOf = (a: number, i: number) => ({ x: xs[a]![i]!, y: ys[a]![i]! });

// EVERYTHING THERE IS TO SAY through a possession, whoever says it.
const thingsToSay = (
	tl: CourtTimeline,
	{ t0, t1, team }: Possession,
	men: Who[],
	n: number,
	rim: number,
	level: Level,
): Said[] => {
	const out: Said[] = [];
	const when = (i: number) => t0 + i * STEP;
	// (His own time to it: nobody answers a thing the moment it happens, nor
	// two men together.)
	const late = (m: number, i: number, [a, b]: [number, number]) =>
		a + (b - a) * hash01(men[m]!.tr.pid * 7 + 3, Math.round(when(i)));
	const say = (
		m: number,
		i: number,
		what: Signal,
		p: number,
		lag: [number, number],
		more: Omit<Said, "who" | "t" | "say" | "p"> = {},
	) => {
		out.push({
			who: men[m]!,
			t: when(i) + late(m, i, lag),
			say: what,
			p,
			...more,
		});
	};
	const pidOf = (m: number) => men[m]!.tr.pid;
	const offRim = (m: number, i: number) =>
		Math.hypot(xs[m]![i]! - rim, ys[m]![i]! - COURT_H / 2);
	const nearestTo = (m: number, i: number) => {
		let d = Infinity;
		for (let k = 5; k < 10; k++) {
			d = Math.min(d, apart(m, k, i));
		}
		return d;
	};
	const sees = (m: number) => level(pidOf(m), ["oiq", "pss"]) ?? 0.5;
	const reads = (m: number) => level(pidOf(m), ["diq"]) ?? 0.5;
	const shoots = (m: number) => level(pidOf(m), ["tp"]) ?? 0.5;
	// (Up the floor with it: from when it is over half court, about.)
	let front = 0;
	while (front < n && (has[front]! < 0 || offRim(has[front]!, front) > 44)) {
		front += 1;
	}

	// BRINGING IT UP: the play held up for everybody as he comes over half
	// court with nobody up on him - or everybody told to take their time.
	const up = front < n ? has[front]! : -1;
	if (front > at(1.5) && up >= 0 && front < n) {
		const pace = paceOf(up, front, n);
		if (pace < 15 && nearestTo(up, front) > 5) {
			say(up, front, "play", 0.5 + 0.3 * sees(up), [-900, 300]);
			say(up, Math.min(n - 1, front + at(2)), "settle", 0.3, [0, 900]);
		}
	}
	// AHEAD OF THE BALL on the way up, nobody on him: a hand up for it.
	for (let i = at(0.6); i < Math.min(front, n); i += at(1.2)) {
		const h = has[i]!;
		for (let m = 0; m < 5 && h >= 0; m++) {
			if (
				m !== h &&
				offRim(h, i) - offRim(m, i) > 14 &&
				nearestTo(m, i) > 9 &&
				paceOf(m, i, n) > 9
			) {
				say(m, i, "hand", 0.2, [0, 900], { at: pidOf(h) });
			}
		}
	}
	// GETTING BACK: each finds the man he will have, and says so.
	const set = Math.min(n - 1, front + at(1.5));
	for (let d = 5; d < 10; d++) {
		const i = Math.max(0, Math.min(front, n - 1) - at(2.2));
		if (n - i > at(2)) {
			say(d, i, "point", 0.2 + 0.2 * reads(d), [0, 3000], {
				at: pidOf(mans[d]![set]!),
			});
		}
	}

	// SCREENS. (Who sets it, where, and who it is for: whoever of his is
	// nearest him as he does.)
	for (let s = 0; s < 5; s++) {
		for (const a of men[s]!.tr.acts) {
			if (a.anim !== "screen" || a.t0 < t0 + 400 || a.t0 >= t1) {
				continue;
			}
			const i = Math.min(n - 1, Math.round((a.t0 - t0) / STEP));
			const h = has[i]!;
			let user = -1;
			for (let m = 0; m < 5; m++) {
				if (m !== s && (user < 0 || apart(s, m, i) < apart(s, user, i))) {
					user = m;
				}
			}
			if (user < 0 || apart(s, user, i) > 12) {
				continue;
			}
			// When he set off to it.
			let off = i;
			while (off > 0 && i - off < at(2.4) && paceOf(s, off - 1, n) > 4) {
				off -= 1;
			}
			const S = spotOf(s, i);
			if (user === h && i - off >= at(0.6)) {
				say(user, off, "wave", 0.45 + 0.4 * sees(user), [80, 420], {
					at: pidOf(s),
					till: a.t0 + 100,
				});
			}
			const his = mans[s]![off]!;
			const theirs = mans[user]![off]!;
			say(his, off, "point", 0.3 + 0.35 * reads(his), [180, 620], {
				at: S,
				till: a.t0 + 700,
			});
			// ROLLING OR POPPING OUT OF IT, with room: up it goes.
			const outAt = Math.min(n - 1, Math.round((a.t1 - t0) / STEP));
			if (user === h && n - outAt > at(1)) {
				const to = Math.min(n - 1, outAt + at(0.8));
				const rolls = offRim(s, outAt) - offRim(s, to) > 4;
				if (nearestTo(s, to) > 4) {
					say(s, outAt, rolls ? "hand" : "show", 0.6, [150, 550], {
						at: pidOf(h),
					});
				}
			}
			// SWITCHED: each points out the one he has now.
			const later = Math.min(n - 1, i + at(2.6));
			for (let k = i; k <= later; k++) {
				if (mans[his]![k] === user && mans[theirs]![k] === s) {
					const from = Math.max(i, k - at(0.8));
					say(his, from, "point", 0.65, [0, 350], { at: pidOf(user) });
					say(theirs, from, "point", 0.65, [160, 600], { at: pidOf(s) });
					break;
				}
			}
		}
	}

	// ABOUT TO GET IT: his hands shown where he wants it, before it is
	// thrown.
	for (let k = Math.max(0, lastBy(tl.ball, t0)); k < tl.ball.length; k++) {
		const s = tl.ball[k]!;
		if (s.t0 >= t1) {
			break;
		}
		if (s.kind !== "fly" || !("pid" in s.from) || s.dead) {
			continue;
		}
		const end = "pid" in s.to ? s.to : undefined;
		const next = tl.ball[k + 1];
		const to =
			end?.pid ??
			(next?.kind === "fly" && "pid" in next.to ? next.to.pid : undefined);
		const m = men.findIndex((w) => w.tr.pid === to);
		const i = Math.round((s.t0 - t0) / STEP);
		if (m < 0 || m > 4 || s.from.pid === to || i < at(0.8) || i >= n) {
			continue;
		}
		const far = Math.hypot(
			xs[m]![i]! - (xs[has[i]!]?.[i] ?? xs[m]![i]!),
			ys[m]![i]! - (ys[has[i]!]?.[i] ?? ys[m]![i]!),
		);
		say(
			m,
			i - at(0.8),
			far > 20 ? "hand" : "show",
			0.08 + 0.14 * shoots(m),
			[0, 250],
			{ at: s.from.pid, till: s.t0 + 120 },
		);
	}

	// STEP BY STEP, from when it is over half court.
	const open = [0, 0, 0, 0, 0];
	const sealed = [0, 0, 0, 0, 0];
	let hadIt = -1;
	let since = 0;
	for (let i = Math.max(1, front); i < n - at(0.6); i++) {
		const h = has[i]!;
		if (h < 0) {
			open.fill(0);
			continue;
		}
		if (h !== hadIt) {
			hadIt = h;
			since = i;
			// HELP: off his man with the ball somewhere else, an arm at each -
			// as it comes round to a new man.
			for (let d = 5; d < 10; d++) {
				const m = mans[d]![i]!;
				if (
					m !== h &&
					apart(d, m, i) > 6.5 &&
					apart(m, h, i) > 14 &&
					offRim(d, i) < offRim(m, i) &&
					offRim(d, i) < 24
				) {
					say(d, i, "guide", 0.13 + 0.17 * reads(d), [200, 1300], {
						at: pidOf(m),
						to: pidOf(h),
					});
				}
			}
		}
		for (let m = 0; m < 5; m++) {
			if (m === h) {
				continue;
			}
			const r = offRim(m, i);
			const near = nearestTo(m, i);
			const pace = paceOf(m, i, n);
			const off = apart(m, h, i);
			// WITH ROOM where he can hurt them, the ball in a mate's hands.
			open[m] = near > 7.5 && r < 29 && off < 48 ? open[m]! + 1 : 0;
			if (open[m]! > 0 && (open[m]! - at(0.4)) % at(4) === 0) {
				const wants = r > 21 ? shoots(m) : 0.7;
				say(
					m,
					i,
					off > 24 || (off > 15 && hash01(pidOf(m), i) < 0.4) ? "hand" : "show",
					Math.min(0.85, (near - 5) / 9) * (0.12 + 0.3 * wants),
					[0, 700],
					{ at: pidOf(h) },
				);
			}
			// SEALED: his man on his back down low.
			sealed[m] =
				r < 12 && r > 3 && near < 4.5 && pace < 3 && off > 9
					? sealed[m]! + 1
					: 0;
			if (sealed[m] === at(0.6)) {
				say(m, i, "seal", 0.45, [0, 400], { at: pidOf(h) });
			}
			// CUTTING to the rim in front of his man.
			const to = Math.min(n - 1, i + at(0.8));
			if (
				i % at(0.8) === 0 &&
				pace > 10 &&
				r > 9 &&
				r < 24 &&
				r - offRim(m, to) > 6 &&
				near > 3.2
			) {
				say(m, i, "hand", 0.3, [0, 300], { at: pidOf(h) });
			}
			// THE NEXT PASS: somebody further on has more room than the man with
			// it is looking at.
			if ((i + m * 3) % at(3) === 0 && near < 7 && pace < 7) {
				for (let o = 0; o < 5; o++) {
					if (
						o !== m &&
						o !== h &&
						nearestTo(o, i) > 10 &&
						offRim(o, i) < 28 &&
						apart(o, m, i) < 32
					) {
						say(m, i, "point", 0.15 + 0.25 * sees(m), [0, 700], {
							at: pidOf(o),
						});
						break;
					}
				}
			}
			// SENT TO HIS SPOT: about to go a long way, the man with it sends
			// him; one going away from the ball, cleared out of the way. And his
			// own man, left behind, passes him on.
			const soon = Math.min(n - 1, i + at(0.6));
			const there = Math.min(n - 1, i + at(2.2));
			if (
				pace < 3.5 &&
				paceOf(m, soon, n) > 6 &&
				goneBy(m, i, there) > 11 &&
				there - i > at(1.4)
			) {
				if (off < 34) {
					const away = apart(m, h, there) > off + 4;
					say(
						h,
						i,
						away ? "sweep" : "point",
						0.65 + 0.4 * sees(h),
						[-250, 350],
						{
							at: away ? pidOf(m) : spotOf(m, there),
						},
					);
				}
				const d = mans[m]![i]!;
				if (d >= 5 && goneBy(d, i, there) < 8) {
					say(d, i, "point", 0.22, [500, 1100], { at: pidOf(m) });
				}
			}
		}
		// STOOD WITH IT out top, his man off him: he runs it - this one there,
		// that one through.
		if (
			i > since &&
			(i - since) % at(1.2) === at(0.4) &&
			paceOf(h, i, n) < 11 &&
			offRim(h, i) > 15
		) {
			const roll = hash01(pidOf(h) + 17, Math.round(when(i)));
			// (Whoever has furthest to go in the next few seconds.)
			const on = Math.min(n - 1, i + at(3));
			let m = -1;
			for (let o = 0; o < 5; o++) {
				if (o !== h && (m < 0 || goneBy(o, i, on) > goneBy(m, i, on))) {
					m = o;
				}
			}
			say(
				h,
				i,
				roll < 0.5
					? "point"
					: roll < 0.7
						? "wave"
						: roll < 0.85
							? "sweep"
							: "settle",
				0.65 + 0.4 * sees(h),
				[0, 800],
				{ at: pidOf(m) },
			);
		}
	}
	return out;
};

// Whether he has an arm for it from a, and till when: not in the middle of
// something else, nor with the ball in both hands, nor in the hand he would
// say it with as it comes over to the other.
const armFree = (
	tl: CourtTimeline,
	{ tr }: Who,
	a: number,
	b: number,
): number => {
	for (const act of tr.acts) {
		if (act.t0 >= b) {
			break;
		}
		if (act.t1 > a - 60) {
			if (act.t0 <= a) {
				return a;
			}
			b = act.t0 - 40;
		}
	}
	for (const g of tr.arms) {
		if (g.t1 > a - 200 && g.t0 < b + 120) {
			if (g.t0 <= a + LEAST) {
				return a;
			}
			b = g.t0 - 120;
		}
	}
	let hand: string | undefined;
	for (let k = Math.max(0, lastBy(tl.ball, a)); k < tl.ball.length; k++) {
		const s = tl.ball[k]!;
		if (s.t0 >= b) {
			break;
		}
		const his =
			s.kind === "hold"
				? s.pid === tr.pid
				: s.kind === "fly" && "pid" in s.to && s.to.pid === tr.pid;
		if (!his) {
			// (Gone out of his hands: whatever he was saying is said.)
			if (hand !== undefined) {
				return Math.max(a, s.t0 - 40);
			}
			continue;
		}
		const now =
			s.kind === "hold" && s.style === "dribble" ? (s.hand ?? "R") : "";
		if (now === "" || (hand !== undefined && now !== hand)) {
			return Math.max(a, s.t0 + (s.kind === "fly" ? 120 : -40));
		}
		hand = now;
	}
	return b;
};

export const talkThroughout = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
): void => {
	const talks = new Map<number, number>();
	// How much of a talker he is: some never stop, some hardly say a word -
	// the ones who read the game more than the ones who don't.
	const talkOf = (pid: number) => {
		let k = talks.get(pid);
		if (k === undefined) {
			const iq = level(pid, ["oiq", "diq", "pss"]) ?? 0.5;
			k = 0.55 + 0.5 * iq + 0.55 * hash01(pid * 13 + 5, 77);
			talks.set(pid, k);
		}
		return k;
	};
	const touched = new Set<Track>();
	const spot = { x: 0, y: 0 };
	for (const p of possessionsOf(tl, from)) {
		const mid = (p.t0 + p.t1) / 2;
		const ours: Who[] = [];
		const theirs: Who[] = [];
		for (const tr of tl.tracks.values()) {
			if (tr.pid >= 0 && floorSpotTo(tr, mid, spot)) {
				(tr.team === p.team ? ours : theirs).push({ tr, talk: talkOf(tr.pid) });
			}
		}
		if (ours.length !== 5 || theirs.length !== 5) {
			continue;
		}
		const men = [...ours, ...theirs];
		const n = Math.floor((p.t1 - p.t0) / STEP) + 1;
		roomFor(n);
		const { team } = p;
		const rim = withBaskets(switchedAt(tl, mid), () => rimX(team));
		// (One man all the way through, then the next: his runs read in order.)
		for (const [m, w] of men.entries()) {
			const x = xs[m]!;
			const y = ys[m]!;
			for (let i = 0; i < n; i++) {
				const seen = floorSpotTo(w.tr, p.t0 + i * STEP, spot);
				x[i] = seen ? spot.x : i > 0 ? x[i - 1]! : rim;
				y[i] = seen ? spot.y : i > 0 ? y[i - 1]! : COURT_H / 2;
			}
		}
		let k = Math.max(0, lastBy(tl.ball, p.t0));
		for (let i = 0; i < n; i++) {
			const t = p.t0 + i * STEP;
			while (k + 1 < tl.ball.length && tl.ball[k + 1]!.t0 <= t) {
				k += 1;
			}
			const s = tl.ball[k]!;
			has[i] =
				s.kind === "hold" ? ours.findIndex((w) => w.tr.pid === s.pid) : -1;
		}
		whoHasWhom(n, rim);
		const things = thingsToSay(tl, p, men, n, rim, level).sort(
			(a, b) => a.t - b.t || a.who.tr.pid - b.who.tr.pid,
		);
		// SAID, OR NOT: by how sure a thing it is and how much of a talker he
		// is, each in his own time, never a floor full of arms at once.
		const said = new Map<number, number>();
		const up: { t0: number; t1: number }[] = [];
		for (const x of things) {
			const { pid } = x.who.tr;
			const key = Math.round(x.t);
			if (
				x.t < Math.max(from, p.t0) ||
				x.t > p.t1 - LEAST ||
				hash01(pid * 31 + x.say.length * 7, key) >= x.p * x.who.talk ||
				x.t < (said.get(pid) ?? -Infinity)
			) {
				continue;
			}
			const last = up.at(-1);
			const a = last && x.t < last.t0 + APART ? last.t0 + APART : x.t;
			if (up.filter((u) => u.t1 > a).length >= AT_ONCE) {
				continue;
			}
			const [short, long] = LASTS[x.say];
			// (More short ones than long.)
			const u = hash01(pid * 5 + 11, key);
			const b = armFree(
				tl,
				x.who,
				a,
				Math.min(a + short + (long - short) * u * u, x.till ?? p.t1, p.t1),
			);
			if (b - a < LEAST) {
				continue;
			}
			x.who.tr.arms.push({
				t0: a,
				t1: b,
				kind: "talk",
				say: x.say,
				...(x.at === undefined ? {} : { at: x.at }),
				...(x.to === undefined ? {} : { to: x.to }),
			});
			touched.add(x.who.tr);
			up.push({ t0: a, t1: b });
			said.set(
				pid,
				b +
					(REST / x.who.talk) *
						(RUNS_IT.has(x.say) ? 0.5 : 1) *
						(0.6 + 0.8 * hash01(pid + 9, key)),
			);
		}
	}
	for (const tr of touched) {
		tr.arms.sort((a, b) => a.t0 - b.t0);
	}
};
