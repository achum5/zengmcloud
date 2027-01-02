import type { Act, BallSeg, CourtTimeline, Track } from "../director.ts";
import { baseOf } from "../poses.ts";
import { hash01 } from "../hash01.ts";
import {
	CAUGHT,
	FAKED,
	LINE_SET,
	LINE_SWAYS,
	LINE_TIMES,
	THROWN,
} from "./handsFilm.ts";

// THE BALL INTO HIS HANDS, AND OUT OF THEM: when a man who moves by himself catches a
// pass or throws one, and where his hands have it then - where real men's do (see
// handsFilm.ts), most like him: a pass going that way off him, he going that quick,
// thrown that way (over his head, on the bounce). What his arms do before and after it
// is his own.

// (Or he takes in a ball nobody threw him, off the rim or loose in the air: up for it,
// both his hands where it is then. Or he goes to the rim with it. Or only makes as if to
// shoot: up with it in both hands, and down again. Or, at the line, has it down in them
// before he goes up with it.)
export type Play = {
	kind: "catch" | "throw" | "board" | "finish" | "fake" | "set";
	t: number;
	// What the game's own man does there, if anything, and whom the ball goes to or
	// comes from, and when it is there.
	act?: Act;
	other: number;
	there: number;
	// (It goes, or came, by way of the floor. Gets to nobody: where it goes.)
	low?: true;
	to?: { x: number; y: number };
	// When it is on his dribble next - or, thrown, was last: just the other side of so
	// long in both his hands.
	bounced?: number;
	// Up in the air for it: a lob, in his hands on his way up to the rim with it (his
	// leap is that one's) - or tipped back up, off the one hand he has to it.
	up?: "lob" | "tip";
};
export type Plays = ReadonlyMap<number, readonly Play[]>;

// (Thrown in front of him, whichever way. Behind his back or wrapped round a man: a
// move of the game's own.)
const HIS_OWN = /^pass(Behind|(Bounce)?Wrap)$/;
const isHeld = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.pid === pid && s.style === "hold" && !s.dead;
const heldAt = (tl: CourtTimeline, pid: number, t: number): boolean =>
	isHeld(tl.ball[tl.ball.findLastIndex((s) => s.t0 <= t)], pid);
// (So long before it goes, ms.)
const SET_BEFORE = 1000;
const actAt = (tr: Track | undefined, t: number, is: RegExp) =>
	tr?.acts.find((a) => a.t0 <= t && a.t1 >= t && is.test(baseOf(a.anim)));
// UP TO THE RIM WITH IT: laid in, or thrown down - off the floor on his way there,
// through whoever is in it, with the ball in his hands or up for it off a lob.
// (Or tipped back in: see tipIn.ts.)
const LAID =
	/^(layup|fingerRoll|powerLayup|scoop|reverseLayup|floater|hook|tipShot)$/;
export const finishes = (a: Act): boolean =>
	!a.flash &&
	!a.quiet &&
	((a.jump !== undefined && LAID.test(a.anim)) ||
		(a.rim !== undefined && a.zKeys !== undefined));
// UP FOR A JUMP SHOT: how he gets into it, off the floor, back down on it and on out of it
// is his own, as all of it is going to the rim. His arms, and the ball in them, are his
// shot's - each man's his own (see jumpers.ts): see evaluate.ts shootsSo.
// (At the line he shoots it off the floor, and the ball is his from well before: see
// linesOf.)
const JUMPER = /^(shoot|setShot|fade|fadeOne)$/;
export const shoots = (a: Act): boolean =>
	(a.jump !== undefined || isFreeThrow(a)) &&
	!a.flash &&
	!a.quiet &&
	!a.knock &&
	JUMPER.test(a.anim);
export const isFreeThrow = (a: Act): boolean =>
	a.anim === "setShot" && a.jump === undefined;
// HIS TIME AT THE LINE: the ball dead and everybody else stood about, he is at it - from
// as it is on its way in to him, through his bounces and his shot, till he lets his arms
// down after it (`till`). All of that is his own.
export type Line = { act: Act; after?: Act; from: number; till: number };
const LINE_BEFORE = 700;
const lines = new WeakMap<Track, { n: number; all: readonly Line[] }>();
export const linesOf = (tl: CourtTimeline, tr: Track): readonly Line[] => {
	const had = lines.get(tr);
	if (had?.n === tr.acts.length) {
		return had.all;
	}
	const all: Line[] = [];
	for (const [i, act] of tr.acts.entries()) {
		if (!isFreeThrow(act) || !shoots(act)) {
			continue;
		}
		const next = tr.acts[i + 1];
		const after =
			next?.anim === "follow" && next.t0 - act.t1 < 1 ? next : undefined;
		// (From when he has had it.)
		let k = tl.ball.findLastIndex((s) => s.t0 <= act.t0);
		while (k > 0 && isHis(tl.ball[k - 1], tr.pid)) {
			k--;
		}
		const s = tl.ball[k];
		if (isHis(s, tr.pid)) {
			all.push({
				act,
				...(after ? { after } : {}),
				from: s!.t0 - LINE_BEFORE,
				till: after?.t1 ?? act.t1,
			});
		}
	}
	lines.set(tr, { n: tr.acts.length, all });
	return all;
};
// How far toward the hoop his hips are at t of where he is staged at the line, feet: back
// over his feet as he stands there with it, and over his toes as it goes (see LINE_SWAYS).
const SWAY_IN = 700;
const SWAY_OUT = [900, 600] as const;
export const swayAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	goes: (act: Act) => number,
): number => {
	for (const { act, from } of linesOf(tl, tr)) {
		if (t < from || t > act.t1 + 3000) {
			continue;
		}
		const ms = t - goes(act);
		const o = linesMan(act) * LINE_TIMES.length;
		const last = LINE_TIMES.length - 1;
		let k = 0;
		while (k < last - 1 && ms > LINE_TIMES[k + 1]!) {
			k++;
		}
		// (Evenly through them, as he goes: not stopping at each.)
		const at = (i: number) => LINE_SWAYS[o + i]!;
		const pace = (i: number) =>
			i <= 0 || i >= last
				? 0
				: (at(i + 1) - at(i - 1)) / (LINE_TIMES[i + 1]! - LINE_TIMES[i - 1]!);
		const long = LINE_TIMES[k + 1]! - LINE_TIMES[k]!;
		const u = Math.max(0, Math.min(1, (ms - LINE_TIMES[k]!) / long));
		const on =
			at(k) +
			(at(k + 1) - at(k)) * smooth(u) +
			long * u * (1 - u) * (pace(k) * (1 - u) - pace(k + 1) * u);
		const w =
			smooth((t - from) / SWAY_IN) *
			(1 - smooth((ms - SWAY_OUT[0]) / SWAY_OUT[1]));
		return (on / 100) * w;
	}
	return 0;
};
const smooth = (x: number): number => {
	const u = Math.max(0, Math.min(1, x));
	return u * u * (3 - 2 * u);
};
// (Which of the NBA men his free throw is: see LINE_SET.)
const linesMan = (act: Act): number =>
	+(FORM.exec(act.form ?? "")?.[0] ?? 0) % (LINE_SET.length / 2);
export const lineOf = (
	tl: CourtTimeline,
	tr: Track,
	act: Act,
): Line | undefined => linesOf(tl, tr).find((l) => l.act === act);
const isHis = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.pid === pid;
// LAID IN OFF FILM: the ball goes the way a real man took it there - swung over his head,
// round a man, out to his side and up under it - so his arms, and the ball in them, are
// that man's (see moves/finish.ts), off his own shoulders, as a jump shot's are.
export const laysIn = (a: Act): boolean => a.rim === undefined && finishes(a);
const offLob = (a: Act): boolean =>
	a.lobbed !== undefined || a.thrownUp === true;
// TIPPED BACK UP: up for a ball off the rim, and it is gone off his hand again within
// so long, ms.
const TIPPED = 200;
const tips = (a: Act, s: BallSeg | undefined, gone: number): boolean =>
	a.anim === "tipShot" &&
	a.jump !== undefined &&
	!a.quiet &&
	s !== undefined &&
	gone - s.t0 < TIPPED;
// A PASS IS THE SAME PASS BY WAY OF THE FLOOR: the ball is staged as so many flights, down
// to it and up off it again, and only the last of them ends in a man's hands. (Looked at
// one flight at a time, a pass on the bounce was thrown to nobody: the man who threw it was
// the game's own man for a third of a second in the middle of moving by himself, and the
// man who caught it had it from nowhere.) From the flight `k` of it, the one it ends with;
// or, back from the last of them, the first.
const ON_FLOOR = 0.6;
const offFloor = (a: BallSeg | undefined, b: BallSeg | undefined): boolean =>
	a?.kind === "fly" &&
	b?.kind === "fly" &&
	!a.dead &&
	!b.dead &&
	!("pid" in a.to) &&
	!("pid" in b.from) &&
	a.to.z < ON_FLOOR;
const flightFrom = (ball: readonly BallSeg[], k: number, way: 1 | -1) => {
	let i = k;
	while (offFloor(ball[way > 0 ? i : i - 1], ball[way > 0 ? i + 1 : i])) {
		i += way;
	}
	return i;
};
// A BALL OUT OF THE AIR, whatever the game calls what he does to get it: off the rim, off
// the floor, off somebody's hand.
const TAKES = /^(board|catch|snatch|rebound)/;
// (Nothing of its own: he has the ball, and stands there with it as he does by himself.)
const HOLDS = /^(hold|triple)/;
export const onlyHolds = (a: Act): boolean => HOLDS.test(a.anim);
// UP WITH IT AS IF TO SHOOT: it is at its highest so far into it.
const FAKE = /^shotFake/;
const FAKE_TOP = 0.42;
// (Those to the rim only as he is taught to go to it.)
const made = [
	new WeakMap<CourtTimeline, Plays>(),
	new WeakMap<CourtTimeline, Plays>(),
] as const;
export const playsOf = (tl: CourtTimeline, rim = false): Plays => {
	const kept = made[rim ? 1 : 0];
	const had = kept.get(tl);
	if (had) {
		return had;
	}
	const out = new Map<number, Play[]>();
	// (From the piece `k` on, or back, while it is in both his hands: when that gives
	// over to a dribble of his.)
	const dribbles = (pid: number, k: number, way: 1 | -1) => {
		const his = (s: BallSeg | undefined) => s?.kind === "hold" && s.pid === pid;
		let i = k;
		let s = tl.ball[i];
		while (s?.kind === "hold" && his(s) && s.style === "hold") {
			i += way;
			s = tl.ball[i];
		}
		return his(s) ? { bounced: tl.ball[way > 0 ? i : i + 1]!.t0 } : {};
	};
	const add = (pid: number, p: Play) => {
		const all = out.get(pid);
		if (all) {
			all.push(p);
		} else {
			out.set(pid, [p]);
		}
	};
	// (What he goes up with it for as the piece `k` ends, if he does.)
	const goesUp = (pid: number, k: number): Act | undefined => {
		const s = tl.ball[k + 1];
		const was = tl.ball[k];
		return rim && isHeld(was, pid) && s?.kind === "fly" && !s.dead
			? tl.tracks
					.get(pid)
					?.acts.find(
						(a) =>
							a.t0 <= s.t0 &&
							a.t1 >= s.t0 &&
							(finishes(a) || shoots(a)),
					)
			: undefined;
	};
	for (const [k, s] of tl.ball.entries()) {
		if (s.kind !== "fly" || s.dead) {
			continue;
		}
		const was = tl.ball[k - 1];
		if (rim && "pid" in s.from) {
			const { pid } = s.from;
			const act = goesUp(pid, k - 1);
			const set = s.t0 - SET_BEFORE;
			if (act && isFreeThrow(act) && heldAt(tl, pid, set)) {
				add(pid, { kind: "set", t: set, act, other: pid, there: set });
			}
			if (act) {
				add(pid, {
					kind: "finish",
					t: s.t0,
					act,
					other: pid,
					there: s.t1,
					...(tips(act, was, s.t0)
						? { up: "tip" as const }
						: offLob(act)
							? { up: "lob" as const }
							: {}),
					...dribbles(pid, k - 1, -1),
				});
				continue;
			}
		}
		if (s.by !== undefined) {
			continue;
		}
		if ("pid" in s.from) {
			const { pid } = s.from;
			const end = tl.ball[flightFrom(tl.ball, k, 1)] as typeof s;
			const act = actAt(tl.tracks.get(pid), s.t0, /^pass/);
			// (From hand to hand, nothing is made of it: whatever he is doing, he lets it go.)
			const given =
				!act &&
				"pid" in end.to &&
				end.to.hand === undefined &&
				!tl.tracks
					.get(pid)
					?.acts.some((a) => a.t0 <= s.t0 && a.t1 >= s.t0 && !onlyHolds(a));
			if (
				isHeld(was, pid) &&
				(given || (act && !act.jump && !HIS_OWN.test(act.anim)))
			) {
				add(pid, {
					kind: "throw",
					t: s.t0,
					...(act ? { act } : {}),
					...("pid" in end.to
						? { other: end.to.pid }
						: { other: -1, to: { x: end.to.x, y: end.to.y } }),
					there: end.t1,
					...(end === s ? {} : { low: true as const }),
					...dribbles(pid, k - 1, -1),
				});
			}
		}
		if (!("pid" in s.to)) {
			continue;
		}
		const met = goesUp(s.to.pid, k + 1);
		const up =
			met === undefined
				? undefined
				: met.anim === "tipShot"
					? ("tip" as const)
					: offLob(met)
						? ("lob" as const)
						: undefined;
		if (met && up) {
			add(s.to.pid, {
				kind: "board",
				t: s.t1,
				act: met,
				other: s.to.pid,
				there: s.t0,
				up,
			});
			if (up === "tip") {
				continue;
			}
		}
		if (up) {
			continue;
		}
		const { pid } = s.to;
		const next = tl.ball[k + 1];
		const has =
			next?.kind === "hold" &&
			next.pid === pid &&
			next.style === "hold" &&
			!next.dead &&
			next.t0 - s.t1 < 1;
		const first = tl.ball[flightFrom(tl.ball, k, -1)] as typeof s;
		const act = actAt(tl.tracks.get(pid), s.t1, TAKES);
		const thrown =
			"pid" in first.from &&
			first.by === undefined &&
			!act?.jump &&
			(!act || baseOf(act.anim).startsWith("catch"));
		// (Thrown to him, his hands are out for it even if he does not get to keep it.)
		if (thrown ? has || act : has && act) {
			add(pid, {
				kind: thrown ? "catch" : "board",
				t: s.t1,
				...(act ? { act } : {}),
				other: thrown ? (first.from as { pid: number }).pid : pid,
				there: thrown ? first.t0 : s.t0,
				...(thrown && first !== s ? { low: true as const } : {}),
				...(has ? dribbles(pid, k + 1, 1) : {}),
			});
		}
	}
	for (const tr of tl.tracks.values()) {
		for (const act of tr.acts) {
			if (!FAKE.test(act.anim) || act.flash || act.quiet) {
				continue;
			}
			const t = act.t0 + FAKE_TOP * (act.t1 - act.t0);
			const k = tl.ball.findLastIndex((s) => s.t0 <= t);
			const gone = tl.ball[k + 1]?.t0 ?? tl.end;
			if (isHeld(tl.ball[k], tr.pid) && gone > t) {
				add(tr.pid, { kind: "fake", t, act, other: tr.pid, there: t });
			}
		}
	}
	for (const all of out.values()) {
		all.sort((a, b) => a.t - b.t);
	}
	kept.set(tl, out);
	return out;
};
// When he gets it.
export const catchesOf = (plays: readonly Play[] | undefined) =>
	new Set(
		plays
			?.filter((p) => p.kind === "catch" || p.kind === "board")
			.map((p) => p.t),
	);

// Where he has it then: from where he is on the floor (`x`, `y`), so far off that in
// feet of a typical man's body, film's way of the floor (see men.ts), and how high.
// (One of his wrists - the left? - or, in both hands, the middle of them.)
export type Place = {
	x: number;
	y: number;
	dx: number;
	dy: number;
	z: number;
	left: boolean;
	both: boolean;
	// (How high he has to get to it, if it is up in the air: see mover.ts Reach.)
	gets?: number;
	// (Thrown: which way it goes, on the floor.)
	way?: readonly [number, number];
	// (Laid in from there: see mover.ts Reach.)
	laid?: true;
};
export const oneHanded = (p: Place): boolean => !p.both;
const ROW = 6;
// (Tens of degrees, the short way round.)
const round = (d: number) => d - 36 * Math.round(d / 36);
// (How much one is like another: tens of degrees, feet a second, and how high of all
// there are, each worth as much.)
const LIKE_WAY = 2.5;
const LIKE_PACE = 5;
const LIKE_HIGH = 0.1;
// (Over his head: the last third of them, those and no others. On the bounce, thrown or
// caught: the lowest.)
const OVER = /^pass(Overhead|Outlet)/;
const OVERS = 0.67;
// UP OVER A MAN, as high as the pass was thrown to go over him (`up`): film's are let go
// over his head with nobody in the way, most of them, their middle one so high, feet -
// the NBA's tracking has the ball 8 ft up as it goes over the top, 8.6 with a man by its
// way, and with film's alone ours left him at 6 and went into the man it was to go over.
const OVERS_HIGH = 6.2;
// (From his own lot of them - over his head or not - to another: as unlike as this.)
const OTHER_LOT = 4;
// (How high is only any of them: with somebody in the way, it matters this little.)
const ANY_HIGH = 0.7;
// (Which of them it is, going that way off him, he going that quick: `own`, the lot it is
// of, and how high among them.)
type Asked = {
	film: readonly number[];
	me: { x: number; y: number };
	cos: number;
	sin: number;
	way: number;
	pace: number;
	high: number;
	own: readonly [number, number];
	goes?: readonly [number, number];
	// (Over his head: this much higher than film's.)
	higher?: number;
};
type Gets = {
	spot: (tl: CourtTimeline, tr: Track, t: number) => { x: number; y: number };
	yaw: (tl: CourtTimeline, tr: Track, t: number) => number;
};
const askedOf = (
	game: Gets,
	tl: CourtTimeline,
	tr: Track,
	{ kind, t, act, other, there, low, to }: Play,
	up: number | undefined,
): Asked => {
	const film = kind === "throw" ? THROWN : CAUGHT;
	const me = game.spot(tl, tr, t);
	const man = tl.tracks.get(other);
	const at = man ? game.spot(tl, man, there) : (to ?? me);
	const face = -game.yaw(tl, tr, t);
	const cos = Math.cos(face);
	const sin = Math.sin(face);
	// (To his left of the way he faces, tens of degrees. On the floor y goes down.)
	const x = at.x - me.x;
	const y = me.y - at.y;
	const way = (Math.atan2(y * cos - x * sin, x * cos + y * sin) * 18) / Math.PI;
	const [a, b] = [game.spot(tl, tr, t - 100), game.spot(tl, tr, t + 100)];
	const pace = Math.hypot(b.x - a.x, b.y - a.y) * 5;
	const any = hash01(tr.pid * 17 + 5, Math.round(t / 7));
	const over = kind === "throw" && act !== undefined && OVER.test(act.anim);
	const n = film.length / ROW;
	const first = over ? Math.round(n * OVERS) : 0;
	const last = kind === "catch" || over ? n : Math.round(n * OVERS);
	const far = Math.max(1e-6, Math.hypot(x, y));
	return {
		film,
		me,
		cos,
		sin,
		way,
		pace,
		high: first + (last - first) * any * (low ? 0.5 : 1),
		own: [first, last],
		...(over && up !== undefined ? { higher: up - OVERS_HIGH } : {}),
		...(kind === "throw" ? { goes: [x / far, y / far] as const } : {}),
	};
};
const unlike = (
	{ film, way, pace, high }: Asked,
	i: number,
	side: number,
	likeHigh = LIKE_HIGH,
): number => {
	const o = i * ROW;
	return (
		(round(way - film[o + 4]! * side) / LIKE_WAY) ** 2 +
		((pace - film[o + 5]!) / LIKE_PACE) ** 2 +
		((high - i - 0.5) / (film.length / ROW) / likeHigh) ** 2
	);
};
const placed = (
	{ film, me, cos, sin, goes, own, higher = 0 }: Asked,
	i: number,
	turned: number,
): Place => {
	const row = i * ROW;
	const hand = film[row]!;
	const f = film[row + 1]! / 10;
	const s = (film[row + 2]! / 10) * turned;
	return {
		x: me.x,
		y: me.y,
		dx: f * cos - s * sin,
		dy: f * sin + s * cos,
		...(goes ? { way: goes } : {}),
		z: film[row + 3]! / 10 + (i >= own[0] ? higher : 0),
		left: hand === (turned > 0 ? 0 : 1),
		both: hand === 2,
	};
};
export const placeOf = (
	game: Gets,
	tl: CourtTimeline,
	tr: Track,
	p: Play,
	up?: number,
): Place => {
	const asked = askedOf(game, tl, tr, p, up);
	let best = Infinity;
	let row = 0;
	let turned = 1;
	for (let i = asked.own[0]; i < asked.own[1]; i++) {
		for (const side of [1, -1]) {
			const off = unlike(asked, i, side);
			if (off < best) {
				best = off;
				row = i;
				turned = side;
			}
		}
	}
	return placed(asked, row, turned);
};
// EVERY ONE OF THEM, and how unlike it is: with somebody in the way of it from there (see
// clearWay.ts), another is as good.
export const placesOf = (
	game: Gets,
	tl: CourtTimeline,
	tr: Track,
	p: Play,
	up?: number,
): { place: Place; unlike: number }[] => {
	const asked = askedOf(game, tl, tr, p, up);
	const n = asked.film.length / ROW;
	const out: { place: Place; unlike: number }[] = [];
	for (let i = 0; i < n; i++) {
		const other = i >= asked.own[0] && i < asked.own[1] ? 0 : OTHER_LOT;
		for (const side of [1, -1]) {
			out.push({
				place: placed(asked, i, side),
				unlike: unlike(asked, i, side, ANY_HIGH) + other,
			});
		}
	}
	return out;
};
// At the line, his hands where the man whose free throw he has had them (see LINE_SET).
const FORM = /\d+$/;
export const setAt = (
	game: Gets,
	tl: CourtTimeline,
	tr: Track,
	{ t, act }: Play,
): Place => {
	const { x, y } = game.spot(tl, tr, t);
	const face = -game.yaw(tl, tr, t);
	const o = (+(FORM.exec(act!.form ?? "")?.[0] ?? 0) * 2) % LINE_SET.length;
	const f = LINE_SET[o]! / 10;
	return {
		x,
		y,
		dx: f * Math.cos(face),
		dy: f * Math.sin(face),
		z: LINE_SET[o + 1]! / 10,
		left: false,
		both: true,
	};
};
// Up with it as if to shoot, his hands where one of those men had them, on either side.
const FAKED_ROW = 3;
export const fakedAt = (
	game: Parameters<typeof placeOf>[0],
	tl: CourtTimeline,
	tr: Track,
	{ t }: Play,
): Place => {
	const { x, y } = game.spot(tl, tr, t);
	const face = -game.yaw(tl, tr, t);
	const any = (k: number) => hash01(tr.pid * 17 + k, Math.round(t / 7));
	const o = Math.floor((any(5) * FAKED.length) / FAKED_ROW) * FAKED_ROW;
	const f = FAKED[o]! / 10;
	const s = (FAKED[o + 1]! / 10) * (any(9) < 0.5 ? 1 : -1);
	return {
		x,
		y,
		dx: f * Math.cos(face) - s * Math.sin(face),
		dy: f * Math.sin(face) + s * Math.cos(face),
		z: FAKED[o + 2]! / 10,
		left: false,
		both: true,
	};
};
