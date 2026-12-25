import type { CourtTimeline, Gesture, Track } from "../director.ts";
import { floorSpotOf } from "../evaluate.ts";
import {
	BENCH_Y,
	benchX,
	rimX,
	type Pt,
	type Side,
	withEndsAt,
} from "../geometry.ts";
import { ANIMS, type AnimName } from "../poses.ts";
import type { Signal } from "../signals.ts";
import { STAGE } from "../titleStage.ts";
import { TITLE_AT } from "../titleTimes.ts";
import { downsOf } from "./contact.ts";
import { crowdOf, HOME } from "./crowd.ts";
import type { Cue } from "./cues.ts";
import { hash01 } from "./mix.ts";

// WHAT IS SHOUTED, AND WHEN: an NBA floor is never quiet. The screener's man
// calls the screen out as it comes, two who switch shout it, a man with room
// calls for it, somebody yells to box out as a shot goes up; the coaches are
// on at them from in front of their benches, a bench gets on a man shooting a
// three in front of it, and is up with a yell at its own team's slam; and the
// man who threw it down lets it out himself. (Real games recorded in quiet
// gyms: 6 to 16 voices a minute standing well clear of the rest.)
//
// All of it off what the picture already has everybody doing: what he says
// with his hands (see signals.ts) he says out loud too, just before his hand
// is up. Nothing new worked out about the game, and the same every time.

const otherOf = (s: Side): Side => (s === 0 ? 1 : 0);

// OUT LOUD, OR WITH HIS HAND ALONE: how likely each thing he says with his
// hands is shouted as well, and whether it is one word or more of them.
const LOUD: Record<Signal, { p: number; more: number }> = {
	// (A screen coming, a switch, "I've got him".)
	point: { p: 0.8, more: 0.45 },
	hand: { p: 0.55, more: 0.1 },
	show: { p: 0.2, more: 0 },
	seal: { p: 0.45, more: 0 },
	guide: { p: 0.45, more: 0.5 },
	wave: { p: 0.5, more: 0.5 },
	sweep: { p: 0.45, more: 0.6 },
	settle: { p: 0.25, more: 0.7 },
	play: { p: 0.5, more: 0.8 },
};
// (His voice is out this long before his hand is all the way up, ms.)
const AHEAD_OF_HAND = 60;
// How hard he shouts it: mostly not so hard, now and then at the top of
// his voice.
const hardOf = (t: number, k: number, least = 0.15) =>
	least + (1 - least) * hash01(t, k) ** 1.6;

// Two voices no nearer together than this (ms), but for a bench's.
const APART = 160;
// The same man no sooner again (ms).
const AGAIN = 1300;

// A mouth's height, stood; a bench's, half of it up out of its chairs.
const MOUTH_Z = 5.8;
const BENCH_Z = 4.5;
// A coach is out this far in front of his chairs.
const COACH_OUT = 5;
const coachAt = (s: Side): Pt => ({ x: benchX(s), y: BENCH_Y + COACH_OUT });
const benchAt = (s: Side): Pt => ({ x: benchX(s), y: BENCH_Y });

// A coach calls out to his five on so many of their possessions - with the
// ball, and without it - once they are into it (ms after it changes hands).
const COACH_WITH = 0.4;
const COACH_AGAINST = 0.35;
const COACH_FROM = 3000;
const COACH_TILL = 9000;
// Into a call against his side: this often.
const COACH_CALL = 0.5;

// A shot from this near a bench (feet), the other side's: they are on at him
// as he lets it go.
const BY_BENCH = 15;
// A shot in the air: a defender yelling to box out, this often.
const BOX_OUT = 0.4;

// WHAT HIS FACE HAS HIM SHOUTING: every move with his mouth wide open in it
// (see poses.ts `yell`), from so far into it - a man's leap as it is won, the
// trophy up over his head.
const WIDE = 0.5;
const wides = new Map<AnimName, number | undefined>();
const yellsFrom = (anim: AnimName): number | undefined => {
	if (!wides.has(anim)) {
		const a = ANIMS[anim];
		let at: number | undefined;
		if (a.kind === "act") {
			const k = a.keys.findIndex(([, p]) => p.yell > WIDE);
			at =
				k < 0
					? undefined
					: (a.keys[Math.max(0, k - 1)]![0] + a.keys[k]![0]) / 2;
		} else if (a.pose(0).yell > WIDE) {
			at = 0;
		}
		wides.set(anim, at);
	}
	return wides.get(anim);
};
// (All of them at it at once: a man letting it all out no sooner than this
// after the last (ms), the rest a shout or a few words of it.)
const YELLS_APART = 2300;
// (He is into it so soon after it comes over him, ms.)
const FELT_AFTER = 90;
// A WORD WITH AN OFFICIAL: his piece said, not shouted - and again, going on
// about it, this often (ms).
const REF_HARD = [0.1, 0.4] as const;
const REF_AGAIN = 1500;
const REF_SAYS = 0.7;
// THE HUDDLE BREAKS: all of them, their hands in the middle, just before.
const TEAM_BEFORE = 1150;
const TEAM_HARD = 0.35;
// A MAN OF THEIRS ON THE FLOOR for it - he took the hit, he went after the
// ball: his bench is up.
const DOWN_FOR_IT = 0.55;
const DOWN_AFTER = [250, 500] as const;
// IT IS WON: the bench out onto the floor, yelling - over and over, this long
// apart, for so long (ms); a title, till they are done jumping on each other.
const STORM_EVERY = [2300, 3600] as const;
const STORM_MS = 6000;

// A BIG ONE: his bench up, a beat after it (ms), and the man himself.
const BENCH_AFTER = [120, 380] as const;
const HIMSELF_AFTER = [260, 700] as const;

type Said = Cue & { who: number };
// (The benches where this building has them: see geometry.ts.)
export const voiceCues = (tl: CourtTimeline): Cue[] =>
	withEndsAt(tl, 0, () => cuesOf(tl));
const cuesOf = (tl: CourtTimeline): Cue[] => {
	if (tl.warmup) {
		return [];
	}
	const said: Said[] = [];
	const say = (
		kind: "shout" | "call" | "yell" | "bench",
		t: number,
		hard: number,
		p: Pt | undefined,
		who: number,
	) => {
		if (p && t >= 0 && t < tl.end) {
			said.push({
				t,
				kind,
				hard: Math.min(1, hard),
				x: p.x,
				y: p.y,
				z: kind === "bench" ? BENCH_Z : MOUTH_Z,
				pid: who,
				who,
				...(kind === "shout" || kind === "call" ? { fine: true } : {}),
			});
		}
	};
	const between = (t: number, k: number, [a, b]: readonly [number, number]) =>
		a + (b - a) * hash01(t, k);

	// WITH THEIR HANDS, and out loud.
	const words = (tr: Track, g: Gesture) => {
		const l = LOUD[g.say!];
		if (hash01(g.t0 + tr.pid, 21) >= l.p) {
			return;
		}
		say(
			hash01(g.t0 + tr.pid, 22) < l.more ? "call" : "shout",
			Math.max(0, g.t0 - AHEAD_OF_HAND),
			hardOf(g.t0 + tr.pid, 23),
			floorSpotOf(tr, g.t0),
			tr.pid,
		);
	};
	for (const tr of tl.tracks.values()) {
		for (const g of tr.arms) {
			if (g.kind === "talk" && g.say) {
				words(tr, g);
			}
		}
	}

	// AS HE FEELS: letting it out, having his say with an official.
	let lastOut = -Infinity;
	const letOut = (tr: Track, t: number, hard: number) => {
		const loud = t - lastOut >= YELLS_APART;
		if (loud) {
			lastOut = t;
		}
		say(
			loud ? "yell" : hash01(t + tr.pid, 24) < 0.4 ? "call" : "shout",
			t,
			hard,
			floorSpotOf(tr, t),
			tr.pid,
		);
	};
	const lets: { tr: Track; t: number; hard: number }[] = [];
	for (const tr of tl.tracks.values()) {
		for (const f of tr.felt ?? []) {
			if (f.does === "yell") {
				lets.push({ tr, t: f.t0 + FELT_AFTER, hard: 0.35 + 0.65 * f.fire });
			} else if (f.does === "talk" && f.at === "ref") {
				for (let t = f.t0 + FELT_AFTER; t < f.t1 - 300; t += REF_AGAIN) {
					if (hash01(t + tr.pid, 25) < REF_SAYS) {
						const hard =
							REF_HARD[0] +
							(REF_HARD[1] - REF_HARD[0]) * hash01(t + tr.pid, 26);
						say("call", t, hard, floorSpotOf(tr, t), tr.pid);
					}
				}
			}
		}
		for (const a of tr.acts) {
			const from = yellsFrom(a.anim);
			if (from !== undefined) {
				lets.push({
					tr,
					t: a.t0 + (a.t1 - a.t0) * from,
					hard: 0.5 + 0.5 * hash01(a.t0 + tr.pid, 27),
				});
			}
		}
	}
	lets.sort((a, b) => a.t - b.t);
	for (const { tr, t, hard } of lets) {
		letOut(tr, t, hard);
	}

	// THE COACHES. (Told apart from the players, and from each other, by an
	// id of their own.)
	const coach = (s: Side, t: number, hard: number) =>
		say("call", t, hard, coachAt(s), -11 - s);
	for (const [k, [t, side]] of tl.poss.entries()) {
		const over = tl.poss[k + 1]?.[0] ?? tl.end;
		for (const s of [0, 1] as const) {
			const at = t + between(t, 31 + s, [COACH_FROM, COACH_TILL]);
			if (
				at < over &&
				hash01(t, 33 + s) < (s === side ? COACH_WITH : COACH_AGAINST)
			) {
				coach(s, at, hardOf(t, 35 + s, 0.3));
			}
		}
	}

	// SHOTS GOING UP.
	const { flights, won } = crowdOf(tl);
	const over = won?.t;
	for (const f of flights) {
		const them = otherOf(f.team);
		const bench = benchAt(them);
		if (
			f.three &&
			f.from &&
			Math.hypot(f.from.x - bench.x, f.from.y - bench.y) < BY_BENCH
		) {
			say("shout", f.t0 - 80, 0.6 + 0.4 * hash01(f.t0, 41), bench, -21 - them);
			say("shout", f.t0 + 110, 0.5 + 0.4 * hash01(f.t0, 42), bench, -23 - them);
		} else if (hash01(f.t0, 43) < BOX_OUT) {
			const x = withEndsAt(tl, f.t0, () => rimX(f.team));
			say(
				"shout",
				f.t0 + between(f.t0, 44, [150, 500]),
				hardOf(f.t0, 45, 0.3),
				{ x: x + (x < 47 ? 6 : -6), y: 25 },
				-31 - them,
			);
		}
	}

	// (In the middle of the winners, wherever they are at it.)
	const heart = (t: number): Pt | undefined => {
		let x = 0;
		let y = 0;
		let n = 0;
		for (const tr of tl.tracks.values()) {
			if (
				(tr.team === HOME) === won?.home &&
				tr.acts.some((a) => a.t0 <= t && a.t1 > t)
			) {
				const p = floorSpotOf(tr, t);
				if (p) {
					x += p.x;
					y += p.y;
					n++;
				}
			}
		}
		return n > 0 ? { x: x / n, y: y / n } : undefined;
	};

	// WHAT GETS THEM UP: a slam, a three, one through contact, a block - the
	// man's own bench, and him.
	const manAt = (pid: number | undefined, t: number) => {
		const tr = pid === undefined ? undefined : tl.tracks.get(pid);
		return tr ? floorSpotOf(tr, t) : undefined;
	};
	for (const f of tl.fx) {
		if (f.team === undefined || (over !== undefined && f.t >= over)) {
			continue;
		}
		const up = (hard: number, himself: number) => {
			const s = f.team!;
			say("bench", f.t + between(f.t, 51, BENCH_AFTER), hard, benchAt(s), -41);
			if (f.pid !== undefined && hash01(f.t, 52) < himself) {
				const t = f.t + between(f.t, 53, HIMSELF_AFTER);
				say("yell", t, 0.5 + 0.5 * hash01(f.t, 54), manAt(f.pid, t), f.pid);
			}
		};
		switch (f.kind) {
			case "roar":
				if (f.what === "dunk") {
					up(f.big || f.on !== undefined ? 1 : 0.75, 0.6);
				} else if (f.what === "andOne") {
					up(0.9, 0.85);
				} else {
					up(0.6, 0.12);
				}
				break;
			case "block":
				up(0.7, 0.5);
				break;
			case "cheer":
				// (An ordinary basket: a man or two of them, sat where they are.)
				if (hash01(f.t, 55) < 0.35) {
					say("shout", f.t + 300, 0.4, benchAt(f.team), -21 - f.team);
				}
				break;
			case "whistle":
				// (`team` gets the ball: the other side's coach has his say.)
				if (f.call && f.call !== "stop" && hash01(f.t, 56) < COACH_CALL) {
					coach(
						otherOf(f.team),
						f.t + between(f.t, 57, [500, 1300]),
						hardOf(f.t, 58, 0.4),
					);
				}
				break;
			default:
				break;
		}
	}
	// A timeout yelled for, just before it is given; and the team as its huddle
	// breaks.
	for (const h of tl.huddles ?? []) {
		coach(h.team, h.called - 350, 0.9);
		say(
			"bench",
			h.t1 - TEAM_BEFORE + 500 * hash01(h.t1 + h.team, 28),
			TEAM_HARD,
			{ x: benchX(h.team), y: BENCH_Y + COACH_OUT },
			-41,
		);
	}
	// Down on the floor for them. (Not one who is hurt.)
	const hurt = (pid: number, t: number) =>
		(tl.hurts ?? []).some((h) => h.pid === pid && t > h.t0 - 3000 && t < h.t1);
	for (const tr of tl.tracks.values()) {
		for (const a of tr.acts) {
			const down = downsOf(a).find((d) => d.on === "hips");
			if (down && !hurt(tr.pid, a.t0)) {
				const t = a.t0 + down.at + between(a.t0, 29, DOWN_AFTER);
				say("bench", t, DOWN_FOR_IT, benchAt(tr.team), -41);
			}
		}
	}
	// The trophy up: all of them on the stage under it.
	if (tl.title) {
		const on = { x: (STAGE.x0 + STAGE.x1) / 2, y: (STAGE.y0 + STAGE.y1) / 2 };
		for (const at of [TITLE_AT.give, TITLE_AT.coachLift, TITLE_AT.starLift]) {
			say("bench", tl.title.t0 + at + 150, 0.9, on, -41);
		}
	}
	if (won) {
		const s: Side = won.home ? HOME : otherOf(HOME);
		const till = tl.title ? tl.title.t0 : won.t + STORM_MS;
		for (let t = won.t + 250; t < till; t += between(t, 30, STORM_EVERY)) {
			const first = t < won.t + 1500;
			say("bench", t, first ? 1 : 0.75, first ? benchAt(s) : heart(t), -41);
		}
	}

	// NEVER ON TOP OF EACH OTHER, nor the same man again at once. (A bench is
	// up over anything.)
	said.sort((a, b) => a.t - b.t);
	const last = new Map<number, number>();
	let t = -Infinity;
	const out: Cue[] = [];
	for (const { who, ...c } of said) {
		if (c.kind !== "bench") {
			if (c.t - t < APART || c.t - (last.get(who) ?? -Infinity) < AGAIN) {
				continue;
			}
			t = c.t;
			last.set(who, c.t);
		}
		out.push(c);
	}
	return out;
};
