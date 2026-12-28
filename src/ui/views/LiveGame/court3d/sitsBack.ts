// HIS WEIGHT ON HIS SPOT. Where every man goes comes from the NBA's tracking -
// how far off his man he guards, how near the rim they pile up, how close two
// of them ever get - and what that follows of a man is the middle of him, over
// his feet: a shooter bent right over his dribble at the free throw line and
// then stood up to shoot is in the same spot by it, to within half an inch (74
// free throws in 22 games), as the middle of his weight is, and as his hips are
// not. Ours had their hips there. A man on his feet has his hips behind his
// weight, as far as he is bent over: a third of a foot, near enough - on film,
// and as ours are drawn - so every man was that much too far on the way he
// faces. Two of them facing each other, one bent over the ball and the other in
// his stance, were as far apart on the floor as NBA men are and their chests
// were .7 of a foot nearer than theirs ever get: belly to belly, heads in each
// other, stood up straight for want of the room to bend. And all of them facing
// the rim under a shot, one pile.
//
// So here, once it is settled where they all go: how far off his spot each
// man's hips are, for the middle of his weight to be on it. What his hips do is
// all his body asks of where he is (see evaluate.ts whereAt): his feet, his
// hands and the ball in them go with it.
import type { CourtTimeline, Sits, Track } from "./director.ts";
import { lastT0 } from "./dribbleClock.ts";
import {
	ballSegAt,
	deadAt,
	wouldFace,
	forgetTurns,
	inOneFrame,
	onBallAt,
	SITS_MS,
	SITS_PER_FT,
} from "./evaluate.ts";
import type { AnimName } from "./poses.ts";

// How far behind his weight his hips are, by what he is at, feet: the middle of
// NBA men's on film (their joints, off 40 minutes of it) - much the same
// whatever pace they go at, and whichever way. Down on the man with the ball,
// on his own dribble, with it in his hands, up to shoot it, up at a shot, and
// any other man in the play.
const ON_BALL = 0.4;
const DRIBBLES = 0.41;
const HOLDS = 0.33;
const SHOOTS = 0.18;
const GOES_UP = 0.22;
const PLAYS = 0.29;

const all = (names: AnimName[], ft: number): [AnimName, number][] =>
	names.map((name) => [name, ft]);
// (At anything that is not here, by whether he has the ball.) WHERE WHAT PUTS
// HIM THERE IS HIS HANDS, OR HIS HIPS - up at the rim, or for the ball; down on
// the floor; on somebody - he is where he is for that already: none.
const AT = new Map<AnimName, number>([
	...all(
		[
			"shoot",
			"shootKick",
			"shootSplit",
			"shootPush",
			"shootLeanL",
			"shootLeanR",
			"shootHigh",
			"shootHighKick",
			"shootHighSplit",
			"shootQuick",
			"shootQuickKick",
			"shootQuickSplit",
			"setShot",
			"setShotDeep",
			"fade",
			"fadeOne",
		],
		SHOOTS,
	),
	...all(["contest", "contestTwo", "contestFace"], GOES_UP),
	...all(
		[
			"layup",
			"fingerRoll",
			"layupClutch",
			"layupHop",
			"lobLayup",
			"lobLayupTwo",
			"floater",
			"floaterKick",
			"scoop",
			"powerLayup",
			"reverseLayup",
			"spinMove",
			"spinMoveDeep",
			"euroStep",
			"euroStepHigh",
			"hook",
			"hookSky",
			"dunk",
			"dunkKnee",
			"dunk1",
			"dunk1Wing",
			"dunkPump",
			"dunkPump1",
			"dunk360",
			"windmill",
			"tomahawk",
			"tomahawkTwo",
			"heave",
			"rebound",
			"board",
			"boardTuck",
			"boardSplit",
			"boardHigh",
			"boardOne",
			"tip",
			"tipSet",
			"tipShot",
			"block",
			"blockSwat",
			"blockTwo",
			"chaseDown",
			"dunkedOn",
			"snatch",
			"pickup",
			"poke",
			"pokeSwipe",
			"pokeChop",
			"strip",
			"hack",
			"hackHandsUp",
			"hackTwo",
			"hackBody",
			"fall",
			"takeCharge",
			"takeChargeFold",
			"chargeDown",
			"chargeDownFold",
			"offFeet",
			"sitFloor",
			"reel",
			"stumble",
			"pulledUp",
			"helpUp",
			"chestBump",
			"dap",
			"dapPat",
			"dapHug",
			"embrace",
			"embraceUp",
			"embraceMan",
			"embraceManUp",
			"shake",
			"shakeOff",
			"shakeHeld",
			"handOver",
			"highFive",
			"reachFive",
			"lowFive",
			"laneSet",
			"laneSetUp",
			"laneSetHips",
		],
		0,
	),
]);
// (What he is at for how far back he sits, ms: his act then.)
const actAt = (tr: Track, t: number): AnimName | undefined => {
	for (let k = lastT0(tr.acts, t); k >= 0; k--) {
		const a = tr.acts[k]!;
		if (t < a.t1 && !(a.flash || a.quiet)) {
			return a.anim;
		}
		if (t - a.t0 > ACT_LONGEST) {
			break;
		}
	}
	return undefined;
};
const ACT_LONGEST = 10000;

// (None right at either end of a part of the game, nor as he comes on or goes
// off - what goes on from there has him on his spot - nor this long before it,
// ms: how fast he is going there is read off where he was.)
const CLEAR = 150;
// (Each point reaches this far either way.)
const REACH = 2 * SITS_MS;
// (On his spot no longer than so many of them, he is all in one stretch: that
// takes less keeping than two do.)
const NONE_MOST = 40;
// (Which way he would face is read this often, ms: his hips are eased round from
// one to the next, as he turns.)
const FACES_MS = 2 * SITS_MS;
// (Eased so, what swings about in it comes to nothing: by this much more, and
// on the average he is as far back as he should be - beside the way he is really
// turned, moment by moment, at ten times the work.)
const EASED = 1.1;

// When he is on the floor, from `from` to `to`: each stretch of it, with nobody
// held to be anywhere at either end.
const spansOf = (tr: Track, from: number, to: number): [number, number][] => {
	const spans: [number, number][] = [];
	for (const [i, [at, on]] of tr.shown.entries()) {
		if (on) {
			const t0 = Math.max(from, at) + CLEAR + REACH;
			const t1 = Math.min(to, tr.shown[i + 1]?.[0] ?? to) - CLEAR - REACH;
			if (t1 > t0) {
				spans.push([t0, t1]);
			}
		}
	}
	return spans;
};
// (Those where he has to be right on his spot: all of each act that has him
// there.)
const putThere = (tr: Track): [number, number][] =>
	tr.acts
		.filter((a) => !(a.flash || a.quiet) && AT.get(a.anim) === 0)
		.map((a): [number, number] => [a.t0 - REACH, a.t1 + REACH]);

// Everybody's, from `from` on: a part of the game staged on its own, all of it
// before then as it was. While the ball is in play, that is: the tracking stops
// with the clock, and where he is then - on the line, in the huddle - is his
// own.
export const sitBack = (tl: CourtTimeline, from = 0): void => {
	const men = [...tl.tracks.values()]
		.filter((tr) => tr.pid >= 0)
		.map((tr) => ({
			tr,
			spans: spansOf(tr, from, tl.end),
			there: putThere(tr),
			sits: [] as Sits[],
			// (Under way: from when, which way he faces and when that was read, and
			// how far.)
			t0: 0,
			yaw: 0,
			seen: -Infinity,
			by: [] as number[],
			// (On his spot since the last of those: so many of them none.)
			none: 0,
		}));
	const done = (m: (typeof men)[number]) => {
		if (m.by.length > 0) {
			m.sits.push({ t0: m.t0, by: Int8Array.from(m.by) });
			m.by = [];
		}
		m.none = 0;
	};
	for (let t = Math.ceil(from / SITS_MS) * SITS_MS; t < tl.end; t += SITS_MS) {
		const seg = deadAt(tl, t) ? undefined : ballSegAt(tl, t);
		const on = seg && onBallAt(tl, t);
		inOneFrame(() => {
			for (const m of men) {
				const { tr } = m;
				const within = ([t0, t1]: [number, number]) => t > t0 && t < t1;
				if (!on || !m.spans.some(within) || m.there.some(within)) {
					m.seen = -Infinity;
					m.none += 1;
					if (m.none > NONE_MOST) {
						done(m);
					}
					continue;
				}
				const act = actAt(tr, t);
				let ft = act && AT.get(act);
				if (ft === undefined) {
					ft = PLAYS;
					if (seg.kind === "hold" && seg.pid === tr.pid) {
						ft = seg.style === "hold" ? HOLDS : DRIBBLES;
					} else if (on.guard === tr.pid) {
						ft += (ON_BALL - PLAYS) * on.w;
					}
				}
				if (t - m.seen >= FACES_MS) {
					m.seen = t;
					m.yaw = wouldFace(tl, tr, t);
				}
				const back = -ft * EASED * SITS_PER_FT;
				if (m.by.length === 0) {
					m.t0 = t - REACH;
				} else {
					for (; m.none > 0; m.none--) {
						m.by.push(0, 0);
					}
				}
				m.none = 0;
				m.by.push(
					Math.round(back * Math.cos(m.yaw)),
					Math.round(back * Math.sin(m.yaw)),
				);
			}
		});
	}
	for (const m of men) {
		done(m);
		if (m.sits.length > 0) {
			m.tr.sits = m.sits;
		}
	}
	forgetTurns(men.map(({ tr }) => tr));
};
