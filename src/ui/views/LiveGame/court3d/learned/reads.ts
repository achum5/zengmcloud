// WHAT A DEFENDER SEES, AND WHEN: by his ratings - and who breaks down on a
// basket at the rim.
//
// The steps the five take (guardStep.ts, helpStep.ts) are an ordinary NBA man's
// for what is in front of him. Whoever he was, he saw all of it as it happened:
// the same men with a defensive IQ of 80 and of 35 guarded alike, and a layup
// that went in looked like one that did not (nobody in the way 37 and 33 times
// in 100; NBA 53 and 32). So each of them now steps by what he has seen so far.
//
// HIS OWN WAY. A man who reads the game sees it coming, one who does not sees
// it late, and by it goes where he would have had to a moment ago: nothing else
// is told apart, and what comes of it - beaten off the dribble, a step behind
// his man, a late second man - comes of it by itself. How much, from how
// much real men differ (81 SportVU games of 2015-16, each man against himself
// in other games): a drive gets by one defender more than by another with a
// spread of 10 in 100, and one driver gets by more than another with as much; a
// tenth of a second is 12. How closely they go with a man off the ball differs
// by .056 of his pace, a tenth of a second is .025.
//
// WHO BREAKS DOWN. The game says whether it goes in. In the NBA the two are not
// alike before that either: the man who catches it at the rim and scores is 6.4
// ft from his own, who had lost him, and past his man with nobody come over
// when he makes his own way in. So on a basket there somebody has not seen it:
// he watched the ball while his man went, he was a beat late as the drive came
// at him, or he never came over. For so long he goes by how it was as he looked
// away; then he sees it, and is late. The better he is the seldomer and the
// shorter. And on a miss whoever could come over saw it early, the better the
// sooner.

import type { RatingKey } from "../ratings.ts";
import type { Kind } from "./engine.ts";

// How good he is next to an ordinary NBA man, in so many of their spreads: `on`
// the man with the ball, helping `off` it, and getting by his man with it
// (`goes`). The game's own: its perimeter and team defense, its ball handling.
export type Wits = { on: number; off: number; goes: number };

// Getting by is told by real drives (6,150 touches of 1.5 s and more from out
// past 18 ft, 2015-16 ratings): the shorter, the quicker and the better he
// handles it, in that order. Height counts against him: rated by his handle and
// legs alone, a tall man who can dribble a little went by as a guard does.
const WORTH: Record<keyof Wits, Partial<Record<RatingKey, number>>> = {
	on: { hgt: 0.5, stre: 0.5, spd: 2, jmp: 0.5, diq: 1 },
	off: { hgt: 1, stre: 1, spd: 1, jmp: 0.5, diq: 2 },
	goes: { hgt: -0.6, drb: 0.35, spd: 0.3 },
};
// (The mean and the spread of it, of the men who do it: between the NBA's of
// 2015-16 and a league's of the game's own.)
const MEN: Record<keyof Wits, [mean: number, sd: number]> = {
	on: [54.7, 7.1],
	off: [52, 5.7],
	goes: [10.4, 8.8],
};
const MOST = 2.5;

export const ORDINARY: Wits = { on: 0, off: 0, goes: 0 };

// Man m's, from what the nets see of him (../rated/inputs.ts): so many a man,
// a 1 after them for one who has his.
export const witsOf = (
	rated: ArrayLike<number>,
	m: number,
	{ keys, mu, sd }: { keys: string[]; mu: number[]; sd: number[] },
): Wits => {
	const n = keys.length + 1;
	if (rated[(m + 1) * n - 1] !== 1) {
		return ORDINARY;
	}
	const at = (what: keyof Wits): number => {
		let sum = 0;
		let all = 0;
		for (const [k, key] of keys.entries()) {
			const by = WORTH[what][key as RatingKey] ?? 0;
			sum += by * (mu[k]! + sd[k]! * rated[m * n + k]!);
			all += Math.abs(by);
		}
		const [mean, spread] = MEN[what];
		return Math.max(-MOST, Math.min(MOST, (sum / all - mean) / spread));
	};
	return { on: at("on"), off: at("off"), goes: at("goes") };
};

// (Tenths late, for each spread worse he is; on the ball, and for each the man
// with it is better.)
// (By that alone the good handler got by no oftener than the man who only shoots:
// the way in was drawn for them both, and each man on him kept up as well. Of the
// drives of 8 ft and more, by who has it, the slowest to the best, how often he
// got by: NBA 41 / 52 / 60 / 67 / 71 in 100, ours 62 / 47 / 57 / 52 / 52, so
// 42 / 43 / 55 / 66 / 72. 1,441 plays of the game played on from the same starts.)
const OWN_ON = 0.65;
const OWN_GOES = 2.6;
const OWN_OFF = 2;
// (And an ordinary man a tenth ahead of it: he knows what is coming as often as
// not. Going by it as it happens a drive got by him 66 times in 100, so 62; NBA
// 57. And with nobody in the way at the end of it 31, so 21; NBA 15.)
const EARLY = 1;
// (Nobody is later, or sooner, than this: tenths.)
const LATEST = 5;

// How late he sees them, tenths (less than 0: ahead of it): `ball`, the man with
// it, if he is the one on him.
export const ownLate = (his: Wits, ball?: Wits): number =>
	Math.max(
		-LATEST,
		Math.min(
			LATEST,
			(ball ? OWN_GOES * ball.goes - OWN_ON * his.on : -OWN_OFF * his.off) -
				EARLY,
		),
	);

// One of them who does not see it - or, less than 0 `long`, sees it early.
export type Read = {
	// (Index into men.)
	who: number;
	// He has lost his man, off the ball; is beaten by him, on it; or it is all
	// but his man he sees so: the help.
	what: "lost" | "beaten" | "help";
	// The tenth he looks away, and for how many he sees nothing new.
	at: number;
	long: number;
};

// (Settled this long before the shot, tenths.)
export const READ_FROM = 26;
// When each looks away, before the shot, and how much of a tenth he is less
// late with each after he looks again.
const FROM: Record<Read["what"], number> = { lost: 26, beaten: 20, help: 24 };
const BACK: Record<Read["what"], number> = {
	lost: 0.5,
	beaten: 0.5,
	help: 0.1,
};
// How often, and for how long, an ordinary man: on a basket he catches it for,
// on one he makes his own way to, and on their misses. (Fitted on every layup of
// 8 games played again twice over, told by the 8 whole: nobody in the way as it
// goes up, baskets and misses, NBA | before | now. Off a catch 55 and 30 in 100
// | 37 and 30 | 43 and 29, his own man 6.4 and 5.4 ft off | 3.9 and 3.7 | 6.2
// and 4.0. On his own way 43 and 26 | 32 and 31 | 34 and 24, 5.8 and 5.6 ft |
// 4.8 and 4.6 | 6.3 and 4.4.)
type Odds = Partial<Record<Read["what"], [share: number, long: number]>>;
const CAUGHT: { made: Odds; missed: Odds } = {
	made: { lost: [1, 16], help: [0.8, 12] },
	missed: { lost: [0.25, 9], help: [1, -6] },
};
const OWN_WAY: { made: Odds; missed: Odds } = {
	made: { beaten: [0.6, 7], help: [0.9, 13] },
	missed: { help: [1, -6] },
};
// (By his ratings: so much seldomer and shorter with each spread better, as a
// power of e. On a basket at the rim his man is 1 to 1.35 ft farther off a defender
// for each spread worse he is; real defenders differ there by a spread of 1.41,
// each against himself in other games. And beaten by him, as much the oftener with
// each the man who has it is better at getting by.)
const BY = 0.3;
const LONGEST = 20;
const SOONEST = -8;

// Who does on this shot: `his` has the man who shoots it, `help` is the nearest
// of the rest to where it goes up from, -1 for none.
export const readsOf = (
	word: { kind: Kind; made?: boolean },
	catches: boolean,
	rel: number,
	his: number,
	help: number,
	wits: readonly Wits[],
	draw: () => number,
	// (The man who makes his way there with it.)
	goer?: number,
): Read[] => {
	if (word.kind !== "rim" || word.made === undefined) {
		return [];
	}
	const odds = (catches ? CAUGHT : OWN_WAY)[word.made ? "made" : "missed"];
	const out: Read[] = [];
	for (const what of ["lost", "beaten", "help"] as const) {
		const u = draw();
		const v = draw();
		const who = what === "help" ? help : his;
		const [share, long] = odds[what] ?? [0, 0];
		if (who < 0) {
			continue;
		}
		const good =
			what === "beaten"
				? wits[who]!.on - (goer === undefined ? 0 : wits[goer]!.goes)
				: wits[who]!.off;
		const more = Math.exp(long < 0 ? BY * good : -BY * good);
		if (u < share * more) {
			out.push({
				who,
				what,
				at: rel - FROM[what],
				long: Math.max(SOONEST, Math.min(LONGEST, long * more * (0.5 + v))),
			});
		}
	}
	return out;
};

// How late he is by it at tenth t.
export const lateBy = ({ what, at, long }: Read, t: number): number => {
	const into = t - at;
	if (into <= 0) {
		return 0;
	}
	if (long < 0) {
		return Math.max(long, -into / 2);
	}
	return into <= long ? into : Math.max(0, long - BACK[what] * (into - long));
};

// OFF THE MAN IT GOES TO NEXT. Whoever gets a pass in the NBA has been left for
// the ball, as a rule: that is why he gets it. As it leaves, his man is that much
// farther off him than men on somebody so placed are - by what comes of it: he
// shoots a three off it, shoots off it closer in, gets it out wide and plays on,
// or inside. It opens up over the last 1.5 s, the ball on its way in, and is at
// its most as it is thrown (22,700 passes of 105 SportVU games, handoffs apart;
// how far off he would be, by where the ball and the five are, taken off it).
// Ours were as near him as men are on anybody, but on a man to shoot a three -
// and back on him .6 s before he got it.
//
// So he takes himself to be that much nearer his man than he is, and stands the
// farther to the ball and the rim, till he takes in the pass (takesIn.ts). By who
// he is, on one to shoot a three, as much farther as real men differ (1,446
// threes of 59 SportVU games, each man against himself in other games): defenders
// by a spread of 1 ft, and men they leave by 1.4 - the poor shooters.
//
// (LEFT is what he is told, two to four times what comes of it, and .4 s sooner:
// the rest of what holds him to his man still does. As it is thrown for a three,
// 1.2 to 1.6 s before the shot, over men so placed: NBA 4.8 ft, ours 2.5 -> 4.0; a
// shot closer in 2.6, 0 -> 1.9; out wide to play on 1.3, .4 -> .9.)
export type LeftFor = "three" | "two" | "out" | "in";
// (So long before it is thrown, tenths.)
const LEFT_AT = [0, 4, 8, 12, 16, 20, 30];
export type Left = Record<LeftFor, number[]>;
export const LEFT: Left = {
	three: [8.5, 9.5, 10, 9, 7, 5.5, 2],
	two: [12, 13.5, 14, 12.5, 10, 7, 3],
	out: [3.6, 3.8, 3, 1.8, 0.5, 0, 0],
	in: [2, 2, 1, 0.3, 0, 0, 0],
};
// (Off the catch, to him: a three so long after it was thrown, tenths, a shot
// closer in; and a three nobody has been picked to throw him yet, about.)
export const LEFT_THREE = 25;
export const LEFT_TWO = 16;
export const LEFT_SHOT = 13;
const HELPS_WORSE = 2.2;
const HELPS_POOR = 2.8;
const HELPS_MOST = 18;
// (The three-point rating of the men who shoot them, and its spread.)
const SHOOTS_TP = 58;
const SHOOTS_SD = 12;
// How much farther off him, ft, so many tenths before it is thrown to him.
export const helpsOff = (
	his: Wits,
	tp: number | undefined,
	what: LeftFor,
	goes: number,
	left = LEFT,
): number => {
	const at = left[what];
	let k = 0;
	while (k < LEFT_AT.length - 2 && goes >= LEFT_AT[k + 1]!) {
		k++;
	}
	const by = Math.max(
		0,
		Math.min(1, (goes - LEFT_AT[k]!) / (LEFT_AT[k + 1]! - LEFT_AT[k]!)),
	);
	const far = at[k]! + (at[k + 1]! - at[k]!) * by;
	if (what !== "three") {
		return far;
	}
	const shoots =
		tp === undefined
			? 0
			: Math.max(-2, Math.min(2, (tp - SHOOTS_TP) / SHOOTS_SD));
	const own = -HELPS_WORSE * his.off - HELPS_POOR * shoots;
	return Math.max(
		-HELPS_MOST,
		Math.min(HELPS_MOST, far + (own * far) / at[0]!),
	);
};

// (Ahead of it, he goes by how they have gone over so long, tenths.)
const WENT = 4;

// Where man m is at tenth f to one who sees him so late, along the floor (`c` 0)
// or across it (1): `gen`, where the ten are at each.
export const whereSeen = (
	gen: ArrayLike<number>,
	m: number,
	f: number,
	c: 0 | 1,
	late: number,
): number => {
	const now = gen[(f * 10 + m) * 2 + c]!;
	if (late === 0) {
		return now;
	}
	if (late < 0) {
		return now - ((now - gen[((f - WENT) * 10 + m) * 2 + c]!) * late) / WENT;
	}
	const k = Math.max(0, f - late);
	const a = Math.floor(k);
	const from = gen[(a * 10 + m) * 2 + c]!;
	return k === a
		? from
		: from + (gen[((a + 1) * 10 + m) * 2 + c]! - from) * (k - a);
};
