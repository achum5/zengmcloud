import { COLLEGE_SEASONS, isCollegeTid } from "../../../common/college.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { MoodTrait, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import value from "../player/value.ts";
import updateOvrMeanStd from "../player/updateOvrMeanStd.ts";
import { collegeLevelPlayers } from "./players.ts";
import { schoolRanksNow } from "./ranks.ts";
import { keepsRealDraftYear, realDraftYear } from "./realDraft.ts";

// WHO DECLARES FOR THE DRAFT (Alex, 2026-12-06: every college player has a
// real chance, as realistic as possible, the top guys 99-100%).
//
// Real NIL-era early entry (NBA's lists): college early entrants fell from
// about 153 a year (2016-19) to 162 (2024), 82 (2025) and 61 (2026), and
// those still in at the withdrawal deadline from about 72 to 62, 32 and 26.
// In 2026, 25 of the 26 were drafted: every projected lottery pick, most of
// the first round (Peat at 30, Cenac at 27), a few second-rounders; the
// projected late firsts and seconds who withdrew (Yessoufou ~30, Momcilovic,
// Allen, Tanner, Richmond, Stojakovic, Fears, Bidunga...) went back for NIL
// money, a better stock or another year, some through the portal. 29 of the
// 54 college picks were out of eligibility. Freshmen declare to go (16 of 23
// stayed in), juniors mostly to test the waters (3 of 22).
//
// So each underclassman's chance turns on where he'd go on a draft board of
// everyone who could be in it, as the CPU drafts (by value): his projected
// pick, the expected slot after the players above him who'd be there. Then
// a little for his class, his mood traits, his school, an injury, and NIL.
//
// Two steps, as in real life: when the national title game is over, those
// whose roll is under their chance to declare declare (some only testing the
// waters); at the withdrawal deadline (the college season's end) the board is
// only the players still in it, and each declared player stays in if the
// same roll is under his chance on that board. The rest withdraw.

// Projected pick (on a 30-team board) -> chance he ends up in the draft.
const LEAVE_CURVE: [number, number][] = [
	[1, 0.996],
	[5, 0.995],
	[10, 0.99],
	[14, 0.975],
	[20, 0.94],
	[25, 0.87],
	[30, 0.75],
	[35, 0.55],
	[40, 0.38],
	[45, 0.25],
	[50, 0.17],
	[60, 0.08],
	[70, 0.04],
	[85, 0.015],
	[100, 0.008],
	[130, 0.003],
	[200, 0.001],
];

// Projected pick -> chance someone who won't stay in declares anyway, to
// test the waters (by class below): the borderline ones.
const TEST_CURVE: [number, number][] = [
	[1, 0],
	[15, 0.1],
	[25, 0.22],
	[60, 0.22],
	[90, 0.11],
	[130, 0.04],
	[200, 0.007],
	[300, 0],
];
// By class year (freshman first): freshmen who declare mostly mean it,
// juniors test the waters.
const TEST_BY_YEAR = [0.6, 0.85, 1.2, 0.8];

// Log-odds of his chance by class year at the same pick: an older player
// has less to gain from another season.
const YEAR_LOGIT = [0, 0, 0.15, 0.4];

const logit = (p: number) => Math.log(p / (1 - p));
const sigmoid = (x: number) => 1 / (1 + Math.exp(-x));

const interpolate = (
	curve: [number, number][],
	x: number,
	f = (y: number) => y,
) => {
	if (x <= curve[0]![0]) {
		return f(curve[0]![1]);
	}
	for (let i = 1; i < curve.length; i++) {
		const [x1, y1] = curve[i]!;
		if (x <= x1) {
			const [x0, y0] = curve[i - 1]!;
			const t = (x - x0) / (x1 - x0);
			return f(y0) + t * (f(y1) - f(y0));
		}
	}
	return f(curve.at(-1)![1]);
};

// A pick on this league's board as on a 30-team one.
const pickOn30 = (pick: number) =>
	(pick * 30) / Math.max(1, g.get("numActiveTeams"));

export type DraftWhy = { text: string; amount: number };

export type DraftOdds = {
	// Projected pick: his expected slot on the board.
	pick: number;
	// Chance he ends up in the draft (declares and stays in), and its
	// log-odds before any NIL offer from a coach.
	chance: number;
	logit: number;
	// Chance he declares at all, testing the waters included.
	declare: number;
	// Each thing beyond his projected pick that moves it, in log-odds.
	why: DraftWhy[];
};

export type DraftOddsPlayer = Pick<
	Player,
	"value" | "moodTraits" | "injury" | "ratings"
> & {
	school?: { sid: number; year0: number };
};

// His chance at a projected pick in his `year`th season (1 = freshman).
export const draftOdds = (
	p: DraftOddsPlayer,
	pick: number,
	year: number,
	rankOf: (sid: number) => number | undefined,
): DraftOdds => {
	const pick30 = pickOn30(pick);
	const firstRound = pick30 <= 30;
	const why: DraftWhy[] = [];
	const add = (text: string, amount: number) => {
		why.push({ text, amount });
	};

	const yearAmount = YEAR_LOGIT[Math.min(YEAR_LOGIT.length, year) - 1] ?? 0;
	if (yearAmount >= 0.3) {
		add("One season of eligibility left", yearAmount);
	}

	const traits = new Set<MoodTrait>(p.moodTraits ?? []);
	if (traits.has("L")) {
		add("Loyal to his school", -0.6);
	}
	if (traits.has("F")) {
		add("Wants the spotlight of the pros", 0.35);
	}
	if (traits.has("$")) {
		if (firstRound) {
			add("Wants first-round money", 0.35);
		} else {
			add("His NIL pays more than the second round", -0.35);
		}
	}
	if (traits.has("W") && p.school) {
		const rank = rankOf(p.school.sid);
		if (rank !== undefined && rank <= 25) {
			add("Wants to win a title first", -0.4);
		}
	}

	const ratings = p.ratings.at(-1);
	if (ratings && year <= 2 && pick30 > 14 && ratings.pot - ratings.ovr >= 12) {
		add("His stock can still rise", -0.35);
	}
	if (p.injury.gamesRemaining > 25 && pick30 > 10) {
		add("Coming back from an injury", -0.5);
	}

	const rate = g.get("collegeDepartureRate");
	let x = interpolate(LEAVE_CURVE, pick30, logit) + yearAmount;
	for (const row of why) {
		if (row.text !== "One season of eligibility left") {
			x += row.amount;
		}
	}
	x += rate > 0 ? Math.log(rate) : -Infinity;
	const chance = sigmoid(x);
	const test = helpers.bound(
		interpolate(TEST_CURVE, pick30) *
			(TEST_BY_YEAR[Math.min(TEST_BY_YEAR.length, year) - 1] ?? 1),
		0,
		0.9,
	);
	return {
		pick,
		chance,
		logit: x,
		declare: chance + (1 - chance) * test,
		why,
	};
};

// What NIL above his ask takes off: a coach paying twice his ask halves the
// odds he stays in the draft, which keeps a projected late first in school
// sometimes and a lottery pick almost never.
const nilPull = (ratio: number) => Math.log2(helpers.bound(ratio, 0.5, 3));

// His chance of staying in the draft if his school offers this NIL.
export const chanceAtOffer = (
	odds: { logit: number },
	ask: number,
	offer = ask,
) => sigmoid(odds.logit - nilPull(offer / Math.max(1, ask)));

// --- The board -----------------------------------------------------------------

type BoardRow<T> = {
	p: T;
	// His value now (else p.value), as the draft takes players.
	value?: number;
	// His `year`th season (1 = freshman) if he's an underclassman, who can
	// go back; undefined for those sure to be in (out of eligibility,
	// overseas, already in).
	year?: number;
};

// Everyone who could be in a draft, best first: each one's projected pick
// is 1 + how many of those above him are expected to be in it, an
// underclassman counting as his chance. Underclassmen not in `only` (when
// given) have already said they're going back and count for nothing.
export const rankBoard = <T extends DraftOddsPlayer & { pid: number }>(
	rows: BoardRow<T>[],
	rankOf: (sid: number) => number | undefined,
	only?: Set<number>,
) => {
	const valueOf = (row: BoardRow<T>) => row.value ?? row.p.value;
	const sorted = [...rows].sort((a, b) => valueOf(b) - valueOf(a));
	const out = new Map<number, DraftOdds>();
	let above = 0;
	for (const row of sorted) {
		if (row.year === undefined) {
			above += 1;
			continue;
		}
		if (only && !only.has(row.p.pid)) {
			continue;
		}
		const odds = draftOdds(row.p, 1 + above, row.year, rankOf);
		out.set(row.p.pid, odds);
		above += odds.chance;
	}
	return out;
};

// When the college level arrives, who from the classes already in school
// would have left in an earlier season: each class on its own, his pick
// taken as where he'd be on a board with the other classes' players
// between (about four of theirs for each of his class above him).
export const turnOnDeclarers = <T extends DraftOddsPlayer>(
	rows: { p: T; year: number }[],
) => {
	const sorted = [...rows].sort((a, b) => b.p.value - a.p.value);
	return sorted
		.filter(
			({ p, year }, i) =>
				Math.random() < draftOdds(p, 1 + 4 * i, year, () => undefined).chance,
		)
		.map(({ p }) => p);
};

// --- This league's board ------------------------------------------------------

// The draft whose board it is: this season's until the college season ends
// (the withdrawal deadline, collegeSeasonEnd at the draft lottery), then
// next season's.
export const boardSeason = () =>
	g.get("phase") >= PHASE.DRAFT_LOTTERY ? g.get("season") + 1 : g.get("season");

// Declarations are in for this season's draft (Stay or Leave is open).
const declaredStage = (draftSeason: number) =>
	g.get("collegeStayOpen") === draftSeason;

// The board's rows for a draft: underclassmen at school then (returning
// next season if it's next season's), those out of eligibility, and the
// class already in (overseas prospects, and college players who entered).
export const boardRows = async (draftSeason: number) => {
	const rows: BoardRow<Player>[] = [];
	// Everyone's value as of now on the league's scale (a stored one can be
	// from before his last ratings change).
	await updateOvrMeanStd();
	const valueNow = (p: Player) =>
		value(p, { ovrMean: local.playerOvrMean, ovrStd: local.playerOvrStd });
	for (const p of await collegeLevelPlayers()) {
		if (
			!isCollegeTid(p.tid) ||
			!p.school ||
			p.school.exit !== undefined ||
			(p.recruit && !p.recruit.transfer) ||
			p.school.year0 > draftSeason
		) {
			continue;
		}
		const year = draftSeason - p.school.year0 + 1;
		if (keepsRealDraftYear(p)) {
			// A real player whose real class is kept: in his class's draft, and
			// never declaring before it (realDraft.ts).
			if (realDraftYear(p) <= draftSeason || year >= COLLEGE_SEASONS) {
				rows.push({ p, value: valueNow(p) });
			}
			continue;
		}
		rows.push({
			p,
			value: valueNow(p),
			year: year < COLLEGE_SEASONS ? year : undefined,
		});
	}
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		// (Not high schoolers committed to a school.)
		if (
			p.draft.year === draftSeason &&
			(!p.school || p.school.exit !== undefined)
		) {
			rows.push({ p, value: valueNow(p) });
		}
	}
	return rows;
};

// Each underclassman's odds for the coming draft, as the pages show them:
// before declarations, his chance to go; once they're in, a declared
// player's chance to stay in (the board of those still in) and nothing for
// those going back.
export const draftBoardNow = async () => {
	const draftSeason = boardSeason();
	const rows = await boardRows(draftSeason);
	const ranks = schoolRanksNow();
	const rankOf = (sid: number) => ranks.get(sid);
	if (declaredStage(draftSeason)) {
		// (Worked out when they declared: stay.ts.)
		const odds = new Map<number, DraftOdds>();
		for (const { p, year } of rows) {
			const draft = p.stay?.season === draftSeason ? p.stay.draft : undefined;
			// (Not one his coach has talked into coming back.)
			if (year !== undefined && draft && p.stay!.answer !== "yes") {
				odds.set(p.pid, {
					pick: draft.pick,
					chance: sigmoid(draft.logit),
					logit: draft.logit,
					declare: 1,
					why: draft.why,
				});
			}
		}
		return { draftSeason, declared: true, odds };
	}
	return { draftSeason, declared: false, odds: rankBoard(rows, rankOf) };
};
