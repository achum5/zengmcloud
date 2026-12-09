import {
	COLLEGE_SEASONS,
	draftStockText,
	isCollegeTid,
	schoolTid,
} from "../../../common/college.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { MoodTrait, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local, logEvent } from "../../util/index.ts";
import value from "../player/value.ts";
import updateOvrMeanStd from "../player/updateOvrMeanStd.ts";
import { collegeLevelPlayers } from "./players.ts";
import { schoolRanksNow } from "./ranks.ts";
import {
	collegeFeedsDraft,
	keepsRealDraftYear,
	realDraftYear,
} from "./realDraft.ts";
import { collegeLineOf } from "./stats.ts";
import {
	draftMoveText,
	playerLink,
	schoolLink,
	type DraftMove,
} from "../../util/collegeEventText.ts";
import { userSchoolTids } from "./shownSchool.ts";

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
// A stay-or-leave decision, as in real life (Alex, 2026-12-07): his draft
// stock decides most of it, and the rest nudges the borderline ones (his
// mood traits, age, minutes, NIL, a title shot, an injury, family). Across
// recent drafts a projected lottery pick goes about 99 times in 100 (Barnes,
// Sullinger, Smart, Cauley-Stein went back before NIL; almost nobody since),
// a projected late first goes most of the time, and a projected second-
// rounder about half the time, the rest going back for NIL money that beats
// a non-guaranteed second-round deal or a two-way. A coach's NIL pitch moves
// a late first or a second-rounder, hardly a lottery pick, whose rookie deal
// dwarfs any NIL.
//
// One decision, with the rest of Stay or Leave (Alex, 2026-12-08: the
// college offseason alongside the pros', from their draft lottery): those
// whose roll is under their chance go pro, on the scouts' board (the one
// Draft Scouting, the player page and Stay or Leave show: the players as the
// scouts rate them, as mock drafts do - Alex, 2026-12-08: a #4 on Draft
// Scouting showed "7%, proj. pick 59" from his true ratings), and a coach's
// NIL pitch gets his answer on the spot, as a re-sign does. No testing the
// waters, no combine. The rest go back to school.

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

// Log-odds of his chance by class year at the same pick: an older player
// has less to gain from another season.
const YEAR_LOGIT = [0, 0, 0.15, 0.4];

const logit = (p: number) => Math.log(p / (1 - p));
export const sigmoid = (x: number) => 1 / (1 + Math.exp(-x));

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
	// Each thing beyond his projected pick that moves it, in log-odds.
	why: DraftWhy[];
	// Sure to be in it: out of eligibility after this season, or already in
	// (an overseas prospect, a college player who entered).
	final?: boolean;
};

export type DraftOddsPlayer = Pick<
	Player,
	"value" | "moodTraits" | "injury" | "ratings"
> & {
	pid?: number;
	born?: { year: number };
	school?: { sid: number; year0: number; nil?: number };
};

// Where a pick falls, as a draft board says it: "late first round".
export const stockText = (pick: number) =>
	draftStockText(pick, g.get("numActiveTeams"), g.get("numDraftRounds"));

// One in ten players' families could use a pro paycheck now, fixed per
// player.
const familyNeedsMoney = (pid: number | undefined) =>
	pid !== undefined && ((pid * 2654435761) >>> 0) % 10 === 0;

// His chance at a projected pick in his `year`th season (1 = freshman),
// with his minutes a game this season when known. `draftSeason`: the
// draft's (else his school's season `year`, or this one).
export const draftOdds = (
	p: DraftOddsPlayer,
	pick: number,
	year: number,
	rankOf: (sid: number) => number | undefined,
	mpg?: number,
	draftSeason?: number,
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
	if (mpg !== undefined && mpg < 15 && pick30 > 14) {
		add("Wants a bigger role first", -0.3);
	}
	if (p.injury.gamesRemaining > 25 && pick30 > 10) {
		add("Coming back from an injury", -0.5);
	}
	// Teams like them young: a 22-year-old's stock only falls. (His age at
	// that draft, as BBGM ages a prospect by his draft: before 2026-12-08 it
	// was his age now, a year short on next season's board all offseason and
	// on a recruit's projected seasons, so nobody was ever "old" there.)
	const atDraft =
		draftSeason ?? (p.school ? p.school.year0 + year - 1 : g.get("season"));
	const age = p.born ? atDraft - p.born.year : undefined;
	if (age !== undefined && age >= 22 && yearAmount < 0.3) {
		add("Old for a prospect", 0.3);
	}
	// A second-round deal isn't guaranteed and a two-way pays less than a
	// good NIL deal.
	if (
		!firstRound &&
		!traits.has("$") &&
		(p.school?.nil ?? 0) >= g.get("minContract")
	) {
		add("Makes more in NIL than a second-round deal", -0.35);
	}
	if (familyNeedsMoney(p.pid) && pick30 <= 60) {
		add("His family could use the money", 0.4);
	}

	const rate = g.get("collegeDepartureRate");
	let x = interpolate(LEAVE_CURVE, pick30, logit) + yearAmount;
	for (const row of why) {
		if (row.text !== "One season of eligibility left") {
			x += row.amount;
		}
	}
	x += rate > 0 ? Math.log(rate) : -Infinity;
	return {
		pick,
		chance: sigmoid(x),
		logit: x,
		why,
	};
};

// What NIL above his ask takes off: for a projected second-rounder, twice
// his ask halves the odds he stays in the draft; a first-rounder's rookie
// deal outweighs it more the higher he goes, so it keeps a late first in
// school sometimes and a lottery pick almost never.
const NIL_WEIGHT: [number, number][] = [
	[1, 0.2],
	[14, 0.35],
	[25, 0.75],
	[35, 1],
	[60, 1.15],
];
const nilPull = (ratio: number, pick: number) =>
	Math.log2(helpers.bound(ratio, 0.5, 3)) *
	interpolate(NIL_WEIGHT, pickOn30(pick));

// His chance of staying in the draft if his school offers this NIL.
export const chanceAtOffer = (
	odds: { logit: number; pick: number },
	ask: number,
	offer = ask,
) => sigmoid(odds.logit - nilPull(offer / Math.max(1, ask), odds.pick));

// --- The board -----------------------------------------------------------------

type BoardRow<T> = {
	p: T;
	// His value now (else p.value), as the draft takes players.
	value?: number;
	// His minutes a game this season.
	mpg?: number;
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
	// (Ties by pid, as Draft Scouting lists them.)
	const sorted = [...rows].sort(
		(a, b) => valueOf(b) - valueOf(a) || a.p.pid - b.p.pid,
	);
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
		const odds = draftOdds(row.p, 1 + above, row.year, rankOf, row.mpg);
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
	rows: { p: T; year: number; year0: number }[],
) => {
	const sorted = [...rows].sort((a, b) => b.p.value - a.p.value);
	return sorted
		.filter(
			({ p, year, year0 }, i) =>
				Math.random() <
				draftOdds(
					p,
					1 + 4 * i,
					year,
					() => undefined,
					undefined,
					year0 + year - 1,
				).chance,
		)
		.map(({ p }) => p);
};

// --- This league's board ------------------------------------------------------

// The draft whose board it is: this season's until Stay or Leave is over
// (the pros' draft starts, the transfer portal opens), then next season's.
export const boardSeason = () =>
	g.get("phase") >= PHASE.DRAFT ||
	(g.get("phase") === PHASE.DRAFT_LOTTERY &&
		g.get("collegePortalRound") !== undefined)
		? g.get("season") + 1
		: g.get("season");

// Declarations are in for this season's draft (Stay or Leave is open).
const declaredStage = (draftSeason: number) =>
	g.get("collegeStayOpen") === draftSeason;

// The board's rows for a draft: underclassmen at school then (returning
// next season if it's next season's), those out of eligibility, and the
// class already in (overseas prospects, and college players who entered).
// `view`: the players as the scouts rate them (Draft Scouting's order,
// mock drafts) or as they are (teams at the combine, and the draft).
export const boardRows = async (
	draftSeason: number,
	view: "scouts" | "teams" = "scouts",
) => {
	const rows: BoardRow<Player>[] = [];
	const valueNow = await boardValueOf(view);
	const season = g.get("season");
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
		const line = year < COLLEGE_SEASONS ? collegeLineOf(p, season) : undefined;
		rows.push({
			p,
			value: valueNow(p),
			year: year < COLLEGE_SEASONS ? year : undefined,
			mpg: line && line.gp > 0 ? line.min / line.gp : undefined,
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
	// A draft whose class is real players (the league keeps real classes):
	// made-up players stay in school, and made-up seniors finish their
	// careers (collegeSeasonEnd), so neither is on its board (Alex,
	// 2026-12-07).
	if (
		!collegeFeedsDraft(
			draftSeason,
			rows.map(({ p }) => p),
		)
	) {
		return rows.filter(
			({ p }) => !isCollegeTid(p.tid) || keepsRealDraftYear(p),
		);
	}
	return rows;
};

// Each player's value as of now on the league's scale (a stored one can be
// from before his last ratings change), as the scouts rate him or as he is.
// Draft Scouting orders a class by the scouts' one.
export const boardValueOf = async (view: "scouts" | "teams" = "scouts") => {
	await updateOvrMeanStd();
	const scale = {
		ovrMean: local.playerOvrMean,
		ovrStd: local.playerOvrStd,
		fuzz: view === "scouts",
	};
	return (p: Player) => value(p, { ...scale });
};

// Going pro this season and not talked out of it (his stay's draft).
export const stillDeclared = (p: Player, season: number) =>
	p.stay?.season === season && !!p.stay.draft && p.stay.answer !== "yes";

// Those sure to be in this draft, 100% at their place on the board -
// everyone above them who's going, or his chance of it: a player out of
// eligibility after this season, one already in (an overseas prospect, a
// college player who entered), and a real player at school whose real class
// is this draft's (the league keeps real classes: Alex, 2026-12-07).
const certainOdds = <T extends DraftOdds>(
	rows: BoardRow<Player>[],
	odds: Map<number, T>,
	made: (pick: number, final: boolean) => T,
) => {
	const valueOf = (row: BoardRow<Player>) => row.value ?? row.p.value;
	// (Ties by pid, as Draft Scouting lists them.)
	const sorted = [...rows].sort(
		(a, b) => valueOf(b) - valueOf(a) || a.p.pid - b.p.pid,
	);
	let above = 0;
	for (const { p, year } of sorted) {
		if (year === undefined) {
			odds.set(
				p.pid,
				made(1 + above, !(isCollegeTid(p.tid) && keepsRealDraftYear(p))),
			);
			above += 1;
		} else {
			above += odds.get(p.pid)?.chance ?? 0;
		}
	}
	return odds;
};
const certain = (pick: number, final: boolean) => ({
	pick,
	chance: 1,
	logit: 10,
	why: [],
	...(final ? { final } : {}),
});

// Everyone's odds for the coming draft, on the scouts' board, as the pages
// show them: before declarations, an underclassman's chance to go; once
// they're in, a declared player's chance to stay in (the board of those
// still in) and nothing for those going back. Those sure to be in it
// (certainOdds): 100%.
export const draftBoardNow = async () => {
	const draftSeason = boardSeason();
	const rows = await boardRows(draftSeason);
	const ranks = schoolRanksNow();
	const rankOf = (sid: number) => ranks.get(sid);
	if (declaredStage(draftSeason)) {
		// (Worked out when they declared: stay.ts.)
		const odds = new Map<number, DraftOdds>();
		for (const { p, year } of rows) {
			const stay = p.stay;
			// (Not one his coach has talked into coming back.)
			if (year !== undefined && stillDeclared(p, draftSeason)) {
				const draft = stay!.draft!;
				odds.set(p.pid, {
					pick: draft.pick,
					// At his school's offer, if any.
					chance: chanceAtOffer(draft, stay!.ask, stay!.offer),
					logit: draft.logit,
					why: draft.why,
				});
			}
		}
		certainOdds(rows, odds, certain);
		return { draftSeason, declared: true, odds, rows };
	}
	const odds: Map<number, DraftOdds> = rankBoard(rows, rankOf);
	certainOdds(rows, odds, certain);
	return { draftSeason, declared: false, odds, rows };
};

// His draft move as the pros' draft news ("draft"), in his school's: he
// declared (going pro, or testing the waters), heard where he stands at the
// combine (his projected pick), withdrew at the deadline, or left for the
// draft (no move). The best players are big news.
export const logDraftMove = async (
	p: Player,
	sid: number,
	draft?: DraftMove,
	pick?: number,
) => {
	const tid = schoolTid(sid);
	await logEvent({
		type: "draft",
		text: draftMoveText({
			pos: p.ratings.at(-1)?.pos ?? "",
			player: playerLink(p),
			school: schoolLink(tid, g.get("season")),
			draft,
			pick: pick !== undefined ? Math.round(pick) : undefined,
		}),
		showNotification: userSchoolTids().has(tid),
		pids: [p.pid],
		tids: [tid],
		score: p.value >= 60 ? 20 : p.value >= 50 ? 10 : 0,
	});
};
