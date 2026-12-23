import { COLLEGE_SEASONS, isCollegeTid } from "../../../common/college.ts";
import { getCollegeLine, schoolSeasonNow } from "./read.ts";
import type { CollegeStay, School } from "../../../common/collegeTypes.ts";
import type {
	MoodComponents,
	MoodTrait,
	Player,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { PHASE } from "../../../common/constants.ts";
import { g, helpers } from "../../util/index.ts";
import { league } from "../index.ts";
import { returningNilAsk } from "./nilMoney.ts";
import {
	boardRows,
	chanceAtOffer,
	type DraftOdds,
	rankBoard,
	sigmoid,
	stillDeclared,
	stockText,
} from "./declare.ts";
import { logDraftMove } from "./declare.ts";
import { logPortalMove, logReSigned } from "./events.ts";
import { schoolRanksNow } from "./ranks.ts";
import { nilBudgetOf } from "./athleticDirector.ts";
import { nextSeasonNil } from "./nilNext.ts";
import { collegeLevelPlayers } from "./players.ts";
import { keepsRealDraftYear, realDraftYear } from "./realDraft.ts";
import { coachesSchool } from "./coached.ts";
import { comingDraftClass, type ComingDraftClass } from "./draftClass.ts";

// STAY OR LEAVE (Alex, 2026-12-04: BBGM's re-sign screen for college)
//
// From the end of the pros' Finals to their draft (Alex, 2026-12-08: the
// college offseason alongside the pros'), every returning player has a
// one-year NIL deal he asks for next season and a chance he'd come back at
// it: lower for players who barely played, stars at small programs who want
// a bigger stage, and losing seasons. Those going pro (declare.ts) decide
// then too, one decision like the rest (Alex, 2026-12-08: no testing the
// waters, no combine): a coach's NIL pitch gets his answer on the spot, as a
// re-sign does.
// A coach pays him (his ask or more, from the athletic director's NIL
// budget, a hard limit: Alex 12-05), lets him go, or he refuses. Anyone a
// coach never pays walks into the transfer portal (Alex 12-05), as BBGM's
// unsigned players go to free agency. Computer schools pay every ask, and
// the players they lose are the ones who'd rather leave.

// Players at a school next season who aren't decided yet: everyone but
// seniors out of eligibility, and real players going to their real draft
// (draftClass.ts keepsRealDraftYear).
export const isReturning = (p: Player, season: number) =>
	isCollegeTid(p.tid) &&
	!!p.school &&
	p.school.exit === undefined &&
	!p.recruit &&
	p.school.year0 <= season &&
	season - p.school.year0 + 1 < COLLEGE_SEASONS &&
	!(keepsRealDraftYear(p) && realDraftYear(p) <= season);

// In school now, in his last season of eligibility.
const outOfEligibility = (p: Player, season: number) =>
	isCollegeTid(p.tid) &&
	!!p.school &&
	p.school.exit === undefined &&
	!p.recruit &&
	p.school.year0 <= season &&
	season - p.school.year0 + 1 >= COLLEGE_SEASONS;

export const collegeStayOpen = () => g.get("collegeStayOpen") !== undefined;

// A school someone coaches and isn't leaving to the computer.
export const isCoachedSchool = (s: School | undefined) => coachesSchool(s);

// The athletic director's yearly NIL budget (thousands).
export { nilBudgetOf };

// How likely he is to come back if he's paid this (his ask by default). One
// going pro comes back if he'd stay in school at this NIL (declare.ts).
export const willingAt = (stay: CollegeStay, offer = stay.ask) => {
	if (stay.draft) {
		return 1 - chanceAtOffer(stay.draft, stay.ask, offer);
	}
	const ratio = offer / Math.max(1, stay.ask);
	const nil = ratio < 1 ? -0.6 * (1 - ratio) : 0.25 * Math.min(1, ratio - 1);
	return helpers.bound(1 - stay.risk + nil, 0.02, 0.98);
};

// --- Why he'd leave -----------------------------------------------------------

type Context = {
	season: number;
	// value rank among college players, 0 best.
	pctByPid: Map<number, number>;
	// The prestige of the school a player of a value rank belongs at.
	levelAt: (pct: number) => number;
	schools: Map<number, School>;
	winPct: Map<number, number>;
	// Schools whose coach took another job this offseason (coachMove.ts).
	coachLeft: Set<number>;
};

// (`sids`: only those schools' records, for one school's roster.)
const loadContext = async (
	players: Player[],
	sids?: Set<number>,
): Promise<Context> => {
	const season = g.get("season");
	const ranked = [...players].sort((a, b) => b.value - a.value);
	const pctByPid = new Map(ranked.map((p, i) => [p.pid, i / ranked.length]));
	const schoolsList = await idb.cache.schools.getAll();
	const prestiges = schoolsList.map((s) => s.prestige).sort((a, b) => b - a);
	const winPct = new Map<number, number>();
	for (const s of schoolsList) {
		if (sids && !sids.has(s.sid)) {
			continue;
		}
		const row = await schoolSeasonNow(s.sid, season);
		const gp = row ? row.won + row.lost : 0;
		winPct.set(s.sid, gp > 0 ? row!.won / gp : 0.5);
	}
	return {
		season,
		pctByPid,
		levelAt: (pct) =>
			prestiges[
				Math.min(prestiges.length - 1, Math.floor(pct * prestiges.length))
			] ?? 50,
		schools: new Map(schoolsList.map((s) => [s.sid, s])),
		winPct,
		coachLeft: new Set(
			schoolsList.flatMap((s) =>
				s.coachFrom?.season === season ? [s.coachFrom.sid] : [],
			),
		),
	};
};

export const seasonLineOf = async (pid: number, season: number) => {
	const row = await getCollegeLine(pid, season);
	if (!row) {
		return { gp: 0, gs: 0, mpg: 0, ppg: 0 };
	}
	const s = row;
	return {
		gp: s.gp,
		gs: s.gs,
		mpg: s.gp > 0 ? s.min / s.gp : 0,
		ppg: s.gp > 0 ? s.pts / s.gp : 0,
	};
};

const riskFor = async (p: Player, ctx: Context) => {
	const { season } = ctx;
	const sid = p.school!.sid;
	const school = ctx.schools.get(sid);
	const prestige = school?.prestige ?? 50;
	const reasons: string[] = [];
	// Each reason and how much it adds to his chance of leaving, for the
	// page's mood (BBGM's mood components).
	const why: { text: string; risk: number }[] = [];
	let risk = 0.14;

	const line = await seasonLineOf(p.pid, season);

	let minutes = 0;
	if (line.mpg < 8) {
		minutes = 0.35;
	} else if (line.mpg < 15) {
		minutes = 0.2;
	} else if (line.mpg < 22) {
		minutes = 0.06;
	}
	if (minutes >= 0.06) {
		reasons.push("Wants minutes");
	}
	if (minutes > 0) {
		why.push({ text: "Wants more playing time", risk: minutes });
	}
	risk += minutes;

	// Good enough for a bigger program than his.
	const pct = ctx.pctByPid.get(p.pid) ?? 1;
	const gap = ctx.levelAt(pct) - prestige;
	if (gap > 12) {
		const bigger = Math.min(0.5, (gap - 12) / 70);
		risk += bigger;
		if (gap > 20) {
			reasons.push("Bigger stage");
		}
		why.push({ text: "Wants a bigger stage", risk: bigger });
	}

	if ((ctx.winPct.get(sid) ?? 0.5) < 0.4) {
		risk += 0.08;
		reasons.push("Losing");
		why.push({ text: "Unhappy with the team's performance", risk: 0.08 });
	}
	if (ctx.coachLeft.has(sid)) {
		risk += 0.2;
		reasons.push("Coach left");
		why.push({ text: "His coach left", risk: 0.2 });
	}
	// College Difficulty (Alex 12-07): a coached school's players are
	// likelier to leave when it's harder, less when easier.
	if (isCoachedSchool(school)) {
		const d = g.get("collegeDifficulty") ?? 0;
		const extra = risk * (d >= 0 ? d : 1 / (1 - d) - 1);
		if (extra !== 0) {
			risk += extra;
			why.push({ text: "Difficulty", risk: extra });
		}
	}

	return {
		risk: helpers.bound(risk * g.get("collegePortalRate"), 0, 0.95),
		reasons,
		why,
	};
};

// What his school pays a player as good as he is (common/collegeNil.ts):
// his value among college players times its money.
const askFor = (p: Player, ctx: Context) =>
	returningNilAsk(
		ctx.pctByPid.get(p.pid) ?? 1,
		ctx.schools.get(p.school!.sid)?.prestige ?? 50,
	);

// A player going pro's stay: his chance of going at his ask is his risk, his
// roll the one he decided on (turned round, so he comes back when it's under
// willingAt).
const declaredStay = (
	season: number,
	ask: number,
	odds: DraftOdds,
	roll: number,
	plan: "in",
): CollegeStay => ({
	season,
	ask,
	risk: chanceAtOffer(odds, ask),
	reasons: ["Going pro"],
	roll: 1 - roll,
	declared: true,
	draft: { pick: odds.pick, logit: odds.logit, why: odds.why, roll, plan },
});

// His mood about coming back, as the page shows it: each reason with what it
// adds to his chance of leaving. A declared player's: the pull of his draft
// stock (his chance of staying in on it alone), then what nudges it. `pick`:
// his projected pick as the pages show it (draftClass.ts comingDraftClass),
// else the one he declared on.
export const stayWhy = (stay: CollegeStay, pick?: number) => {
	const draft = stay.draft;
	if (!draft) {
		return stay.why ?? stay.reasons.map((text) => ({ text, risk: 0.2 }));
	}
	const nudges = draft.why.reduce((sum, row) => sum + row.amount, 0);
	return [
		{
			text: draftPullText(pick ?? draft.pick),
			risk: sigmoid(draft.logit - nudges),
		},
		...draft.why.map(({ text, amount }) => ({ text, risk: amount / 4 })),
	];
};

// The pull of his draft stock, as a mood row.
const draftPullText = (pickRaw: number) => {
	const pick = Math.round(pickRaw);
	const stock = stockText(pickRaw);
	return stock === "undrafted"
		? "Projected to go undrafted"
		: `Projected ${stock} (pick ${pick})`;
};

// --- His mood, as BBGM shows a pro's ----------------------------------------------

// The engine's reasons that are BBGM's own mood components (same words);
// the rest are its custom rows. (Difficulty, as in BBGM, counts but isn't
// listed.)
const MOOD_COMPONENT_OF: Record<string, keyof MoodComponents | undefined> = {
	"Wants more playing time": "playingTime",
	"Unhappy with the team's performance": "teamPerformance",
	Difficulty: "difficulty",
};

// BBGM's mood (player/moodInfo.ts's shape) for a college player coming back
// to his school: each reason he'd leave (red) or stay (green) as a component
// worth about a tenth of his chance of leaving, and his odds of coming back
// as the engine decides them.
export const collegeMood = (
	p: Player,
	why: { text: string; risk: number }[],
	probWilling: number,
	contractAmount: number,
	willing = probWilling > 0,
) => {
	const components: MoodComponents = {
		marketSize: 0,
		facilities: 0,
		teamPerformance: 0,
		hype: 0,
		loyalty: 0,
		trades: 0,
		playingTime: 0,
		rookieContract: 0,
		difficulty: 0,
		relatives: 0,
		custom: [],
	};
	for (const { text, risk } of why) {
		const key = MOOD_COMPONENT_OF[text];
		if (key === "difficulty") {
			components.difficulty -= risk * 10;
			continue;
		}
		const amount =
			risk >= 0
				? -Math.max(1, Math.round(risk * 10))
				: Math.max(1, Math.round(-risk * 10));
		if (key && key !== "custom") {
			components[key] += amount;
		} else {
			components.custom!.push({ text, amount });
		}
	}
	return {
		components,
		contractAmount,
		probWilling,
		traits: (g.get("playerMoodTraits") ? p.moodTraits : []) as MoodTrait[],
		willing,
	};
};

export type CollegeMood = ReturnType<typeof collegeMood>;

// His odds of coming back once Stay or Leave has his stay: settled if he's
// answered or been let go, else at his ask (or the offer a declared player
// is mulling).
export const stayBack = (stay: CollegeStay) =>
	stay.answer === "yes"
		? 1
		: stay.walk || stay.answer === "no"
			? 0
			: willingAt(
					stay,
					stay.draft && stay.offer !== undefined ? stay.offer : stay.ask,
				);

// Who goes pro, among the returning players: each if a roll is under his
// chance to (declare.ts), on the scouts' board the pages show, his chance
// then worked out on the board of those going (what a coach's pitch has to
// beat).
const declareRound = async (season: number) => {
	const rows = (await boardRows(season)).filter(
		(row) => row.year === undefined || isReturning(row.p, season),
	);
	const ranks = schoolRanksNow();
	const rankOf = (sid: number) => ranks.get(sid);
	// Going pro if his roll is under his chance of ending up in the draft.
	const rolls = new Map<number, { roll: number; plan: "in" }>();
	for (const [pid, odds] of rankBoard(rows, rankOf)) {
		const roll = Math.random();
		if (roll < odds.chance) {
			rolls.set(pid, { roll, plan: "in" });
		}
	}
	const final = rankBoard(rows, rankOf, new Set(rolls.keys()));
	return new Map(
		[...rolls].map(([pid, { roll, plan }]) => [
			pid,
			{ roll, plan, odds: final.get(pid)! },
		]),
	);
};

type Declared = Awaited<ReturnType<typeof declareRound>>;

const makeStay = async (
	p: Player,
	ctx: Context,
	declared: Declared,
): Promise<CollegeStay> => {
	const ask = askFor(p, ctx);
	const draft = declared.get(p.pid);
	if (draft) {
		return declaredStay(ctx.season, ask, draft.odds, draft.roll, draft.plan);
	}
	const { risk, reasons, why } = await riskFor(p, ctx);
	return {
		season: ctx.season,
		ask,
		risk,
		reasons,
		why,
		roll: Math.random(),
	};
};

const returningPlayers = async (season: number) =>
	(await collegeLevelPlayers()).filter((p) => isReturning(p, season));

const allCollegePlayers = async (season: number) =>
	(await collegeLevelPlayers()).filter(
		(p) =>
			p.school &&
			p.school.exit === undefined &&
			!p.recruit &&
			p.school.year0 <= season,
	);

// --- The screen opens -----------------------------------------------------------

// Both seasons are over (the pros' draft lottery): who's going pro is
// known, and every coached school's returning players have their asks.
// Computer schools' players are worked out when the portal opens.
export const openStayOrLeave = async () => {
	const season = g.get("season");
	if (g.get("collegeStayOpen") === season) {
		return;
	}
	const returning = await returningPlayers(season);
	if (returning.length === 0) {
		return;
	}
	const ctx = await loadContext(await allCollegePlayers(season));
	const declared = await declareRound(season);
	for (const p of returning) {
		const coached = isCoachedSchool(ctx.schools.get(p.school!.sid));
		if (declared.has(p.pid) || coached) {
			p.stay = await makeStay(p, ctx, declared);
			await idb.cache.players.put(p);
		}
		const draft = declared.get(p.pid);
		if (draft) {
			await logDraftMove(p, p.school!.sid, "declared");
		}
	}
	await league.setGameAttributes({ collegeStayOpen: season });
};

// Someone starts coaching a school while the screen is open: its players'
// asks.
export const openStayFor = async (sid: number) => {
	const season = g.get("season");
	if (g.get("collegeStayOpen") !== season) {
		return;
	}
	const ctx = await loadContext(await allCollegePlayers(season));
	for (const p of await returningPlayers(season)) {
		if (p.school!.sid === sid && !p.stay) {
			p.stay = await makeStay(p, ctx, new Map());
			await idb.cache.players.put(p);
		}
	}
};

// A school's coach leaves while the screen is open: the computer decides for
// the players he hadn't settled, who weigh his leaving (riskFor) when the
// portal opens. Those who'd agreed to come back, or are going pro, do.
export const closeStayFor = async (sid: number) => {
	const season = g.get("season");
	for (const p of await returningPlayers(season)) {
		if (p.school!.sid === sid && p.stay && !p.stay.answer && !p.stay.draft) {
			delete p.stay;
			await idb.cache.players.put(p);
		}
	}
};

// --- NIL committed for next season -------------------------------------------

// A school's NIL for next season so far: returners it has paid (or, once the
// screen has closed, everyone on its roster next season), signed recruits,
// and the offers it has out to recruits and transfers.
export const nilCommitted = async (sid: number) => {
	const season = g.get("season");
	let total = 0;
	for (const p of await collegeLevelPlayers()) {
		if (p.recruit) {
			const c = p.recruit.coached?.[sid];
			if (c?.offer !== undefined) {
				total += c.offer;
			}
			continue;
		}
		if (p.school?.sid !== sid || p.school.exit !== undefined) {
			continue;
		}
		// (An offer out to a declared player is set aside till he answers.)
		total +=
			nextSeasonNil(p, season) ??
			(p.stay && stillDeclared(p, season) && p.stay.answer === undefined
				? (p.stay.offer ?? 0)
				: 0);
	}
	return total;
};

// What each of a school's players would cost next season if he's back, for
// Team Finances' projected column (as a pro's next contract is there): his
// Stay or Leave ask once that's open, otherwise what his ask would be now.
// None for a player who can't be back, has been let go or said no, or whose
// NIL for next season is settled.
export const projectedNilAsks = async (sid: number) => {
	const season = g.get("season");
	const out = new Map<number, number>();
	const players = (await collegeLevelPlayers()).filter(
		(p) =>
			p.school?.sid === sid &&
			isReturning(p, season) &&
			nextSeasonNil(p, season) === undefined,
	);
	let ctx: Context | undefined;
	for (const p of players) {
		const stay = p.stay?.season === season ? p.stay : undefined;
		if (stay) {
			if (!stay.walk && stay.answer !== "no") {
				out.set(p.pid, stay.offer ?? stay.ask);
			}
			continue;
		}
		ctx ??= await loadContext(await allCollegePlayers(season), new Set([sid]));
		out.set(p.pid, askFor(p, ctx));
	}
	return out;
};

// --- The coach's moves ---------------------------------------------------------

export type CollegeStayAction =
	| { type: "pay"; pid: number; nil: number }
	| { type: "walk"; pid: number }
	| { type: "payAll" };

// He answers now, going pro or not (as a re-sign: Alex, 2026-12-08). A yes
// is his re-signing, logged now as a pro's is when it's agreed.
const pay = async (p: Player, nil: number) => {
	const stay = p.stay!;
	stay.offer = nil;
	delete stay.walk;
	stay.answer = stay.roll < willingAt(stay, nil) ? "yes" : "no";
	if (stay.answer === "yes") {
		// (Going pro, talked back: he withdraws from the draft.)
		if (stay.draft) {
			await logDraftMove(p, p.school!.sid, "withdrew");
		}
		await logReSigned(p, p.school!.sid, nil, stay.season + 1);
		stay.reSigned = true;
	}
	return stay.answer;
};

export const collegeStayAction = async (
	action: CollegeStayAction,
): Promise<{ error?: string; agreed?: number; refused?: number }> => {
	const sid = g.get("userSid");
	const s = sid === undefined ? undefined : await idb.cache.schools.get(sid);
	if (sid === undefined || !s) {
		return { error: "Pick the school you coach first." };
	}
	const season = g.get("season");
	if (g.get("collegeStayOpen") !== season) {
		return { error: "The transfer portal is already open." };
	}
	const room = nilBudgetOf(s) - (await nilCommitted(sid));

	if (action.type === "payAll") {
		// (Not those declared for the draft: an offer to one is a pitch.)
		const players = (await returningPlayers(season))
			.filter(
				(p) =>
					p.school!.sid === sid &&
					p.stay &&
					!p.stay.answer &&
					!p.stay.draft &&
					!p.stay.walk,
			)
			.sort((a, b) => b.value - a.value);
		let left = room;
		let agreed = 0;
		let refused = 0;
		for (const p of players) {
			const nil = p.stay!.ask;
			if (nil > left) {
				continue;
			}
			if ((await pay(p, nil)) === "yes") {
				agreed += 1;
				left -= nil;
			} else {
				refused += 1;
			}
			await idb.cache.players.put(p);
		}
		return { agreed, refused };
	}

	const p = await idb.cache.players.get(action.pid);
	if (!p || !p.stay || p.school?.sid !== sid || !isReturning(p, season)) {
		return { error: "He isn't one of your returning players." };
	}
	if (p.stay.answer === "yes") {
		return { error: "He's already agreed to come back." };
	}
	if (action.type === "walk") {
		p.stay.walk = true;
		delete p.stay.offer;
		delete p.stay.answer;
	} else {
		const nil = Math.max(0, Math.round(action.nil));
		// (An offer he hasn't answered, saved before he answered on the
		// spot, is his room back.)
		const pending =
			p.stay.draft && p.stay.answer === undefined ? (p.stay.offer ?? 0) : 0;
		if (nil > room + pending) {
			return { error: "That's more NIL than you have left." };
		}
		if (p.stay.answer === "no" && nil <= (p.stay.offer ?? 0)) {
			return { error: "He already turned that down." };
		}
		await pay(p, nil);
	}
	await idb.cache.players.put(p);
	return {};
};

// --- The portal opens ------------------------------------------------------------

// Who comes back, who leaves for the draft and who enters the portal, when
// the college season ends (collegeSeasonEnd). Players without a decision
// (computer schools) are worked out now: paid their ask, they leave with
// their chance of leaving. Those who stay get their deal for next season.
export const resolveStayOrLeave = async () => {
	const season = g.get("season");
	const returning = await returningPlayers(season);
	const ctx = await loadContext(await allCollegePlayers(season));
	// A screen that never opened this season (the college level arrived
	// after the national title game): the declarers now.
	const screenOpened = g.get("collegeStayOpen") === season;
	const declaredNow: Declared = screenOpened
		? new Map()
		: await declareRound(season);

	const declared: Player[] = [];
	const portal: Player[] = [];
	// Why each going into the portal left (kept on his recruitment,
	// p.recruitments): his own reasons, or what his coach did.
	const why = new Map<number, string[]>();
	// Each going pro's ask, his deal if the draft class has no room for him
	// (collegeLevel season.ts: he withdraws).
	const asks = new Map<number, number>();
	for (const p of returning) {
		const school = ctx.schools.get(p.school!.sid);
		const coached = isCoachedSchool(school);
		let stay = p.stay?.season === season ? p.stay : undefined;
		if (!stay) {
			stay = await makeStay(p, ctx, declaredNow);
		}
		let back: boolean;
		let nil = stay.ask;
		// Going pro: he goes, unless his coach talked him into coming back.
		// (Saved under the old order, testing the waters or mulling an offer:
		// he stays in if his roll is under his chance at what he was offered.)
		let inDraft = false;
		const wasDeclared = !!stay.draft;
		// (He said yes to his coach: he's back, even if nobody coaches his
		// school any more.)
		const agreed = stay.answer === "yes";
		if (stay.draft && !agreed) {
			const pending =
				coached && stay.offer !== undefined && stay.answer === undefined;
			if (stay.draft.plan === "testing" || pending) {
				// (A computer school pays his ask.)
				const offer = coached ? stay.offer : undefined;
				inDraft = stay.draft.roll < chanceAtOffer(stay.draft, stay.ask, offer);
			} else {
				inDraft = true;
			}
		}
		// (A career already written, College History's: back every season.)
		if (agreed || p.school!.written) {
			back = true;
			nil = stay.offer ?? stay.ask;
		} else if (coached) {
			// A declared player who withdraws takes his school's offer; with
			// none he walks into the portal.
			back = wasDeclared && !inDraft && stay.offer !== undefined;
			nil = stay.offer ?? stay.ask;
		} else if (inDraft) {
			back = false;
		} else {
			if (stay.draft) {
				// Withdrew: back like any returning player, who might still
				// rather leave.
				stay = await makeStay(p, ctx, new Map());
			}
			back = stay.roll < willingAt(stay);
		}
		// (Logged when he agreed, his withdrawing too.)
		const reSigned = p.stay?.season === season && !!p.stay.reSigned;
		delete p.stay;
		if (wasDeclared && !inDraft && !reSigned) {
			await logDraftMove(p, p.school!.sid, "withdrew");
		}
		if (back) {
			p.school!.nil = nil;
			if (!reSigned) {
				await logReSigned(p, p.school!.sid, nil, season + 1);
			}
		} else if (inDraft) {
			declared.push(p);
			asks.set(p.pid, stay.ask);
		} else {
			portal.push(p);
			why.set(
				p.pid,
				coached && stay.answer !== "no"
					? [stay.walk ? "Let go" : "No NIL offer"]
					: stay.reasons,
			);
			await logPortalMove(p, p.school!.sid, "entered");
		}
		await idb.cache.players.put(p);
	}
	await league.setGameAttributes({ collegeStayOpen: undefined });
	return { declared, portal, asks, why };
};

// --- On the school roster ---------------------------------------------------------

// Each player's odds as the school roster shows them all season (Alex,
// 2026-12-08, in place of a Stay or Leave page before its time): his chance
// to go pro (declare.ts, the board Draft Scouting shows), and his chance to
// be back next season - not gone to the draft, not in the portal - at his
// NIL ask, or once Stay or Leave is open, at what his school has done. None
// once the portal is open (it's next season's roster then). A player who
// can't be back (out of eligibility, his real class's draft) has no return.
// With it his mood (BBGM's, Alex 2026-12-08: as a pro's shows his odds of
// re-signing): why he'd leave or stay, those odds its percent.
export const rosterStayOdds = async (
	players: Player[],
	// (The coming draft, when the caller has it already.)
	boardIn?: ComingDraftClass,
) => {
	const out = new Map<
		number,
		{ draft?: number; back?: number; mood?: CollegeMood }
	>();
	const season = g.get("season");
	if (
		g.get("phase") > PHASE.DRAFT_LOTTERY ||
		g.get("collegePortalRound") !== undefined ||
		players.length === 0
	) {
		return out;
	}
	const board = boardIn ?? (await comingDraftClass());
	const open = g.get("collegeStayOpen") === season;
	const sids = new Set(players.map((p) => p.school?.sid ?? -1));
	let ctx: Context | undefined;
	for (const p of players) {
		const odds =
			board.draftSeason === season ? board.odds.get(p.pid) : undefined;
		const draft = odds?.chance;
		if (!isReturning(p, season)) {
			// A 5th-year can't come back: 0% (Alex 2026-12-08), as BBGM shows
			// a pro who won't re-sign.
			out.set(
				p.pid,
				outOfEligibility(p, season)
					? {
							draft,
							back: 0,
							mood: collegeMood(
								p,
								[{ text: "5th year, out of eligibility", risk: 1 }],
								0,
								0,
							),
						}
					: { draft },
			);
			continue;
		}
		const stay = p.stay?.season === season ? p.stay : undefined;
		let back: number;
		let why: { text: string; risk: number }[];
		let ask: number;
		if (stay) {
			back = stayBack(stay);
			why = stayWhy(stay, board.shown.get(p.pid)?.pick);
			ask = stay.offer ?? stay.ask;
		} else {
			ctx ??= await loadContext(await allCollegePlayers(season), sids);
			const leave = await riskFor(p, ctx);
			// (willingAt at his ask.)
			const atAsk = helpers.bound(1 - leave.risk, 0.02, 0.98);
			// (Before Stay or Leave he might go pro too; once it's open and he
			// isn't, that's settled.)
			back = open ? atAsk : (1 - (draft ?? 0)) * atAsk;
			why = leave.why;
			if (!open && odds && odds.chance >= 0.05) {
				why = [
					{
						text: draftPullText(board.shown.get(p.pid)?.pick ?? odds.pick),
						risk: odds.chance,
					},
					...why,
				];
			}
			ask = askFor(p, ctx);
		}
		out.set(p.pid, {
			draft: open ? (draft ?? 0) : draft,
			back,
			mood: collegeMood(p, why, back, ask),
		});
	}
	return out;
};
