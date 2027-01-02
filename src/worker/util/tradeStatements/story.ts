import { PHASE } from "../../../common/constants.ts";
import { helpers } from "../../../common/helpers.ts";
import type {
	DraftPickSeason,
	GameAttributesLeague,
	Phase,
	TradeReasons,
	TradeReasonsPlayer,
} from "../../../common/types.ts";

// THE STORY OF ONE SIDE OF A TRADE: what the team went by (event.reasons,
// smartCpu/tradeReasons.ts) read into the things its general manager could
// say - who came and who went, where the team stands, what it paid - each in
// words, and only where it is so. A sentence (lines.ts) names what it needs in
// braces, and can be said only when the story has all of it: nothing is made
// up, and a trade saved before a fact was kept just has less to say.

export type Assets = {
	players: {
		pid: number;
		name: string;
		contract: { amount: number; exp: number };
	}[];
	picks: {
		dpid: number;
		season: DraftPickSeason;
		round: number;
		originalTid: number;
	}[];
};

export type Side = {
	reasons: TradeReasons;
	got: Assets;
	gave: Assets;
	season: number;
	phase: Phase;
	gender: GameAttributesLeague["gender"];
	// The other team, as it is spoken of: "the Cavaliers". With more than one,
	// the one the best player it gave up went to.
	them?: string;
	// The team its first-round picks came from, if from one.
	haulBy?: string;
	// The biggest name it moved, and the biggest it added, in the trades it
	// made in the year before this one.
	moved?: Earlier;
	added?: Earlier;
	// A team it was known to be talking with about this trade's best player
	// before (smartCpu/rumors.ts).
	talked?: string;
};
export type Earlier = { name: string; season: number; phase: Phase };

// Title chances that make a season one to win in, and one with a shot; and how
// little a season's can move for a deal not to have changed it.
const CONTENDER = 0.05;
const SHOT = 0.02;
const HARDLY = 0.01;
// A chance of re-signing a team can't count on, and one it can.
const UNSURE = 0.6;
const SURE = 0.75;
// Places on a team: who starts, who plays, and who dresses.
const STARTS = 5;
const PLAYS = 9;
const ROSTERED = 13;
// The league's best players, and those good enough to play anywhere.
const STAR = 30;
const GOOD = 150;
// Teams after a player that make it a crowd.
const CROWD = 8;
// Games before a record says anything.
const TELLING = 20;
// Seasons ahead a team can say it is building toward one.
const FORESEEN = 5;

export type Row = TradeReasonsPlayer & Assets["players"][number];

const listOf = (parts: string[]) =>
	parts.length <= 2
		? parts.join(" and ")
		: `${parts.slice(0, -1).join(", ")}, and ${parts.at(-1)}`;

const NUMBERS = [
	"no",
	"one",
	"two",
	"three",
	"four",
	"five",
	"six",
	"seven",
	"eight",
	"nine",
	"ten",
];
const count = (n: number) => NUMBERS[n] ?? String(n);

// What each skill is called by somebody short of it: the player who has it,
// and what he does.
const SKILLS: Record<string, { need: string; does: string }> = {
	Di: { need: "a rim protector", does: "protect the rim" },
	B: { need: "another ball handler", does: "handle the ball" },
	Ps: { need: "another playmaker", does: "create shots for other people" },
	"3": { need: "another shooter", does: "stretch the floor" },
	R: { need: "another rebounder", does: "finish possessions on the glass" },
	Dp: { need: "a perimeter defender", does: "guard people on the perimeter" },
	Po: { need: "somebody who can score inside", does: "score in the post" },
};

export const lastNameOf = (name: string) =>
	name.split(" ").slice(1).join(" ") || name;

export const storyOf = (side: Side) => {
	const { reasons, got, gave, season, phase, gender } = side;
	const { before, after } = reasons;
	const offseason = phase > PHASE.PLAYOFFS || phase === PHASE.PRESEASON;
	const change = (y: number) => (after[y] ?? 0) - (before[y] ?? 0);
	const near = change(0) + change(1);
	let later = 0;
	for (let y = 2; y < after.length; y++) {
		later += change(y);
	}

	const rows = (players: TradeReasonsPlayer[], assets: Assets): Row[] =>
		players
			.flatMap((p) => {
				const asset = assets.players.find((x) => x.pid === p.pid);
				return asset ? [{ ...p, ...asset }] : [];
			})
			.sort((a, b) => a.leagueRank - b.leagueRank);
	const gets = rows(reasons.gets, got);
	const gives = rows(reasons.gives, gave);
	const out = gives[0];
	const inn = gets[0];
	const yearsLeft = (p: Row) => p.contract.exp - season;
	// Young, wanted, and expected to be a lot better than he is.
	const prospect = (p: Row) =>
		p.age <= 23 && p.growth >= 5 && p.leagueRank <= 2 * GOOD;

	const firstsIn = got.picks.filter((dp) => dp.round === 1);
	const firstsOut = gave.picks.filter((dp) => dp.round === 1);
	const numberOf = (dp: Assets["picks"][number]) => reasons.picks?.[dp.dpid];

	// WHAT KIND OF DEAL IT WAS FOR THIS TEAM.
	const top = (a: Assets) =>
		Math.min(...a.picks.map((dp) => numberOf(dp) ?? Infinity));
	const kind =
		reasons.why && out
			? reasons.why
			: !out && !inn
				? top(got) < top(gave)
					? ("up" as const)
					: top(gave) < top(got)
						? ("down" as const)
						: ("picks" as const)
				: inn &&
					  (inn.rank <= PLAYS || prospect(inn)) &&
					  (!out || inn.leagueRank < out.leagueRank) &&
					  (inn.leagueRank <= GOOD || near > HARDLY || prospect(inn))
					? ("buyer" as const)
					: out &&
						  (out.rank <= PLAYS || prospect(out)) &&
						  out.leagueRank <= 2 * GOOD
						? ("seller" as const)
						: ("small" as const);

	const contending = (after[0] ?? 0) >= CONTENDER;
	// No real chance at a title this season or next.
	const noShot = Math.max(before[0] ?? 0, before[1] ?? 0) < SHOT;
	// Seasons ahead that it could win in.
	const window = after.findIndex((p, y) => y >= 1 && y <= 3 && p >= CONTENDER);
	const build = after.findIndex(
		(p, y) => y >= 2 && y <= FORESEEN && p >= CONTENDER,
	);
	const now = near > 0 && near >= 0.5 * later;
	const better = near > HARDLY;

	const kid = gets.find(
		(p) => p.age <= 24 && p.growth >= 3 && p.leagueRank <= 2 * GOOD,
	);
	const kid2 = gets.find(
		(p) =>
			p !== kid && p.age <= 24 && p.growth >= 3 && p.leagueRank <= 2 * GOOD,
	);
	const helper = gets.find(
		(p) => p !== kid && p !== kid2 && p.rank <= PLAYS && p.use > 0,
	);
	// A useful player besides the best one it got or gave.
	const inn2 = gets.find((p) => p !== inn && p.rank <= PLAYS && p.use > 0);
	const out2 = gives.find((p) => p !== out && p.rank <= PLAYS);
	// There for his salary.
	const match = gives.find(
		(p) => p !== out && p.match && p.contract.amount >= 6000,
	);
	const best =
		reasons.best &&
		reasons.best.pid !== inn?.pid &&
		!gives.some((p) => p.pid === reasons.best!.pid)
			? reasons.best
			: undefined;
	const stays = inn?.stay;
	const leaving = !!out && out.stay !== undefined && out.stay < UNSURE;
	const burden =
		!!out && out.use < 0 && yearsLeft(out) >= 1 && out.contract.amount >= 5000;
	// Traded for a player who can help for a lot less money, not for picks.
	const cheaper =
		!!out &&
		!!inn &&
		!kid &&
		firstsIn.length === 0 &&
		inn.rank <= PLAYS &&
		inn.use > 0 &&
		yearsLeft(out) >= 1 &&
		inn.contract.amount < 0.6 * out.contract.amount &&
		out.contract.amount - inn.contract.amount >= 8000;

	// Its record, where it says something: not a few weeks of one.
	const record =
		reasons.record && reasons.record.won + reasons.record.lost >= TELLING
			? reasons.record
			: undefined;
	const winp = record ? record.won / (record.won + record.lost) : 0.5;
	const wl = record ? `${record.won}-${record.lost}` : undefined;
	const current = !!record && record.season === season && !offseason;
	const past = !!record && !current;

	// IN WORDS.
	const million = (amount: number) =>
		`$${Math.max(1, Math.round(amount / 1000))} million`;
	const when = (x: boolean, value: string | undefined) =>
		x ? value : undefined;
	const picksText = (picks: Assets["picks"]) => {
		const parts: string[] = [];
		const known = picks.filter((dp) => numberOf(dp) !== undefined);
		if (known.length > 0) {
			parts.push(
				`the ${listOf(known.map((dp) => `No. ${numberOf(dp)}`))} ${known.length > 1 ? "picks" : "pick"}`,
			);
		}
		for (const [round, word] of [
			[1, "first-round"],
			[2, "second-round"],
		] as const) {
			const of = picks.filter(
				(dp) => dp.round === round && !known.includes(dp),
			);
			if (of.length === 1) {
				parts.push(
					typeof of[0]!.season === "number" && round === 1
						? `a ${of[0]!.season} ${word} pick`
						: `a ${word} pick`,
				);
			} else if (of.length > 1) {
				parts.push(`${count(of.length)} ${word} picks`);
			}
		}
		return listOf(parts);
	};
	const rangeOf = (picks: Assets["picks"]) => {
		const seasons = picks
			.map((dp) => dp.season)
			.filter((s) => typeof s === "number");
		return seasons.length === picks.length &&
			new Set(seasons).size > 1 &&
			picks.every((dp) => numberOf(dp) === undefined)
			? { from: Math.min(...seasons), to: Math.max(...seasons) }
			: undefined;
	};
	const haul = rangeOf(firstsIn);
	const cost = rangeOf(firstsOut);

	const lineOf = (p: Row | undefined) => {
		if (!p?.line || p.line.pts < 11) {
			return undefined;
		}
		const { pts, reb, ast } = p.line;
		const more =
			ast >= 5 && ast >= reb - 2
				? ` and ${Math.round(ast)} assists`
				: reb >= 7
					? ` and ${Math.round(reb)} rebounds`
					: "";
		return `${Math.round(pts)} points${more}`;
	};
	const doing = (p: Row | undefined) => {
		const line = lineOf(p);
		if (!line) {
			return undefined;
		}
		return p!.line!.season === season && !offseason
			? `is averaging ${line} a game`
			: `averaged ${line} last season`;
	};
	const honors = (p: Row | undefined) =>
		p?.mvps
			? p.mvps > 1
				? `a ${count(p.mvps)}-time MVP`
				: "a former MVP"
			: p?.stars
				? p.stars > 1
					? `a ${count(p.stars)}-time All-Star`
					: "an All-Star"
				: undefined;
	const yearOld = (p: Row | undefined) =>
		p &&
		`${p.age === 18 || p.age === 8 || p.age === 11 ? "an" : "a"} ${p.age}-year-old`;
	const owed = (p: Row) =>
		`${million(p.contract.amount)} a year through ${p.contract.exp}`;
	const teamYears = out?.seasons ?? 0;
	const drafted =
		out?.came?.how === "draft" && out.came.pick
			? out.came.pick <= 30
				? `${helpers.ordinal(out.came.pick)} in ${out.came.season}`
				: `in the second round in ${out.came.season}`
			: undefined;
	const { last } = reasons;
	const exit =
		last &&
		(last.rounds < 0
			? "missed the playoffs"
			: last.rounds >= last.of
				? undefined
				: last.rounds === last.of - 1
					? "lost in the Finals"
					: last.rounds === last.of - 2
						? "lost in the conference finals"
						: `lost in the ${["first", "second", "third"][last.rounds] ?? "first"} round`);
	const champs = !!last && last.rounds >= last.of && last.of > 0;
	const ago = (x: Earlier | undefined) => {
		if (!x) {
			return undefined;
		}
		const summer = (p: Phase) => p > PHASE.PLAYOFFS;
		if (summer(x.phase)) {
			return summer(phase) && x.season === season
				? "earlier this summer"
				: "over the summer";
		}
		if (summer(phase)) {
			return "during the season";
		}
		return x.phase === PHASE.PRESEASON && phase !== PHASE.PRESEASON
			? "before the season"
			: x.season === season
				? "earlier this season"
				: undefined;
	};
	const skill = inn?.fills ? SKILLS[inn.fills] : undefined;
	const { firsts, wanted, hurt, ten, deadline } = reasons;

	// (A name's own slot is the person: refs.ts puts it in.)
	const slots: Record<string, string | undefined> = {
		soonest: reasons.from === season ? "this season" : "next season",
		them: side.them,
		they: side.them,
		talked: side.talked,

		// Where it stands.
		wlTop: when(current && winp >= 0.6, wl),
		wlGood: when(current && winp >= 0.54, wl),
		wlMid: when(current && winp >= 0.42 && winp < 0.54, wl),
		wlBad: when(current && winp < 0.42, wl),
		wonTop: when(past && winp >= 0.6, String(record?.won)),
		wonGood: when(past && winp >= 0.54, String(record?.won)),
		wlLastMid: when(past && winp >= 0.42 && winp < 0.54, wl),
		wlLastBad: when(past && winp < 0.42, wl),
		wonBad: when(past && winp < 0.42, String(record?.won)),
		lostTen: when(!!ten && ten.lost >= 7, ten && count(ten.lost)),
		wonTen: when(!!ten && ten.won >= 7, ten && count(ten.won)),
		// "We ..."
		exit,
		early: when(!!last && last.rounds >= 0 && last.rounds < last.of - 2, exit),
		deep: when(
			!!last && last.rounds < last.of && last.rounds >= last.of - 2,
			exit,
		),
		window: when(window >= 1, String(reasons.from + window)),
		build: when(build >= 2, String(reasons.from + build)),
		hurt: when(!!hurt, hurt?.name),

		// Whom it got.
		innAge: inn && String(inn.age),
		innYO: yearOld(inn),
		innDoing: doing(inn),
		innHonors: honors(inn),
		innExp: when(!!inn && yearsLeft(inn) >= 1, inn && String(inn.contract.exp)),
		innYears: when(
			!!inn && yearsLeft(inn) >= 2,
			inn &&
				count(
					yearsLeft(inn) + (offseason && phase !== PHASE.PRESEASON ? 0 : 1),
				),
		),
		innPay: when(
			!!inn && inn.contract.amount >= 3000,
			inn && million(inn.contract.amount),
		),
		need: skill?.need,
		does: skill?.does,
		innBefore:
			(inn?.before &&
				(inn.before === 1 ? "one season" : `${count(inn.before)} seasons`)) ||
			undefined,

		// Whom it gave up.
		outAge: out && String(out.age),
		outYO: yearOld(out),
		outDoing: doing(out),
		outHonors: honors(out),
		outOwed: when(!!out && yearsLeft(out) >= 1, out && owed(out)),
		outExp: when(!!out && yearsLeft(out) >= 1, out && String(out.contract.exp)),
		outStay: when(teamYears >= 3, count(teamYears)),
		outYears: when(teamYears >= 4, count(teamYears)),
		drafted,
		ring:
			out?.rings?.at(-1) !== undefined ? String(out.rings.at(-1)) : undefined,
		rings: when((out?.rings?.length ?? 0) >= 2, count(out?.rings?.length ?? 0)),
		crowd: when((wanted ?? 0) >= CROWD, "crowd"),
		few: when(
			wanted !== undefined && wanted >= 2 && wanted < CROWD,
			count(wanted ?? 0),
		),
		kidYO: yearOld(kid),
		kidAge: kid && String(kid.age),
		kid2Age: kid2 && String(kid2.age),

		// The picks.
		haul: when(firstsIn.length >= 2, picksText(firstsIn)),
		haulFrom: haul && String(haul.from),
		haulTo: haul && String(haul.to),
		haulBy: side.haulBy,
		first: when(firstsIn.length === 1, picksText(firstsIn)),
		seconds: when(
			firstsIn.length === 0 && got.picks.length > 0,
			picksText(got.picks),
		),
		cost: when(firstsOut.length >= 2, picksText(firstsOut)),
		costTo: cost && String(cost.to),
		costOne: when(firstsOut.length === 1, picksText(firstsOut)),
		paid: when(gave.picks.length > 0, picksText(gave.picks)),
		gotPicks: when(got.picks.length > 0, picksText(got.picks)),
		stock: when(
			!!firsts && firsts.n >= 6,
			firsts &&
				`${count(firsts.n)} first-round picks through ${firsts.through}`,
		),
		upTo: when(kind === "up", `No. ${top(got)}`),
		downFrom: when(kind === "down", `No. ${top(gave)}`),

		// Its other trades this year.
		movedWhen: ago(side.moved),
		addedWhen: ago(side.added),
	};

	const people: Record<string, string | undefined> = {
		inn: inn?.name,
		out: out?.name,
		kid: kid?.name,
		kid2: kid2?.name,
		helper: helper?.name,
		inn2: inn2?.name,
		out2: out2?.name,
		match: match?.name,
		best: best?.name,
		hurt: hurt?.name,
		moved: side.moved?.name,
		added: side.added?.name,
	};

	return {
		kind,
		slots,
		people,
		gender,
		inn,
		out,
		kid,
		kid2,
		helper,
		contending,
		noShot,
		window,
		build,
		now,
		better,
		near,
		later,
		leaving,
		burden,
		cheaper,
		current,
		past,
		winp,
		champs,
		offseason,
		wanted,
		firstsIn,
		firstsOut,
		teamYears,
		// Read of the best player it got.
		star: !!inn && inn.leagueRank <= STAR,
		starter: !!inn && inn.rank <= STARTS,
		rotation: !!inn && inn.rank <= PLAYS,
		rostered: !!inn && inn.rank <= ROSTERED,
		rising: !!inn && inn.age <= 25 && inn.growth >= 2,
		signed: !!inn && yearsLeft(inn) >= 2,
		keep: stays !== undefined && stays >= SURE,
		mayLeave: stays !== undefined && stays < 0.5,
		sameNow: Math.abs(change(0)) < HARDLY,
		// And of the best it gave.
		outGood: !!out && out.rank <= PLAYS && out.leagueRank <= 2 * GOOD,
		outStar: !!out && out.leagueRank <= STAR,
		outTop: !!out && out.leagueRank <= GOOD,
		bench: !!out && out.rank > PLAYS && gives.length === 1,
		filled: gets.filter((p) => p.use > 0 && p.rank <= PLAYS).length,
		deadline: deadline !== undefined && deadline <= 7,
	};
};

export type Story = ReturnType<typeof storyOf>;
