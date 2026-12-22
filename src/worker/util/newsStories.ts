import helpers from "./helpers.ts";
import { confInProse, fame, type HubNews, type NewsMan } from "./leagueNews.ts";

// THE NEWS FEED'S OTHER STORIES, in words: beside the deals, injuries and
// races the Daily Schedule's headlines have too (leagueNews.ts), what only a
// feed of the whole season tells - a man back from a long injury, a streak at
// a round number, an award night told once instead of a player at a time.
// Each is worded from the facts it is handed, on the same scale of weight.

// Clubs take the plural ("Kings win"), schools the singular ("Duke wins").
export type Club = { tid: number; name: string; college?: boolean };
const v = (club: Club, plural: string, singular = `${plural}s`) =>
	club.college ? singular : plural;

export type Named = { pid: number; name: string; value: number; tid: number };
const manOf = ({ pid, name, tid }: Named): NewsMan => ({ pid, name, tid });
const link = (p: { pid: number }) => ({ type: "player" as const, pid: p.pid });

// "A", "A and B", "A, B and C", "A, B, C and 9 others".
export const listOf = (names: string[], most = 4) => {
	const shown = names.length > most + 1 ? names.slice(0, most) : names;
	const rest = names.length - shown.length;
	const all = rest > 0 ? [...shown, `${rest} others`] : shown;
	return all.length <= 1
		? (all[0] ?? "")
		: `${all.slice(0, -1).join(", ")} and ${all.at(-1)}`;
};

// An event's text as print has it.
export const plainText = (html: string) =>
	html
		.replaceAll(/<[^>]*>/g, "")
		.replaceAll("&nbsp;", " ")
		.replaceAll("&amp;", "&")
		.replaceAll(/\s+/g, " ")
		.trim();
// Its first sentence as a headline, and the rest. (Not split at "Jr." or an
// initial.)
export const headAndRest = (text: string) => {
	const m = /^(.*?(?:[\d%)a-z]{3}|\d))[!.] (?=[A-Z])(.*)$/.exec(text);
	const head = m ? m[1]! : text;
	return {
		headline: head.replace(/[!.]$/, "").replace(/^The (?=[\dA-Z])/, ""),
		...(m ? { detail: m[2]! } : {}),
	};
};

// ------------------------------------------------------------------- INJURY
// Back on the floor after a long absence.
export const LONG_ABSENCE = 5;
export const returnNews = ({
	p,
	missed,
	line,
	gid,
}: {
	p: Named;
	missed: number;
	// What he did, and in what: "22 points and 8 rebounds in a win over the
	// Kings".
	line: string;
	gid: number;
}): HubNews => ({
	key: `return${p.pid}-${gid}`,
	kind: "return",
	headline: `${p.name} returns after missing ${missed} games`,
	detail: line,
	weight: 4 + fame(p.value) * 0.8 + Math.min(missed, 40) * 0.4,
	tids: [p.tid],
	man: manOf(p),
	link: { type: "game", gid, tid: p.tid },
});

// ---------------------------------------------------------------- STANDINGS
// A streak is told at round numbers, not every night it grows.
const streakIsNews = (won: boolean, n: number) =>
	won
		? n === 7 || n === 10 || (n > 10 && n % 5 === 0)
		: n === 8 || n === 12 || (n > 12 && n % 5 === 0);

export const streakNews = (
	club: Club,
	won: boolean,
	n: number,
	record: string,
): HubNews | undefined =>
	streakIsNews(won, n)
		? {
				key: `streak${club.tid}-${n}`,
				kind: "streak",
				headline: `${club.name} ${won ? v(club, "win") : v(club, "lose")} ${helpers.ordinal(n)} straight`,
				detail: `${won ? "Up" : "Down"} to ${record}`,
				weight: won ? 16 + 2 * n : 10 + 1.5 * n,
				tids: [club.tid],
				link: { type: "team", tid: club.tid },
			}
		: undefined;

export const firstPlaceNews = (
	club: Club,
	conf: string,
	record: string,
): HubNews => ({
	key: `first${club.tid}-${record}`,
	kind: "standings",
	headline: `${club.name} ${v(club, "move")} into first in the ${confInProse(conf)}`,
	detail: record,
	weight: 30,
	tids: [club.tid],
	link: { type: "standings" },
});

// The clubs a night settled something for, told together.
const SETTLED: Record<
	string,
	{ one: string; many: string; short: string; weight: number }
> = {
	"clinched a play-in tournament spot": {
		one: "clinch play-in spot",
		many: "clinch play-in spots",
		short: "play-in",
		weight: 20,
	},
	"clinched a playoffs spot": {
		one: "clinch playoff spot",
		many: "clinch playoff spots",
		short: "playoffs",
		weight: 30,
	},
	"clinched a first round bye": {
		one: "clinch first-round bye",
		many: "clinch first-round byes",
		short: "bye",
		weight: 30,
	},
	"clinched a #1 seed": {
		one: "clinch No. 1 seed",
		many: "clinch No. 1 seeds",
		short: "No. 1 seed",
		weight: 45,
	},
	"clinched the #1 seed": {
		one: "clinch No. 1 seed",
		many: "clinch No. 1 seeds",
		short: "No. 1 seed",
		weight: 45,
	},
	"have been eliminated from playoff contention": {
		one: "out of playoff race",
		many: "out of playoff race",
		short: "out",
		weight: 18,
	},
};
export const settledIn = (text: string) =>
	Object.keys(SETTLED).find((action) => text.endsWith(`${action}.`));

export const settledNews = (action: string, clubs: Club[]): HubNews => {
	const { one, many, short, weight } = SETTLED[action]!;
	return {
		key: `settled-${short}-${clubs.map((c) => c.tid).join("-")}`,
		kind: "playoffs",
		headline: `${listOf(
			clubs.map((c) => c.name),
			3,
		)} ${clubs.length === 1 ? one : many}`,
		weight,
		tids: clubs.map((c) => c.tid),
		link: { type: "standings" },
	};
};

// ------------------------------------------------------------------- AWARDS
export type AwardFact = {
	// Its event's words after his name and team.
	text: string;
	p: Named;
};

// What he won, as its event says it (core/awards/awardsByPlayer.ts,
// collegeEventText.ts awardText).
const awardIn = (text: string) => {
	const team = /\bmade the (.+?)\.?$/.exec(text);
	if (team) {
		return { kind: "team" as const, name: team[1]! };
	}
	const led = /\bled .+? in (.+?)\.?$/.exec(text);
	if (led) {
		return { kind: "led" as const, name: led[1]! };
	}
	const won = /\bwon the (.+?)(?: award)?\.?$/.exec(text);
	return won ? { kind: "won" as const, name: won[1]! } : undefined;
};

const PLACE_TEAM =
	/^(First|Second|Third|Fourth|Fifth|\d+(?:st|nd|rd|th)) Team /;

// What an award is worth: the season's best man first, then the title's.
const awardWeight = (name: string) =>
	/^(MVP|Most Valuable Player|(National )?Player of the Year)$/.test(name)
		? 74
		: /^Finals MVP|Most Outstanding/.test(name)
			? 70
			: /^Defensive|^Rookie|^Freshman|^Coach/.test(name)
				? 58
				: /^Semifinals|Conference Finals/.test(name)
					? 46
					: /MVP|of the Year|Most Improved/.test(name)
						? 48
						: 36;

// An award night's news: each man's award its own story, a team of them one
// story however many made it, and a season's statistical leaders one.
export const awardNews = (
	facts: AwardFact[],
	{ confs, key }: { confs: string[]; key: string },
): HubNews[] => {
	const out: HubNews[] = [];
	const teams = new Map<string, { first: Named[]; all: Named[] }>();
	const led: string[] = [];
	const ledBy: Named[] = [];
	const confWinners: { p: Named; conf: string }[] = [];
	const confName = (name: string) =>
		confs.find(
			(conf) => name.startsWith(`${conf} `) || name.startsWith(`All-${conf}`),
		);
	for (const { text, p } of facts) {
		const award = awardIn(text);
		if (!award) {
			continue;
		}
		if (award.kind === "led") {
			led.push(`${p.name} (${award.name})`);
			ledBy.push(p);
			continue;
		}
		const conf = confName(award.name);
		if (award.kind === "team") {
			// (Every conference's team is one story.)
			const name = conf
				? "All-Conference"
				: award.name.replace(PLACE_TEAM, "").replace(/ [Tt]eam$/, "");
			const row = teams.get(name) ?? { first: [], all: [] };
			row.all.push(p);
			if (
				!PLACE_TEAM.test(award.name) ||
				/^(First|1st) Team /.test(award.name)
			) {
				row.first.push(p);
			}
			teams.set(name, row);
			continue;
		}
		if (conf && /Player of the Year$/.test(award.name)) {
			confWinners.push({ p, conf });
			continue;
		}
		out.push({
			key: `award-${key}-${award.name}`,
			kind: "award",
			headline: `${p.name} wins ${award.name.replace("Most Valuable Player", "MVP")}`,
			weight: awardWeight(award.name) - (conf ? 30 : 0),
			tids: [p.tid],
			man: manOf(p),
			link: link(p),
		});
	}
	const best = (men: Named[]) =>
		[...men].sort((a, b) => b.value - a.value).map((p) => p);
	const group = (
		name: string,
		headline: string,
		men: Named[],
		weight: number,
		total = men.length,
	) => {
		const order = best(men);
		const names = order.map((p) => p.name).slice(0, 5);
		const rest = total - names.length;
		out.push({
			key: `awards-${key}-${name}`,
			kind: "award",
			headline,
			detail: `${names.join(", ")}${rest > 0 ? ` and ${rest} more` : ""}`,
			weight,
			tids: [order[0]!.tid],
			man: manOf(order[0]!),
			link: { type: "history" },
		});
	};
	for (const [name, { first, all }] of teams) {
		if (all.length === 1) {
			const p = all[0]!;
			out.push({
				key: `award-${key}-${name}`,
				kind: "award",
				headline: `${p.name} makes ${name} team`,
				weight: 24,
				tids: [p.tid],
				man: manOf(p),
				link: link(p),
			});
			continue;
		}
		group(
			name,
			name === "All-Star"
				? "All-Star teams announced"
				: `${name} teams announced`,
			first.length > 0 ? first : all,
			name === "All-Star" ? 60 : name === "All-Conference" ? 26 : 40,
			all.length,
		);
	}
	if (confWinners.length > 0) {
		group(
			"conf-poy",
			confWinners.length === 1
				? `${confWinners[0]!.p.name} wins ${confWinners[0]!.conf} Player of the Year`
				: "Conference players of the year named",
			confWinners.map((x) => x.p),
			32,
		);
	}
	if (led.length > 0) {
		out.push({
			key: `leaders-${key}`,
			kind: "award",
			headline: "Season's statistical leaders",
			detail: led.slice(0, 5).join(", "),
			weight: 28,
			tids: [ledBy[0]!.tid],
			man: manOf(ledBy[0]!),
			link: { type: "history" },
		});
	}
	return out;
};

// -------------------------------------------------------------------- DRAFT
export type PickFact = { p: Named; club: Club; pick: number; round: number };

// The first few picks a story each, a pick of `mine` too, the rest of the
// lottery one.
const PICKS_TOLD = 3;
const PICKS_LISTED = 10;
export const draftNews = (
	picks: PickFact[],
	mine: (tid: number) => boolean,
): HubNews[] => {
	const first = picks
		.filter((x) => x.round === 1)
		.sort((a, b) => a.pick - b.pick);
	const out: HubNews[] = [];
	for (const x of picks) {
		if ((x.round === 1 && x.pick <= PICKS_TOLD) || mine(x.club.tid)) {
			out.push({
				key: `pick${x.round}-${x.pick}`,
				kind: "draft",
				headline:
					x.round === 1
						? `${x.club.name} take ${x.p.name} at No. ${x.pick}`
						: `${x.club.name} take ${x.p.name} in ${helpers.ordinal(x.round)} round`,
				weight:
					x.round === 1 ? Math.max(26, 84 - 8 * x.pick) : 20 - 2 * x.round,
				tids: [x.club.tid],
				man: manOf(x.p),
				link: link(x.p),
			});
		}
	}
	const rest = first.slice(PICKS_TOLD, PICKS_LISTED);
	if (rest.length > 0) {
		out.push({
			key: "picks",
			kind: "draft",
			headline: `Picks ${rest[0]!.pick} to ${rest.at(-1)!.pick} in the draft`,
			detail: rest
				.map((x) => `${x.pick}. ${x.p.name} (${x.club.name})`)
				.join(", "),
			weight: 50,
			tids: [rest[0]!.club.tid],
			man: manOf(rest[0]!.p),
			link: { type: "draft" },
		});
	}
	return out;
};

// "The Whalers moved up in the lottery and will select 1st overall..." of
// every lottery team, as one story (core/draft/logLotteryTxt.ts).
export const lotteryPickIn = (text: string) => {
	const m = /will select (\d+)\w\w overall/.exec(text);
	return m ? Number(m[1]) : undefined;
};
export const lotteryNews = (
	order: { pick: number; club: Club }[],
): HubNews | undefined => {
	const top = [...order].sort((a, b) => a.pick - b.pick).slice(0, 5);
	return top[0]?.pick === 1
		? {
				key: "lottery",
				kind: "draft",
				headline: `${top[0].club.name} win draft lottery`,
				...(top.length > 1
					? {
							detail: top
								.slice(1)
								.map((x) => `${x.pick}. ${x.club.name}`)
								.join(", "),
						}
					: {}),
				weight: 66,
				tids: [top[0].club.tid],
				link: { type: "draft" },
			}
		: undefined;
};

// ------------------------------------------------------------------- RUMORS
// Its headline from what the talk was (core/smartCpu/rumors.ts); its own
// words under it.
export const rumorNews = ({
	eid,
	kind,
	tier,
	text,
	p,
	seller,
	buyers,
	team,
}: {
	eid: number;
	kind: string | undefined;
	tier: number;
	text: string;
	p: Named;
	seller: Club | undefined;
	buyers: Club[];
	team: Club | undefined;
}): HubNews => {
	const buyer = buyers[0]?.name;
	const headline = team
		? `${team.name} active on trade market`
		: seller && kind === "close" && buyer
			? `${buyer}, ${seller.name} in talks on ${p.name}`
			: seller && kind === "near" && buyer
				? `${seller.name} turn down ${buyer} offer for ${p.name}`
				: seller && kind === "available"
					? `${seller.name} open to trading ${p.name}`
					: kind === "interest" && buyers.length > 0
						? `${listOf(
								buyers.map((b) => b.name),
								2,
							)} interested in ${p.name}`
						: kind === "apart" && buyer && seller
							? `${buyer} ask ${seller.name} about ${p.name}`
							: undefined;
	return {
		key: `rumor${eid}`,
		kind: "rumor",
		...(headline ? { headline, detail: text } : headAndRest(text)),
		weight: 14 + 6 * tier + fame(p.value) * 0.5,
		tids: [
			...new Set(
				[team, seller, ...buyers].flatMap((club) => (club ? [club.tid] : [])),
			),
		],
		man: manOf(p),
		link: link(p),
	};
};

// --------------------------------------------------------------- THE COLLEGE
// A recruit's or a transfer's school.
export const collegeSigningNews = ({
	eid,
	p,
	club,
	stars,
	from,
}: {
	eid: number;
	p: Named;
	club: Club;
	stars: number;
	from?: Club;
}): HubNews => ({
	key: `signing${eid}`,
	kind: "signing",
	headline: from
		? `${p.name} transfers to ${club.name}`
		: `${club.name} ${v(club, "land")} ${stars > 0 ? `${stars}-star ` : ""}recruit ${p.name}`,
	...(from ? { detail: `From ${from.name}` } : {}),
	weight: from
		? 8 + fame(p.value) * 1.4
		: [0, 0, 0, 8, 22, 44][Math.min(5, stars)]! + fame(p.value) * 0.4,
	tids: [club.tid, ...(from ? [from.tid] : [])],
	man: manOf(p),
	link: link(p),
});

// The new Top 25: who's first.
export const pollNews = ({
	day,
	top,
	before,
	climber,
	fell,
}: {
	day: number;
	top: Club[];
	// No. 1 in the last one.
	before?: number;
	// Who came furthest up it (from none: not in the last one).
	climber?: { club: Club; from?: number; to: number };
	// The highest-ranked to fall out of it.
	fell?: { club: Club; rank: number };
}): HubNews | undefined => {
	const first = top[0];
	if (!first) {
		return undefined;
	}
	const fresh = before !== undefined && before !== first.tid;
	// (The same No. 1 again is no news: who's on the way up is.)
	const told =
		climber && (climber.from === undefined || climber.from - climber.to >= 3)
			? climber
			: undefined;
	return {
		key: `poll${day}`,
		kind: "standings",
		headline:
			before === undefined
				? `${first.name} opens at No. 1 in Top 25`
				: fresh
					? `${first.name} takes over at No. 1 in Top 25`
					: !told
						? `${first.name} stays No. 1 in Top 25`
						: told.from === undefined
							? `${told.club.name} enters Top 25 at No. ${told.to}`
							: `${told.club.name} climbs ${told.from - told.to} spots to No. ${told.to} in Top 25`,
		detail: `${top.map((club, i) => `${i + 1}. ${club.name}`).join(", ")}${fell ? `. Out: ${fell.club.name} (No. ${fell.rank})` : ""}`,
		weight: fresh || before === undefined ? 64 : 34,
		tids: [fresh || !told ? first.tid : told.club.tid],
		link: { type: "top25" },
	};
};

// Draft moves: the best prospects a story each, the rest counted.
export const declaredNews = ({
	key,
	declared,
	withdrew,
}: {
	key: string;
	declared: Named[];
	withdrew: Named[];
}): HubNews[] => {
	const out: HubNews[] = [];
	const TOLD = 4;
	const byValue = (men: Named[]) => [...men].sort((a, b) => b.value - a.value);
	for (const [men, says, many] of [
		[byValue(declared), "declares for draft", "declare for draft"],
		[byValue(withdrew), "withdraws from draft", "withdraw from draft"],
	] as const) {
		for (const [i, p] of men.slice(0, TOLD).entries()) {
			out.push({
				key: `draft-${key}-${p.pid}`,
				kind: "draft",
				headline: `${p.name} ${says}`,
				weight: 20 + fame(p.value) - i,
				tids: [p.tid],
				man: manOf(p),
				link: link(p),
			});
		}
		const rest = men.slice(TOLD);
		if (rest.length > 1) {
			out.push({
				key: `draft-${key}-${many}`,
				kind: "draft",
				headline: `${rest.length} more ${many}`,
				detail: listOf(
					rest.map((p) => p.name),
					5,
				),
				weight: 25,
				tids: [rest[0]!.tid],
				man: manOf(rest[0]!),
				link: { type: "draft" },
			});
		}
	}
	return out;
};

// -------------------------------------------------------------- EVERYTHING ELSE
export const retiredNews = ({
	p,
	seasons,
	honors,
}: {
	// (With his best years' value.)
	p: Named;
	seasons: number;
	honors: string[];
}): HubNews => ({
	key: `retired${p.pid}`,
	kind: "retired",
	headline: `${p.name} retires after ${seasons === 1 ? "one season" : `${seasons} seasons`}`,
	...(honors.length > 0 ? { detail: honors.join(", ") } : {}),
	weight: fame(p.value) * 1.1 + Math.min(seasons, 15) * 0.4,
	tids: p.tid >= 0 ? [p.tid] : [],
	man: manOf(p),
	link: link(p),
});

export const taxNews = (
	bills: { club: Club; amount: string }[],
): HubNews | undefined => {
	const order = [...bills].sort(
		(a, b) =>
			Number.parseFloat(b.amount.replace(/^\D+/, "")) -
			Number.parseFloat(a.amount.replace(/^\D+/, "")),
	);
	const top = order[0];
	return top
		? {
				key: "luxuryTax",
				kind: "team",
				headline:
					order.length === 1
						? `${top.club.name} pay ${top.amount} luxury tax`
						: `${top.club.name} top luxury tax bills at ${top.amount}`,
				...(order.length > 1
					? {
							detail: order
								.slice(1, 6)
								.map((x) => `${x.club.name} ${x.amount}`)
								.join(", "),
						}
					: {}),
				weight: 26,
				tids: [top.club.tid],
				link: { type: "leagueFinances" },
			}
		: undefined;
};
